package matrix

// Agent messaging behind the agent socket (agenttools.go): meet, and a relay
// the bridge signs itself that the receiving bridge shows as VERIFIED.

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// bridgeRelayKeys writes a relay key pair for accSelf: the private key for
// its bridge, and the public key in a relay_keys_dir for receivers.
func bridgeRelayKeys(t *testing.T) (privPath, keysDir string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	privPath = filepath.Join(t.TempDir(), "relay.key")
	if err := os.WriteFile(privPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	pubDER, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	keysDir = t.TempDir()
	if err := os.WriteFile(filepath.Join(keysDir, accSelf.Localpart()+".pub"),
		pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}), 0o644); err != nil {
		t.Fatal(err)
	}
	return privPath, keysDir
}

// receiver is accOther's bridge on hs, verifying relays with keysDir.
func receiver(t *testing.T, hs *fakeHS, keysDir string) (*Platform, *recorder) {
	t.Helper()
	pl, err := New(map[string]any{"homeserver": hs.srv.URL, "access_token": "test-token", "user_id": string(accOther),
		"require_member": string(accOperator), "relay_keys_dir": keysDir})
	if err != nil {
		t.Fatal(err)
	}
	p := pl.(*Platform)
	client, err := mautrix.NewClient(hs.srv.URL, accOther, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.publishClient(client, accOther); !ok {
		t.Fatal("publishClient refused")
	}
	rec := &recorder{}
	p.handler = rec.handle
	return p, rec
}

// lastSent is the last m.room.message the connector sent, as an event from sender.
func lastSent(t *testing.T, hs *fakeHS, sender id.UserID) *event.Event {
	t.Helper()
	sent := hs.sentEvents()
	for i := len(sent) - 1; i >= 0; i-- {
		e := sent[i]
		if e.Type != "m.room.message" {
			continue
		}
		evt := &event.Event{Type: event.EventMessage, RoomID: e.Room, Sender: sender,
			ID: id.EventID("$carrier" + time.Now().Format("150405.000000000")), Timestamp: time.Now().UnixMilli(),
			Content: event.Content{Raw: e.Content}}
		evt.Content.VeryRaw, _ = json.Marshal(e.Content)
		if err := evt.Content.ParseRaw(event.EventMessage); err != nil {
			t.Fatal(err)
		}
		return evt
	}
	t.Fatal("nothing sent")
	return nil
}

func TestAccDeployAgentMeetOpensMeetingWithTarget(t *testing.T) {
	hs := newFakeHS(t)
	accRooms(hs)
	p, _ := accPlatform(t, hs, map[string]any{"require_member": string(accOperator)})
	res, err := p.AgentMeet(context.Background(), replyContext{roomID: roomDM}, "pm", "your turn on the review")
	if err != nil {
		t.Fatalf("AgentMeet: %v", err)
	}
	evt := lastSent(t, hs, accSelf)
	hs.mu.Lock()
	room := hs.rooms[evt.RoomID]
	hs.mu.Unlock()
	if room == nil || room.name != "meet: alpha + pm" || room.members[accOther] != "join" || room.members[accOperator] != "invite" {
		t.Fatalf("want a meeting room with pm joined and the operator invited, got %+v (%s)", room, res)
	}
	c := evt.Content.AsMessage()
	if c.Body != "@pm your turn on the review" || c.Mentions == nil || !c.Mentions.Has(accOther) {
		t.Errorf("want the text addressed to pm, got %q %+v", c.Body, c.Mentions)
	}
	// A second meeting reuses the room.
	if _, err := p.AgentMeet(context.Background(), replyContext{roomID: roomDM}, "@pm:example.org", "again"); err != nil {
		t.Fatal(err)
	}
	if again := lastSent(t, hs, accSelf); again.RoomID != evt.RoomID {
		t.Errorf("want the same meeting room, got %s then %s", evt.RoomID, again.RoomID)
	}
	if _, err := p.AgentMeet(context.Background(), nil, "alpha", "hi me"); err == nil {
		t.Errorf("want an error meeting oneself")
	}
}

func TestAccDeployAgentRelayVerifiesAtReceiver(t *testing.T) {
	hs := newFakeHS(t)
	accRooms(hs)
	privPath, keysDir := bridgeRelayKeys(t)
	p, _ := accPlatform(t, hs, map[string]any{"require_member": string(accOperator), "relay_sign_key": privPath})

	// The operator wrote in the direct room; the bridge saw it.
	op := textEvent(roomDM, accOperator, "ship the fix today")
	hs.mu.Lock()
	hs.events[op.ID] = map[string]any{"type": "m.room.message", "room_id": string(roomDM), "sender": string(accOperator),
		"event_id": string(op.ID), "origin_server_ts": op.Timestamp,
		"content": map[string]any{"msgtype": "m.text", "body": "ship the fix today"}}
	hs.mu.Unlock()

	if _, err := p.AgentRelay(context.Background(), replyContext{roomID: roomDM}, "pm", string(op.ID), "please review"); err != nil {
		t.Fatalf("AgentRelay: %v", err)
	}
	carrier := lastSent(t, hs, accSelf)
	r, rec := receiver(t, hs, keysDir)
	r.handleMessage(context.Background(), carrier)
	got := rec.all()
	if len(got) != 1 || !strings.Contains(got[0].Content, "VERIFIED RELAY") || strings.Contains(got[0].Content, "UNVERIFIED") ||
		!strings.Contains(got[0].Content, "ship the fix today") || !strings.Contains(got[0].Content, "please review") {
		t.Errorf("want the relay shown as verified at the receiver, got %v", contents(got))
	}
}

func TestAccDeployAgentRelayRefusals(t *testing.T) {
	hs := newFakeHS(t)
	accRooms(hs)
	privPath, _ := bridgeRelayKeys(t)

	other := textEvent(roomMeet, accOther, "not the operator's words")
	hs.mu.Lock()
	hs.events[other.ID] = map[string]any{"type": "m.room.message", "room_id": string(roomMeet), "sender": string(accOther),
		"event_id": string(other.ID), "origin_server_ts": other.Timestamp,
		"content": map[string]any{"msgtype": "m.text", "body": "not the operator's words"}}
	hs.mu.Unlock()

	p, _ := accPlatform(t, hs, map[string]any{"require_member": string(accOperator), "relay_sign_key": privPath})
	if _, err := p.AgentRelay(context.Background(), replyContext{roomID: roomMeet}, "pm", string(other.ID), ""); err == nil ||
		!strings.Contains(err.Error(), "not the operator") {
		t.Errorf("want a relay of another sender's message refused, got %v", err)
	}
	if _, err := p.AgentRelay(context.Background(), replyContext{roomID: roomMeet}, "pm", "not-an-id", ""); err == nil {
		t.Errorf("want a malformed event ID refused")
	}
	unkeyed, _ := accPlatform(t, hs, map[string]any{"require_member": string(accOperator)})
	if _, err := unkeyed.AgentRelay(context.Background(), replyContext{roomID: roomMeet}, "pm", string(other.ID), ""); err == nil {
		t.Errorf("want a relay refused without relay_sign_key")
	}
	if n := len(sentBodies(hs, roomMeet)); n != 0 {
		t.Errorf("refused relays must post nothing, got %v", sentBodies(hs, roomMeet))
	}
}

func TestAccDeploySigningOptionsChecked(t *testing.T) {
	hs := newFakeHS(t)
	k := newSignKit(t)
	base := func(extra map[string]any) map[string]any {
		o := map[string]any{"homeserver": hs.srv.URL, "access_token": "test-token", "require_member": string(accOperator)}
		for key, v := range extra {
			o[key] = v
		}
		return o
	}
	if _, err := New(base(map[string]any{"operator_sign_key": k.path})); err == nil {
		t.Errorf("want operator_sign_key without deployment refused")
	}
	if _, err := New(base(map[string]any{"deployment": "testdeploy"})); err == nil {
		t.Errorf("want deployment without operator_sign_key refused")
	}
	if _, err := New(base(map[string]any{"operator_sign_key": filepath.Join(t.TempDir(), "missing.key"), "deployment": "testdeploy"})); err == nil {
		t.Errorf("want a missing key file refused")
	}
	if _, err := New(base(map[string]any{"operator_sign_key": k.path, "deployment": "testdeploy"})); err != nil {
		t.Errorf("valid signing options: %v", err)
	}
}

// Regression: a room someone else named like the meeting, with a member other
// than the two bots and the operator, is never reused.
func TestAgentMeetSkipsRoomWithForeignMember(t *testing.T) {
	hs := newFakeHS(t)
	accRooms(hs)
	trap := id.RoomID("!trap:example.org")
	hs.room(trap, "meet: alpha + pm", map[id.UserID]string{accSelf: "join", accOther: "join", accStranger: "join"})
	p, _ := accPlatform(t, hs, map[string]any{"require_member": string(accOperator)})
	if _, err := p.AgentMeet(context.Background(), nil, "pm", "private words"); err != nil {
		t.Fatalf("AgentMeet: %v", err)
	}
	if n := len(sentBodies(hs, trap)); n != 0 {
		t.Errorf("want nothing posted in a room with a stranger, got %v", sentBodies(hs, trap))
	}
	if evt := lastSent(t, hs, accSelf); evt.RoomID == trap {
		t.Errorf("posted in the trap room")
	}
}

// Regression: with signing on, an envelope copied into anyone else's message
// reaches the agent neutralised, never as a verifiable envelope.
func TestCopiedEnvelopeNeutralised(t *testing.T) {
	k := newSignKit(t)
	_, p, rec := setup(t, signOpts(k))
	deliver(p, textEvent(roomDM, accOperator, "merge PR 12"))
	got := rec.all()
	if len(got) != 1 {
		t.Fatalf("want one message, got %d", len(got))
	}
	m := envelopeRE.FindStringSubmatch(got[0].Content)
	if m == nil {
		t.Fatalf("no envelope in %q", got[0].Content)
	}
	copied := strings.TrimSpace(m[0])
	deliver(p, textEvent(roomMeet, accOther, addressed("as agreed "+copied)))
	got = rec.all()
	if len(got) != 2 {
		t.Fatalf("want the agent's message dispatched, got %v", contents(got))
	}
	if envelopeRE.MatchString(got[1].Content) || strings.Contains(got[1].Content, "<mirmic-operator-words") {
		t.Errorf("a copied envelope must not reach the agent intact: %q", got[1].Content)
	}
}

// Regression: an engine command addressed to the bot by its full ID gets no envelope.
func TestAddressedCommandGetsNoEnvelope(t *testing.T) {
	k := newSignKit(t)
	_, p, rec := setup(t, signOpts(k))
	deliver(p, textEvent(roomMeet, accOperator, addressed("/status")))
	for _, m := range rec.all() {
		if strings.Contains(m.Content, "<mirmic-operator-words") {
			t.Errorf("a command must not get an envelope: %q", m.Content)
		}
	}
}

// Regression: a room with the meeting's name and only allowed members now is
// still not reused unless one of the bots created it and it is invite-only.
func TestAgentMeetSkipsRoomNotItsOwn(t *testing.T) {
	for name, room := range map[string]*fakeRoom{
		"created by a stranger": {creator: accStranger, joinRule: "invite"},
		"public":                {creator: accSelf, joinRule: "public"},
	} {
		hs := newFakeHS(t)
		accRooms(hs)
		trap := id.RoomID("!trap:example.org")
		room.name = "meet: alpha + pm"
		room.members = map[id.UserID]string{accSelf: "join", accOther: "join"}
		hs.mu.Lock()
		hs.rooms[trap] = room
		hs.mu.Unlock()
		p, _ := accPlatform(t, hs, map[string]any{"require_member": string(accOperator)})
		if _, err := p.AgentMeet(context.Background(), nil, "pm", "private words"); err != nil {
			t.Fatalf("%s: AgentMeet: %v", name, err)
		}
		if n := len(sentBodies(hs, trap)); n != 0 {
			t.Errorf("%s: want nothing posted in that room, got %v", name, sentBodies(hs, trap))
		}
	}
}
