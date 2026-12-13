package matrix

// Tests for the seen-relay record that survives a restart (cc-connect#3).

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"
)

// signedRelay is the org.mirmic.relay content accOther sends to pass on from's text, signed with
// kit's key, with the payload time ts.
func (k relayKit) signedRelay(from id.UserID, text, origin string, ts time.Time) map[string]any {
	payload := map[string]any{
		"v": 1, "from": string(from), "text": text, "origin_event": origin, "origin_room": string(roomDM),
		"room_name": "operator DM", "ts": ts.UnixMilli(), "relayer": string(accOther), "to": string(accSelf),
	}
	signed, _ := json.Marshal(payload)
	sig := base64.StdEncoding.EncodeToString(ed25519.Sign(k.priv, signed))
	return map[string]any{"signed": string(signed), "sig": sig, "note": "from the planning room"}
}

// pushRelay stores a relay event from accOther on hs (fetchable by id) and queues it in the next sync.
func pushRelay(hs *fakeHS, k relayKit, evtID id.EventID, text, origin string) {
	body := addressed("relaying the operator's message")
	raw := map[string]any{
		"type": "m.room.message", "room_id": string(roomMeet), "sender": string(accOther),
		"event_id": string(evtID), "origin_server_ts": time.Now().UnixMilli(),
		"content": map[string]any{
			"msgtype": "m.text", "body": body,
			relayField: k.signedRelay(accOperator, text, origin, time.Now()),
		},
	}
	hs.mu.Lock()
	hs.events[evtID] = raw
	hs.mu.Unlock()
	hs.syncs <- map[string]any{"rooms": map[string]any{"join": map[string]any{
		string(roomMeet): map[string]any{"timeline": map[string]any{"events": []any{raw}}},
	}}}
}

// startRelayConnector starts a connector on hs with dataDir that verifies relays with kit's keys.
func startRelayConnector(t *testing.T, hs *fakeHS, dataDir string, k relayKit) (*Platform, *recorder) {
	t.Helper()
	pl, err := New(map[string]any{
		"homeserver": hs.srv.URL, "access_token": "test-token", "user_id": string(accSelf),
		"require_member": string(accOperator), "cc_data_dir": dataDir, "relay_keys_dir": k.dir,
		"auto_verify": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	p := pl.(*Platform)
	rec := &recorder{}
	if err := p.Start(rec.handle); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	return p, rec
}

// AC1: a relay delivered again to a new connector on the same cc_data_dir is a replay.
func TestRelayReplayAfterRestartFlagged(t *testing.T) {
	hs := newFakeHS(t)
	accRooms(hs)
	k := newRelayKit(t)
	dataDir := t.TempDir()

	p1, rec1 := startRelayConnector(t, hs, dataDir, k)
	pushRelay(hs, k, "$relay-first", "ship the fix today", "$origin-a1")
	got := waitFor(rec1, 1, 5*time.Second)
	if len(got) != 1 || !strings.Contains(got[0].Content, "VERIFIED RELAY") || strings.Contains(got[0].Content, "UNVERIFIED") {
		t.Fatalf("want the first delivery verified, got %v", contents(got))
	}
	p1.StartTyping(context.Background(), got[0].ReplyCtx)() // the turn ends normally
	_ = p1.Stop()

	_, rec2 := startRelayConnector(t, hs, dataDir, k)
	// p1's last /sync can still be waiting in hs after Stop and would take the next batch; it
	// returns within 100 ms, so two syncs of the new connector outlast it.
	waitSyncs(hs, 2, 5*time.Second)
	pushRelay(hs, k, "$relay-again", "ship the fix today", "$origin-a1")
	again := waitFor(rec2, 1, 5*time.Second)
	if len(again) != 1 || !strings.Contains(again[0].Content, "UNVERIFIED") || !strings.Contains(again[0].Content, "replay") {
		t.Errorf("want the second delivery after restart flagged as a replay, got %v", contents(again))
	}
}

// A relay whose turn a restart interrupted is dispatched again by the durable inbox. That is the
// same Matrix event, not a new copy, so it is still shown verified.
func TestRelayInterruptedTurnReplayStillVerified(t *testing.T) {
	hs := newFakeHS(t)
	accRooms(hs)
	k := newRelayKit(t)
	dataDir := t.TempDir()

	p1, rec1 := startRelayConnector(t, hs, dataDir, k)
	pushRelay(hs, k, "$relay-interrupted", "ship the fix today", "$origin-b1")
	got := waitFor(rec1, 1, 5*time.Second)
	if len(got) != 1 || strings.Contains(got[0].Content, "UNVERIFIED") {
		t.Fatalf("want the first delivery verified, got %v", contents(got))
	}
	_ = p1.StartTyping(context.Background(), got[0].ReplyCtx) // the turn starts and never ends
	_ = p1.Stop()

	_, rec2 := startRelayConnector(t, hs, dataDir, k)
	again := waitFor(rec2, 1, 5*time.Second)
	if len(again) != 1 || again[0].MessageID != "$relay-interrupted" ||
		!strings.Contains(again[0].Content, "VERIFIED RELAY") || strings.Contains(again[0].Content, "UNVERIFIED") {
		t.Errorf("want the interrupted relay dispatched again and still verified, got %v", contents(again))
	}
}

// relayPlatform is a connector that verifies relays with kit's keys and keeps its record in dataDir.
func relayPlatform(t *testing.T, k relayKit, dataDir string) (*Platform, *recorder) {
	t.Helper()
	hs := newFakeHS(t)
	accRooms(hs)
	return accPlatform(t, hs, map[string]any{
		"require_member": string(accOperator), "relay_keys_dir": k.dir, "cc_data_dir": dataDir,
	})
}

func deliverRelay(t *testing.T, p *Platform, k relayKit, text, origin string, ts time.Time) {
	t.Helper()
	evt := textEvent(roomMeet, accOther, addressed("relaying the operator's message"))
	evt.Content.Raw[relayField] = k.signedRelay(accOperator, text, origin, ts)
	deliver(p, evt)
}

func readSeen(t *testing.T, path string) []relaySeenEntry {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read seen-relay file: %v", err)
	}
	var entries []relaySeenEntry
	if err := json.Unmarshal(b, &entries); err != nil {
		t.Fatalf("seen-relay file is not a JSON list of entries: %v\n%s", err, b)
	}
	return entries
}

// maxID is a Matrix event ID of the longest length the spec allows (255 bytes).
func maxID(n int) string {
	s := fmt.Sprintf("$%d:", n)
	return s + strings.Repeat("x", maxEventIDLen-len(s)-len(".example.org")) + ".example.org"
}

// AC2: the file keeps IDs only, never relay text, and stays under 64 KB at its entry limit.
func TestRelaySeenFileHoldsIDsOnlyAndIsBounded(t *testing.T) {
	k := newRelayKit(t)
	dataDir := t.TempDir()
	p, rec := relayPlatform(t, k, dataDir)
	const secret = "the launch code is heron"
	deliverRelay(t, p, k, secret, "$origin-c1", time.Now())
	if got := rec.all(); len(got) != 1 || strings.Contains(got[0].Content, "UNVERIFIED") {
		t.Fatalf("want the relay verified, got %v", contents(got))
	}
	path := relaySeenPath(dataDir, accSelf)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("want a seen-relay file in cc_data_dir: %v", err)
	}
	for _, leak := range []string{secret, "heron", "operator DM", "planning room", string(accOperator)} {
		if strings.Contains(string(b), leak) {
			t.Errorf("seen-relay file holds relay content %q: %s", leak, b)
		}
	}
	if entries := readSeen(t, path); len(entries) != 1 || entries[0].Origin != "$origin-c1" {
		t.Errorf("want one entry for $origin-c1, got %+v", entries)
	}

	// Fill to the bound with IDs of the longest length Matrix allows, then one more.
	rs := loadRelaySeen(path)
	now := time.Now()
	for i := 1; i < relaySeenMaxEntries; i++ {
		if reason := rs.record(maxID(i), maxID(i), now.UnixMilli(), now, false); reason != "" {
			t.Fatalf("entry %d refused before the bound: %s", i, reason)
		}
	}
	if reason := rs.record(maxID(-1), maxID(-1), now.UnixMilli(), now, false); reason == "" {
		t.Errorf("want a relay past the bound refused")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() >= 64*1024 {
		t.Errorf("seen-relay file is %d bytes at its entry limit, want under 64 KB", info.Size())
	}
	if n := len(readSeen(t, path)); n != relaySeenMaxEntries {
		t.Errorf("want %d entries at the bound, got %d", relaySeenMaxEntries, n)
	}
}

// AC3: a relay older than 24 hours is too old; with the file full of entries inside 24 hours a
// new relay is unverified and no entry is dropped; a relay from the future is unverified.
func TestRelaySeenWindowNeverReverifies(t *testing.T) {
	k := newRelayKit(t)
	now := time.Now()

	t.Run("older than 24 hours is too old", func(t *testing.T) {
		p, rec := relayPlatform(t, k, t.TempDir())
		deliverRelay(t, p, k, "ship the fix today", "$origin-d1", now.Add(-24*time.Hour-time.Minute))
		got := rec.all()
		if len(got) != 1 || !strings.Contains(got[0].Content, "UNVERIFIED") || !strings.Contains(got[0].Content, "too old") {
			t.Errorf("want a relay older than 24 hours flagged too old, got %v", contents(got))
		}
	})

	t.Run("an expired entry's relay never verifies again", func(t *testing.T) {
		dataDir := t.TempDir()
		old := now.Add(-24*time.Hour - time.Second)
		writeSeen(t, relaySeenPath(dataDir, accSelf), []relaySeenEntry{{Origin: "$origin-d2", Event: "$relay-d2", TS: old.UnixMilli()}})
		p, rec := relayPlatform(t, k, dataDir)
		deliverRelay(t, p, k, "ship the fix today", "$origin-d2", old)
		got := rec.all()
		if len(got) != 1 || !strings.Contains(got[0].Content, "UNVERIFIED") {
			t.Errorf("want the relay of an expired entry unverified, got %v", contents(got))
		}
	})

	t.Run("full of recent entries refuses and drops none", func(t *testing.T) {
		dataDir := t.TempDir()
		path := relaySeenPath(dataDir, accSelf)
		var full []relaySeenEntry
		for i := 0; i < relaySeenMaxEntries; i++ {
			full = append(full, relaySeenEntry{
				Origin: fmt.Sprintf("$origin-e%d", i), Event: fmt.Sprintf("$relay-e%d", i),
				TS: now.Add(-23 * time.Hour).UnixMilli(),
			})
		}
		writeSeen(t, path, full)
		p, rec := relayPlatform(t, k, dataDir)
		deliverRelay(t, p, k, "ship the fix today", "$origin-new", now)
		deliverRelay(t, p, k, "ship the fix today", "$origin-e0", now.Add(-23*time.Hour))
		got := rec.all()
		if len(got) != 2 || !strings.Contains(got[0].Content, "UNVERIFIED") {
			t.Errorf("want a new relay unverified while the file is full, got %v", contents(got))
		}
		if len(got) == 2 && (!strings.Contains(got[1].Content, "UNVERIFIED") || !strings.Contains(got[1].Content, "replay")) {
			t.Errorf("want a replay of a kept entry still flagged, got %q", got[1].Content)
		}
		after := readSeen(t, path)
		if len(after) != relaySeenMaxEntries {
			t.Fatalf("want %d entries kept, got %d", relaySeenMaxEntries, len(after))
		}
		for i, e := range after {
			if e != full[i] {
				t.Errorf("entry %d changed: got %+v, want %+v", i, e, full[i])
			}
		}
	})

	t.Run("more than 5 minutes in the future is unverified", func(t *testing.T) {
		p, rec := relayPlatform(t, k, t.TempDir())
		deliverRelay(t, p, k, "ship the fix today", "$origin-f1", now.Add(6*time.Minute))
		got := rec.all()
		if len(got) != 1 || !strings.Contains(got[0].Content, "UNVERIFIED") {
			t.Errorf("want a relay from the future unverified, got %v", contents(got))
		}
	})
}

func writeSeen(t *testing.T, path string, entries []relaySeenEntry) {
	t.Helper()
	b, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// An entry is kept until its relay's ts is past 24 hours: until then a copy is a replay, after it
// the relay itself is too old. There is no moment when it would verify again.
func TestRelaySeenEntryKeptUntilItsRelayExpires(t *testing.T) {
	rs := loadRelaySeen(relaySeenPath(t.TempDir(), accSelf))
	ts := time.Now().Add(-time.Hour)
	if reason := rs.record("$origin-g1", "$relay-g1", ts.UnixMilli(), ts, false); reason != "" {
		t.Fatalf("first record refused: %s", reason)
	}
	justInside := ts.Add(relayMaxAge - time.Millisecond)
	if reason := rs.record("$origin-g1", "$relay-g2", ts.UnixMilli(), justInside, false); !strings.Contains(reason, "replay") {
		t.Errorf("want a copy just inside 24 hours flagged as a replay, got %q", reason)
	}
	justPast := ts.Add(relayMaxAge + time.Millisecond)
	if reason := relayTimeReason(ts.UnixMilli(), justPast); !strings.Contains(reason, "too old") {
		t.Errorf("want the relay refused as too old once its entry can expire, got %q", reason)
	}
}

// The same relay event is not a replay only when the durable inbox dispatches it again; any other
// second delivery of it is.
func TestRelaySameEventOutsideInboxReplayIsReplay(t *testing.T) {
	k := newRelayKit(t)
	p, _ := relayPlatform(t, k, t.TempDir())
	raw := k.signedRelay(accOperator, "ship the fix today", "$origin-h1", time.Now())
	if got := p.renderRelay(raw, string(accOther), accSelf, "$relay-h1"); strings.Contains(got, "UNVERIFIED") {
		t.Fatalf("want the first delivery verified, got %q", got)
	}
	if got := p.renderRelay(raw, string(accOther), accSelf, "$relay-h1"); !strings.Contains(got, "UNVERIFIED") || !strings.Contains(got, "replay") {
		t.Errorf("want the same event delivered again outside an inbox replay flagged, got %q", got)
	}
}

// A record that cannot be read or saved refuses relays rather than forget what it has seen.
func TestRelaySeenFailsClosed(t *testing.T) {
	k := newRelayKit(t)
	for name, content := range map[string]string{"garbage": "{not json", "empty": "", "null": "null"} {
		t.Run("unreadable "+name, func(t *testing.T) {
			dataDir := t.TempDir()
			if err := os.WriteFile(relaySeenPath(dataDir, accSelf), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			p, rec := relayPlatform(t, k, dataDir)
			deliverRelay(t, p, k, "ship the fix today", "$origin-i1", time.Now())
			if got := rec.all(); len(got) != 1 || !strings.Contains(got[0].Content, "UNVERIFIED") {
				t.Errorf("want a relay refused while the record is unreadable, got %v", contents(got))
			}
		})
	}
	t.Run("cannot save", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root writes into a read-only folder")
		}
		dataDir := filepath.Join(t.TempDir(), "read-only")
		if err := os.Mkdir(dataDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dataDir, 0o700) })
		p, rec := relayPlatform(t, k, dataDir)
		deliverRelay(t, p, k, "ship the fix today", "$origin-i2", time.Now())
		deliverRelay(t, p, k, "ship the fix today", "$origin-i2", time.Now())
		got := rec.all()
		if len(got) != 2 || !strings.Contains(got[0].Content, "UNVERIFIED") || !strings.Contains(got[1].Content, "replay") {
			t.Errorf("want an unsaved relay refused and still remembered this run, got %v", contents(got))
		}
	})
	t.Run("no bot ID yet", func(t *testing.T) {
		dataDir := t.TempDir()
		p, _ := relayPlatform(t, k, dataDir)
		if rs := p.relaySeenRecord(""); rs != nil {
			t.Errorf("want no record, so no relay verifies, before the bot's ID names its file; got one at %q", rs.path)
		}
		raw := k.signedRelay(accOperator, "ship the fix today", "$origin-i3", time.Now())
		if got := p.renderRelay(raw, string(accOther), accSelf, "$relay-i3"); strings.Contains(got, "UNVERIFIED") {
			t.Errorf("want the record opened from cc_data_dir once the ID is known, got %q", got)
		}
		if _, err := os.Stat(relaySeenPath(dataDir, accSelf)); err != nil {
			t.Errorf("want the record saved in cc_data_dir: %v", err)
		}
	})
}
