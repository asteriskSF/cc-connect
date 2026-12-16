package matrix

// A fake Matrix homeserver for the cc-conn-matrix acceptance tests: just the client-API calls the
// connector makes, with rooms, members and events set up by each test, and every event the
// connector sends recorded.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	accOperator = id.UserID("@operator:example.org")
	accSelf     = id.UserID("@alpha:example.org")
	accOther    = id.UserID("@pm:example.org")
	accStranger = id.UserID("@stranger:example.org")
)

type fakeRoom struct {
	name     string
	members  map[id.UserID]string // user -> membership (join, invite, leave)
	creator  id.UserID            // sender of m.room.create; "" answers 404
	joinRule string               // m.room.join_rules; "" answers 404
}

type sentEvent struct {
	Room    id.RoomID
	Type    string
	Content map[string]any
}

type fakeHS struct {
	t   *testing.T
	srv *httptest.Server

	mu       sync.Mutex
	rooms    map[id.RoomID]*fakeRoom
	events   map[id.EventID]map[string]any // event JSON by id, for GET /event
	sent     []sentEvent
	profile  map[string]string // displayname per user
	state    []sentEvent       // state events the connector set
	syncs    chan map[string]any
	nextTxn  int
	syncSeen int
	sinces   []string // the since parameter of every /sync, in order
}

func newFakeHS(t *testing.T) *fakeHS {
	t.Helper()
	hs := &fakeHS{
		t:       t,
		rooms:   map[id.RoomID]*fakeRoom{},
		events:  map[id.EventID]map[string]any{},
		profile: map[string]string{},
		syncs:   make(chan map[string]any, 16),
	}
	hs.srv = httptest.NewServer(http.HandlerFunc(hs.serve))
	t.Cleanup(hs.srv.Close)
	return hs
}

func (hs *fakeHS) room(rid id.RoomID, name string, members map[id.UserID]string) {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	hs.rooms[rid] = &fakeRoom{name: name, members: members}
}

func (hs *fakeHS) sentEvents() []sentEvent {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	return append([]sentEvent(nil), hs.sent...)
}

func (hs *fakeHS) stateEvents() []sentEvent {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	return append([]sentEvent(nil), hs.state...)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func notFound(w http.ResponseWriter) {
	writeJSON(w, http.StatusNotFound, map[string]string{"errcode": "M_NOT_FOUND", "error": "not found"})
}

func (hs *fakeHS) serve(w http.ResponseWriter, r *http.Request) {
	p := r.URL.EscapedPath()
	const v3 = "/_matrix/client/v3/"
	if p == "/_matrix/client/versions" {
		writeJSON(w, 200, map[string]any{"versions": []string{"v1.11"}})
		return
	}
	if !strings.HasPrefix(p, v3) {
		notFound(w)
		return
	}
	parts := strings.Split(strings.TrimPrefix(p, v3), "/")
	for i := range parts {
		parts[i], _ = url.PathUnescape(parts[i])
	}
	hs.mu.Lock()
	defer hs.mu.Unlock()
	switch {
	case len(parts) == 2 && parts[0] == "account" && parts[1] == "whoami":
		writeJSON(w, 200, map[string]any{"user_id": accSelf, "device_id": "TESTDEVICE"})
	case len(parts) == 3 && parts[0] == "user" && parts[2] == "filter":
		writeJSON(w, 200, map[string]any{"filter_id": "1"})
	case len(parts) == 1 && parts[0] == "sync":
		hs.syncSeen++
		n := hs.syncSeen
		hs.sinces = append(hs.sinces, r.URL.Query().Get("since"))
		hs.mu.Unlock()
		var batch map[string]any
		select {
		case batch = <-hs.syncs:
		case <-time.After(100 * time.Millisecond):
		case <-r.Context().Done():
		}
		hs.mu.Lock()
		if batch == nil {
			batch = map[string]any{}
		}
		batch["next_batch"] = fmt.Sprintf("s%d", n)
		writeJSON(w, 200, batch)
	case len(parts) >= 3 && parts[0] == "rooms":
		hs.serveRoom(w, r, id.RoomID(parts[1]), parts[2:])
	case len(parts) == 3 && parts[0] == "profile" && parts[2] == "displayname":
		if r.Method == http.MethodPut {
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			hs.profile[parts[1]] = body["displayname"]
			writeJSON(w, 200, map[string]any{})
			return
		}
		if name, ok := hs.profile[parts[1]]; ok {
			writeJSON(w, 200, map[string]any{"displayname": name})
			return
		}
		notFound(w)
	case len(parts) == 2 && parts[0] == "join":
		writeJSON(w, 200, map[string]any{"room_id": parts[1]})
	case len(parts) == 1 && parts[0] == "joined_rooms":
		var joined []string
		for rid, room := range hs.rooms {
			if room.members[accSelf] == "join" {
				joined = append(joined, string(rid))
			}
		}
		writeJSON(w, 200, map[string]any{"joined_rooms": joined})
	case len(parts) == 1 && parts[0] == "createRoom":
		var body struct {
			Name   string      `json:"name"`
			Invite []id.UserID `json:"invite"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		rid := id.RoomID(fmt.Sprintf("!created%d:example.org", len(hs.rooms)+1))
		members := map[id.UserID]string{accSelf: "join"}
		for _, u := range body.Invite {
			members[u] = inviteeMembership(u)
		}
		hs.rooms[rid] = &fakeRoom{name: body.Name, members: members, creator: accSelf, joinRule: "invite"}
		writeJSON(w, 200, map[string]any{"room_id": rid})
	default:
		writeJSON(w, 200, map[string]any{})
	}
}

func (hs *fakeHS) serveRoom(w http.ResponseWriter, r *http.Request, rid id.RoomID, rest []string) {
	room := hs.rooms[rid]
	switch rest[0] {
	case "members":
		if room == nil {
			notFound(w)
			return
		}
		var chunk []map[string]any
		for u, m := range room.members {
			chunk = append(chunk, map[string]any{
				"type": "m.room.member", "state_key": string(u), "sender": string(u),
				"room_id": string(rid), "event_id": "$m-" + string(u), "origin_server_ts": 1,
				"content": map[string]any{"membership": m},
			})
		}
		writeJSON(w, 200, map[string]any{"chunk": chunk})
	case "joined_members":
		if room == nil {
			notFound(w)
			return
		}
		joined := map[string]any{}
		for u, m := range room.members {
			if m == "join" {
				joined[string(u)] = map[string]any{}
			}
		}
		writeJSON(w, 200, map[string]any{"joined": joined})
	case "send":
		var content map[string]any
		_ = json.NewDecoder(r.Body).Decode(&content)
		hs.sent = append(hs.sent, sentEvent{Room: rid, Type: rest[1], Content: content})
		hs.nextTxn++
		writeJSON(w, 200, map[string]any{"event_id": fmt.Sprintf("$sent%d", hs.nextTxn)})
	case "invite":
		if room == nil {
			notFound(w)
			return
		}
		var body struct {
			UserID id.UserID `json:"user_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		room.members[body.UserID] = inviteeMembership(body.UserID)
		writeJSON(w, 200, map[string]any{})
	case "event":
		if len(rest) > 1 {
			if e, ok := hs.events[id.EventID(rest[1])]; ok {
				writeJSON(w, 200, e)
				return
			}
		}
		notFound(w)
	case "state":
		if r.Method == http.MethodPut {
			var content map[string]any
			_ = json.NewDecoder(r.Body).Decode(&content)
			hs.state = append(hs.state, sentEvent{Room: rid, Type: rest[1], Content: content})
			writeJSON(w, 200, map[string]any{"event_id": "$state"})
			return
		}
		if len(rest) > 1 && rest[1] == "m.room.create" && room != nil && room.creator != "" {
			writeJSON(w, 200, map[string]any{"type": "m.room.create", "state_key": "", "sender": string(room.creator),
				"room_id": string(rid), "event_id": "$create-" + string(rid), "origin_server_ts": 1, "content": map[string]any{}})
			return
		}
		if len(rest) > 1 && rest[1] == "m.room.join_rules" && room != nil && room.joinRule != "" {
			writeJSON(w, 200, map[string]any{"join_rule": room.joinRule})
			return
		}
		if len(rest) > 1 && rest[1] == "m.room.name" && room != nil && room.name != "" {
			writeJSON(w, 200, map[string]any{"name": room.name})
			return
		}
		notFound(w)
	default:
		writeJSON(w, 200, map[string]any{})
	}
}

// inviteeMembership: an invited bot joins at once (its bridge auto-joins); the
// operator stays invited until they accept.
func inviteeMembership(u id.UserID) string {
	if u == accOperator {
		return "invite"
	}
	return "join"
}

// accPlatform builds a connector from opts, wired to hs and a recording handler, without starting sync.
func accPlatform(t *testing.T, hs *fakeHS, opts map[string]any) (*Platform, *recorder) {
	t.Helper()
	base := map[string]any{"homeserver": hs.srv.URL, "access_token": "test-token", "user_id": string(accSelf)}
	for k, v := range opts {
		base[k] = v
	}
	pl, err := New(base)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p := pl.(*Platform)
	client, err := mautrix.NewClient(hs.srv.URL, accSelf, "test-token")
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, ok := p.publishClient(client, accSelf); !ok {
		t.Fatal("publishClient refused")
	}
	rec := &recorder{}
	p.handler = rec.handle
	return p, rec
}

type recorder struct {
	mu   sync.Mutex
	msgs []*core.Message
}

func (r *recorder) handle(_ core.Platform, m *core.Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, m)
}

func (r *recorder) all() []*core.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*core.Message(nil), r.msgs...)
}

var accEventSeq int

// textEvent is a plain message from sender in room, sent now.
func textEvent(room id.RoomID, sender id.UserID, body string) *event.Event {
	accEventSeq++
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: body}
	return &event.Event{
		Type: event.EventMessage, RoomID: room, Sender: sender,
		ID:        id.EventID(fmt.Sprintf("$acc%d-%d", accEventSeq, time.Now().UnixNano())),
		Timestamp: time.Now().UnixMilli(),
		Content:   event.Content{Parsed: content, Raw: map[string]any{"msgtype": "m.text", "body": body}},
	}
}

func deliver(p *Platform, evt *event.Event) {
	p.handleMessage(context.Background(), evt)
}

// sentBodies lists the body of every m.room.message the connector sent to room, with its msgtype.
func sentBodies(hs *fakeHS, room id.RoomID) []string {
	var out []string
	for _, e := range hs.sentEvents() {
		if e.Room == room && e.Type == "m.room.message" {
			out = append(out, fmt.Sprintf("%v: %v", e.Content["msgtype"], e.Content["body"]))
		}
	}
	return out
}
