package matrix

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
	"maunium.net/go/mautrix/id"
)

// inboxPlatform builds a connector for bot self on dataDir and opens its journal.
func inboxPlatform(t *testing.T, self id.UserID, dataDir string) (*Platform, *recorder) {
	t.Helper()
	pl, err := New(map[string]any{
		"homeserver": "https://matrix.example.org", "access_token": "test-token",
		"user_id": string(self), "cc_data_dir": dataDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	p := pl.(*Platform)
	rec := &recorder{}
	p.handler = rec.handle
	p.openInbox(self)
	return p, rec
}

func journalled(p *Platform) []id.EventID {
	var out []id.EventID
	for _, e := range p.inbox.Load().snapshot() {
		out = append(out, e.Event)
	}
	return out
}

// C11 (design test 4): two bridges sharing a data folder keep separate journals.
func TestInboxJournalPerBot(t *testing.T) {
	dataDir := t.TempDir()
	botA, botB := id.UserID("@alpha:example.org"), id.UserID("@beta:example.org")

	pa, _ := inboxPlatform(t, botA, dataDir)
	pb, _ := inboxPlatform(t, botB, dataDir)
	pa.journalAndDispatch(&core.Message{Content: "for alpha", ReplyCtx: replyContext{roomID: roomDM, messageID: "$a1"}})
	pb.journalAndDispatch(&core.Message{Content: "for beta", ReplyCtx: replyContext{roomID: roomDM, messageID: "$b1"}})
	pb.journalAndDispatch(&core.Message{Content: "for beta too", ReplyCtx: replyContext{roomID: roomMeet, messageID: "$b2"}})
	// beta's first turn ends; alpha's never does
	pb.StartTyping(context.Background(), replyContext{roomID: roomDM, messageID: "$b1"})()

	files, _ := filepath.Glob(filepath.Join(dataDir, "matrix-inbox-*.json"))
	if len(files) != 2 {
		t.Fatalf("want one journal file per bot, got %v", files)
	}

	ra, _ := inboxPlatform(t, botA, dataDir)
	rb, _ := inboxPlatform(t, botB, dataDir)
	if got := journalled(ra); len(got) != 1 || got[0] != "$a1" {
		t.Errorf("alpha replays only its own unfinished message, got %v", got)
	}
	if got := journalled(rb); len(got) != 1 || got[0] != "$b2" {
		t.Errorf("beta replays only its own unfinished message, got %v", got)
	}
}

// The journal never holds message text, and engine commands are not journalled.
func TestInboxJournalHoldsIDsOnlyAndSkipsCommands(t *testing.T) {
	dataDir := t.TempDir()
	p, rec := inboxPlatform(t, accSelf, dataDir)
	p.journalAndDispatch(&core.Message{Content: "the secret codename is heron", ReplyCtx: replyContext{roomID: roomDM, messageID: "$m1"}})
	p.journalAndDispatch(&core.Message{Content: "/new", ReplyCtx: replyContext{roomID: roomDM, messageID: "$m2"}})
	if n := len(rec.all()); n != 2 {
		t.Fatalf("want both dispatched, got %d", n)
	}
	if got := journalled(p); len(got) != 1 || got[0] != "$m1" {
		t.Errorf("want only the message journalled, got %v", got)
	}
	b, err := os.ReadFile(inboxPath(dataDir, accSelf))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "heron") {
		t.Errorf("the journal must not hold message text: %s", b)
	}
}

// The stop function may be called more than once; the entry goes on the first call.
func TestInboxStopTypingIsIdempotent(t *testing.T) {
	p, _ := inboxPlatform(t, accSelf, t.TempDir())
	rc := replyContext{roomID: roomDM, messageID: "$m1"}
	p.journalAndDispatch(&core.Message{Content: "hello", ReplyCtx: rc})
	stop := p.StartTyping(context.Background(), rc)
	stop()
	stop()
	if got := journalled(p); len(got) != 0 {
		t.Errorf("want the finished turn out of the journal, got %v", got)
	}
}

// Without cc_data_dir there is no journal, as before.
func TestInboxOffWithoutDataDir(t *testing.T) {
	p, _ := inboxPlatform(t, accSelf, "")
	if p.inbox.Load() != nil {
		t.Errorf("want no journal without cc_data_dir")
	}
	p.journalAndDispatch(&core.Message{Content: "hello", ReplyCtx: replyContext{roomID: roomDM, messageID: "$m1"}})
	p.StartTyping(context.Background(), replyContext{roomID: roomDM, messageID: "$m1"})()
}

// Regression (review B1): after a restart the first sync carries the
// interrupted message again as history. Its live copy is older than start-up
// and dropped; it must not make the replay skip the message as a duplicate.
func TestInboxReplayWhenFirstSyncCarriesTheMessage(t *testing.T) {
	hs := newFakeHS(t)
	accRooms(hs)
	dataDir := t.TempDir()
	evtID := id.EventID("$interrupted")
	raw := map[string]any{
		"type": "m.room.message", "room_id": string(roomDM), "sender": string(accOperator),
		"event_id": string(evtID), "origin_server_ts": time.Now().Add(-time.Hour).UnixMilli(),
		"content": map[string]any{"msgtype": "m.text", "body": "deploy the fix"},
	}
	hs.mu.Lock()
	hs.events[evtID] = raw
	hs.mu.Unlock()
	in := &inbox{path: inboxPath(dataDir, accSelf)}
	in.add(roomDM, evtID)
	hs.syncs <- map[string]any{"rooms": map[string]any{"join": map[string]any{
		string(roomDM): map[string]any{"timeline": map[string]any{"events": []any{raw}}},
	}}}

	_, rec := startWith(t, hs, dataDir)
	waitFor(rec, 1, 3*time.Second)
	time.Sleep(300 * time.Millisecond)
	got := rec.all()
	if len(got) != 1 || got[0].MessageID != string(evtID) {
		t.Fatalf("want the interrupted message dispatched exactly once, got %v", contents(got))
	}
}

// A message the engine reports consumed leaves the journal, unless the
// connector is stopping: then it is kept for the next start, as a turn cut
// short by the shutdown is.
func TestInboxConsumedMessageLeavesJournalUnlessStopping(t *testing.T) {
	p, _ := inboxPlatform(t, accSelf, t.TempDir())
	used := replyContext{roomID: roomDM, messageID: "$used"}
	kept := replyContext{roomID: roomDM, messageID: "$kept"}
	p.journalAndDispatch(&core.Message{Content: "allow", ReplyCtx: used})
	p.journalAndDispatch(&core.Message{Content: "queued", ReplyCtx: kept})

	p.MessageConsumed(used)
	if got := journalled(p); len(got) != 1 || got[0] != kept.messageID {
		t.Fatalf("want the consumed message out of the journal, got %v", got)
	}

	p.mu.Lock()
	p.stopping = true
	p.mu.Unlock()
	p.MessageConsumed(kept)
	if got := journalled(p); len(got) != 1 || got[0] != kept.messageID {
		t.Errorf("a message reported consumed during shutdown must stay journalled, got %v", got)
	}
}
