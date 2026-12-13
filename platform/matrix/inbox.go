package matrix

// The durable inbox: a message accepted for dispatch is journalled until its
// turn ends (the engine calls the stop function StartTyping returned), so a
// message whose turn a restart interrupted is dispatched again after the next
// start instead of being lost. Delivery is at least once: a stop after the
// reply was sent and before the turn ended answers the message twice. A
// message the engine uses without a turn (a permission answer, a stale or
// dropped message) leaves the journal when the engine reports it consumed.
//
// The journal holds room and event IDs only, never message text, in
// <cc_data_dir>/matrix-inbox-<bot localpart>.json, so bridges sharing a data
// folder keep separate journals.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	// inboxMaxEntries bounds the journal (about 150 bytes an entry, so under
	// 64 KB); past it the oldest entry is dropped with a warning.
	inboxMaxEntries = 400
	// inboxMaxAge: an entry older than this is not replayed. It covers
	// messages whose turn never started (e.g. dropped from a queue).
	inboxMaxAge = 24 * time.Hour
)

type inboxEntry struct {
	Room  id.RoomID  `json:"room_id"`
	Event id.EventID `json:"event_id"`
	At    int64      `json:"at"` // unix milliseconds when journalled
}

type inbox struct {
	mu      sync.Mutex
	path    string
	entries []inboxEntry
}

// inboxPath is the journal file of the bot selfID in dataDir.
func inboxPath(dataDir string, selfID id.UserID) string {
	return filepath.Join(dataDir, "matrix-inbox-"+fileSafeLocalpart(selfID)+".json")
}

// fileSafeLocalpart is selfID's localpart with every character a file name
// should not hold replaced by "_", for the bot's own files in cc_data_dir.
func fileSafeLocalpart(selfID id.UserID) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' || r == '=' {
			return r
		}
		return '_'
	}, selfID.Localpart())
}

// loadInbox reads the journal at path; a missing file is an empty journal.
func loadInbox(path string) (*inbox, error) {
	in := &inbox{path: path}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return in, nil
	}
	if err != nil {
		return in, fmt.Errorf("matrix: read inbox journal: %w", err)
	}
	if len(strings.TrimSpace(string(b))) == 0 {
		return in, nil
	}
	if err := json.Unmarshal(b, &in.entries); err != nil {
		return in, fmt.Errorf("matrix: parse inbox journal: %w", err)
	}
	return in, nil
}

func (in *inbox) has(evtID id.EventID) bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.indexLocked(evtID) >= 0
}

func (in *inbox) indexLocked(evtID id.EventID) int {
	for i, e := range in.entries {
		if e.Event == evtID {
			return i
		}
	}
	return -1
}

func (in *inbox) add(room id.RoomID, evtID id.EventID) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if evtID == "" || in.indexLocked(evtID) >= 0 {
		return
	}
	in.entries = append(in.entries, inboxEntry{Room: room, Event: evtID, At: time.Now().UnixMilli()})
	if over := len(in.entries) - inboxMaxEntries; over > 0 {
		slog.Warn("matrix: inbox journal full; dropping its oldest entries", "dropped", over)
		in.entries = append([]inboxEntry(nil), in.entries[over:]...)
	}
	in.saveLocked()
}

func (in *inbox) remove(evtID id.EventID) {
	in.mu.Lock()
	defer in.mu.Unlock()
	i := in.indexLocked(evtID)
	if i < 0 {
		return
	}
	in.entries = append(in.entries[:i], in.entries[i+1:]...)
	in.saveLocked()
}

func (in *inbox) snapshot() []inboxEntry {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]inboxEntry(nil), in.entries...)
}

// saveLocked writes the journal to a temporary file and renames it over the
// journal, so a crash never leaves half a file.
func (in *inbox) saveLocked() {
	b, err := json.Marshal(in.entries)
	if err != nil {
		slog.Error("matrix: encode inbox journal", "error", err)
		return
	}
	if err := writeFileAtomic(in.path, b); err != nil {
		slog.Error("matrix: write inbox journal", "path", in.path, "error", err)
	}
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	// The rename changes the folder; until the folder is synced, a power loss
	// can bring back the previous file.
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("sync folder after rename: %w", err)
	}
	return nil
}

// openInbox loads the bot's journal once, when cc_data_dir is set.
func (p *Platform) openInbox(selfID id.UserID) {
	if p.ccDataDir == "" || selfID == "" || p.inbox.Load() != nil {
		return
	}
	in, err := loadInbox(inboxPath(p.ccDataDir, selfID))
	if err != nil {
		slog.Warn("matrix: starting with an empty inbox journal", "error", err)
	}
	p.inbox.CompareAndSwap(nil, in)
}

// journalAndDispatch journals the message as unfinished, then dispatches it.
// Commands for the engine ("/..."), which start no agent turn, are not
// journalled.
func (p *Platform) journalAndDispatch(msg *core.Message) {
	if in := p.inbox.Load(); in != nil && !strings.HasPrefix(strings.TrimSpace(msg.Content), "/") {
		if rc, ok := msg.ReplyCtx.(replyContext); ok {
			in.add(rc.roomID, rc.messageID)
		}
	}
	p.dispatch(msg)
}

// awaitingReplay reports whether a live event is one the journal holds: it
// was dispatched before and its turn has not ended. The live copy is left to
// the replay (after a restart, the first sync usually carries it again as
// history) or to the turn already running.
func (p *Platform) awaitingReplay(evtID id.EventID) bool {
	in := p.inbox.Load()
	return in != nil && in.has(evtID)
}

// TurnAborted implements core.TurnAbortNotifier: the turn for rctx ended
// without the agent's answer, so its typing stop must keep the message in
// the journal.
func (p *Platform) TurnAborted(rctx any) {
	if p.operatorRun == nil {
		return
	}
	if rc, ok := rctx.(replyContext); ok && rc.messageID != "" {
		p.operatorRun.abortedTurns.Store(rc.messageID, struct{}{})
	}
}

// takeAborted reports whether the engine marked the turn for evtID aborted,
// and forgets the mark.
func (p *Platform) takeAborted(evtID id.EventID) bool {
	if p.operatorRun == nil {
		return false
	}
	_, aborted := p.operatorRun.abortedTurns.LoadAndDelete(evtID)
	return aborted
}

// MessageConsumed implements core.MessageConsumedNotifier: the engine used or
// refused the message for rctx without a turn (a permission answer, a full
// queue, a stale or dropped message) and will never dispatch it, so it leaves
// the journal now instead of being dispatched again after a restart. While
// the platform is stopping the entry is kept, as StartTyping's stop keeps it:
// a drop during shutdown must not lose a message the restart would deliver.
func (p *Platform) MessageConsumed(rctx any) {
	if p.isStopping() {
		return
	}
	if rc, ok := rctx.(replyContext); ok && rc.messageID != "" {
		p.inboxDone(rc.messageID)
	}
}

// inboxDone removes a message whose turn ended from the journal.
func (p *Platform) inboxDone(evtID id.EventID) {
	if in := p.inbox.Load(); in != nil {
		in.remove(evtID)
	}
}

// replayInbox dispatches again every journalled message, fetched by ID from
// the homeserver. One the server no longer returns, one too old, and one the
// connector's rules no longer dispatch leave the journal.
func (p *Platform) replayInbox(ctx context.Context) {
	in := p.inbox.Load()
	if in == nil {
		return
	}
	for _, e := range in.snapshot() {
		if ctx.Err() != nil {
			return
		}
		if time.Since(time.UnixMilli(e.At)) > inboxMaxAge {
			slog.Warn("matrix: inbox entry too old to replay; dropping it", "event_id", e.Event, "room", e.Room)
			in.remove(e.Event)
			continue
		}
		client := p.getClient()
		if client == nil {
			return
		}
		evt, err := client.GetEvent(ctx, e.Room, e.Event)
		if err != nil {
			slog.Warn("matrix: journalled message can no longer be fetched; dropping it",
				"event_id", e.Event, "room", e.Room, "error", err)
			in.remove(e.Event)
			continue
		}
		if evt.RoomID == "" {
			evt.RoomID = e.Room
		}
		if evt.Type.Type == event.EventEncrypted.Type {
			decrypted, err := p.decryptForReplay(ctx, evt)
			if err != nil {
				slog.Warn("matrix: journalled message cannot be decrypted; dropping it", "event_id", e.Event, "error", err)
				in.remove(e.Event)
				continue
			}
			evt = decrypted
		}
		if evt.Type.Type != event.EventMessage.Type {
			slog.Warn("matrix: journalled event is not a plain message; dropping it",
				"event_id", e.Event, "type", evt.Type.Type)
			in.remove(e.Event)
			continue
		}
		evt.Type = event.EventMessage
		if evt.Content.Parsed == nil {
			if err := evt.Content.ParseRaw(evt.Type); err != nil {
				slog.Warn("matrix: journalled message cannot be parsed; dropping it", "event_id", e.Event, "error", err)
				in.remove(e.Event)
				continue
			}
		}
		slog.Info("matrix: dispatching a message again after restart", "event_id", e.Event, "room", e.Room)
		if !p.handleMessageEvent(ctx, evt, true) {
			in.remove(e.Event)
		}
	}
}
