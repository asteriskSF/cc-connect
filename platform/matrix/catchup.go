package matrix

// Catch-up after a stop: with cc_data_dir, the connector keeps its sync
// position in <cc_data_dir>/matrix-sync-<bot localpart>.json and resumes from
// it, so a message sent while the bridge was stopped is answered once after it
// starts again. Only the first response after resuming skips the old-message
// filter, and within it only the newest catchUpMaxPerRoom messages per room
// from the last inboxMaxAge; the room is told how many earlier ones were
// skipped. A first start ever (no position) answers no old history, as before.
//
// mautrix saves the position before it handles a batch, so a crash while a
// batch is being handled can lose that batch's messages that were not yet
// journalled. No backfill: what the server leaves out of a cut-short
// ("limited") timeline is only counted in the notice.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// catchUpMaxPerRoom is how many messages per room the first response after
// resuming may deliver; older ones in that response are skipped.
const catchUpMaxPerRoom = 10

// syncPosition is the saved sync position file.
type syncPosition struct {
	NextBatch string    `json:"next_batch"`
	SavedAt   time.Time `json:"saved_at"`
}

// fileSyncStore is a mautrix.SyncStore that keeps the next-batch token in a
// file, written atomically. The filter ID stays in memory: it is created again
// on each start.
type fileSyncStore struct {
	mu        sync.Mutex
	path      string
	nextBatch string
	filterID  string
}

var _ mautrix.SyncStore = (*fileSyncStore)(nil)

// syncPositionPath is the sync position file of the bot selfID in dataDir.
func syncPositionPath(dataDir string, selfID id.UserID) string {
	return filepath.Join(dataDir, "matrix-sync-"+fileSafeLocalpart(selfID)+".json")
}

// loadSyncStore reads the position at path. A missing file is a first start;
// an unreadable or corrupt one is logged and also means a fresh start.
func loadSyncStore(path string) *fileSyncStore {
	s := &fileSyncStore{path: path}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s
	}
	if err != nil {
		slog.Warn("matrix: cannot read the saved sync position; starting fresh", "path", path, "error", err)
		return s
	}
	var pos syncPosition
	if err := json.Unmarshal(b, &pos); err != nil {
		slog.Warn("matrix: saved sync position is corrupt; starting fresh", "path", path, "error", err)
		return s
	}
	s.nextBatch = pos.NextBatch
	return s
}

func (s *fileSyncStore) token() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextBatch
}

func (s *fileSyncStore) SaveFilterID(_ context.Context, _ id.UserID, filterID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.filterID = filterID
	return nil
}

func (s *fileSyncStore) LoadFilterID(_ context.Context, _ id.UserID) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.filterID, nil
}

// SaveNextBatch writes the position when it changes. A failed write is
// logged, not returned: returning it would stop syncing, and the cost of a
// stale position is answering a little old history after a restart.
func (s *fileSyncStore) SaveNextBatch(_ context.Context, _ id.UserID, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if token == s.nextBatch {
		return nil
	}
	s.nextBatch = token
	b, err := json.Marshal(syncPosition{NextBatch: token, SavedAt: time.Now().UTC()})
	if err != nil {
		slog.Error("matrix: encode sync position", "error", err)
		return nil
	}
	if err := writeFileAtomic(s.path, b); err != nil {
		slog.Error("matrix: write sync position", "path", s.path, "error", err)
	}
	return nil
}

func (s *fileSyncStore) LoadNextBatch(_ context.Context, _ id.UserID) (string, error) {
	return s.token(), nil
}

// openSyncStore loads the bot's sync position once per process, when
// cc_data_dir is set; later connections reuse it.
func (p *Platform) openSyncStore(selfID id.UserID) *fileSyncStore {
	if p.ccDataDir == "" || selfID == "" {
		return nil
	}
	p.syncStoreOnce.Do(func() {
		p.syncStore = loadSyncStore(syncPositionPath(p.ccDataDir, selfID))
	})
	return p.syncStore
}

// catchUp is one connection's plan for the first response after resuming.
type catchUp struct {
	token   string // the position the connection resumed from; "" for none
	mu      sync.Mutex
	deliver map[id.EventID]bool // past the old-message filter
	skip    map[id.EventID]bool // dropped: too old, or beyond the newest per room
}

type catchUpVerdict int

const (
	catchUpNone    catchUpVerdict = iota // not a resumed response: filter as usual
	catchUpDeliver                       // deliver despite its age
	catchUpSkip                          // drop
)

// verdict tells handleMessageEvent what to do with evtID, seen in the sync
// response that ctx belongs to.
func (cu *catchUp) verdict(ctx context.Context, evtID id.EventID) catchUpVerdict {
	if cu == nil || cu.token == "" {
		return catchUpNone
	}
	if since, _ := ctx.Value(mautrix.SyncTokenContextKey).(string); since != cu.token {
		return catchUpNone
	}
	cu.mu.Lock()
	defer cu.mu.Unlock()
	switch {
	case cu.deliver[evtID]:
		return catchUpDeliver
	case cu.skip[evtID]:
		return catchUpSkip
	}
	return catchUpNone
}

// roomSkips is one room's skipped count in a resumed response.
type roomSkips struct {
	room    id.RoomID
	skipped int
	limited bool
}

// plan sorts the messages of the resumed response res: per joined room, the
// newest catchUpMaxPerRoom from the last inboxMaxAge are delivered, the rest
// skipped. It returns the rooms to tell about skipped messages.
func (cu *catchUp) plan(res *mautrix.RespSync, self id.UserID, operator string, now time.Time) []roomSkips {
	cu.mu.Lock()
	defer cu.mu.Unlock()
	cu.deliver = map[id.EventID]bool{}
	cu.skip = map[id.EventID]bool{}
	var notices []roomSkips
	for roomID, data := range res.Rooms.Join {
		if data == nil {
			continue
		}
		var msgs []*event.Event
		for _, evt := range data.Timeline.Events {
			if evt == nil || evt.Sender == self {
				continue
			}
			if !catchUpCandidate(evt, operator) {
				continue
			}
			msgs = append(msgs, evt)
		}
		sort.SliceStable(msgs, func(i, j int) bool { return msgs[i].Timestamp > msgs[j].Timestamp })
		skipped := 0
		for i, evt := range msgs {
			if i < catchUpMaxPerRoom && now.Sub(time.UnixMilli(evt.Timestamp)) <= inboxMaxAge {
				cu.deliver[evt.ID] = true
				continue
			}
			cu.skip[evt.ID] = true
			skipped++
		}
		if skipped > 0 || data.Timeline.Limited {
			notices = append(notices, roomSkips{room: roomID, skipped: skipped, limited: data.Timeline.Limited})
		}
	}
	return notices
}

// onResumedSync is the sync listener that plans the first response after
// resuming and tells each room what was skipped.
func (p *Platform) onResumedSync(ctx context.Context, cu *catchUp, res *mautrix.RespSync, since string) {
	if cu == nil || cu.token == "" || since != cu.token {
		return
	}
	notices := cu.plan(res, p.getSelfUserID(), p.requireMember, time.Now())
	if len(notices) == 0 {
		return
	}
	go func() {
		for _, n := range notices {
			if ctx.Err() != nil {
				return
			}
			if p.requireMember != "" && !p.roomHasMember(ctx, n.room, p.requireMember) {
				continue
			}
			slog.Info("matrix: messages skipped while offline", "room", n.room, "skipped", n.skipped, "limited", n.limited)
			p.sendNotice(ctx, replyContext{roomID: n.room}, p.skippedNotice(n))
		}
	}()
}

func (p *Platform) skippedNotice(n roomSkips) string {
	switch {
	case n.limited:
		return p.localize(core.MsgCatchUpSkippedSome, "Some earlier messages were skipped while I was offline.")
	case n.skipped == 1:
		return p.localize(core.MsgCatchUpSkippedOne, "1 earlier message was skipped while I was offline.")
	}
	return fmt.Sprintf(p.localize(core.MsgCatchUpSkippedMany, "%d earlier messages were skipped while I was offline."), n.skipped)
}

// catchUpVerdictFor is the verdict for evtID in the connection's current plan.
func (p *Platform) catchUpVerdictFor(ctx context.Context, evtID id.EventID) catchUpVerdict {
	return p.catchUp.Load().verdict(ctx, evtID)
}

// catchUpCandidate reports whether a timeline event may count as a message to
// answer: an m.room.message or an encrypted event (its content is not
// readable yet). With an operator (require_member), the cheap filters of
// handleMessageEvent apply first, so others' edits and other bridges' notices
// neither take a place among the newest nor count as skipped.
func catchUpCandidate(evt *event.Event, operator string) bool {
	switch evt.Type {
	case event.EventEncrypted:
		return true
	case event.EventMessage:
	default:
		return false
	}
	if operator == "" || evt.Sender.String() == operator {
		return true
	}
	if msgtype, _ := evt.Content.Raw["msgtype"].(string); msgtype == string(event.MsgNotice) {
		return false
	}
	if rel, _ := evt.Content.Raw["m.relates_to"].(map[string]any); rel != nil {
		if t, _ := rel["rel_type"].(string); t == string(event.RelReplace) {
			return false
		}
	}
	return true
}
