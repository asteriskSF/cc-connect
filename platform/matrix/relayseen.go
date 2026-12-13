package matrix

// The seen-relay record: the origin event of every relay the connector has
// verified, so a later copy of the same operator message is flagged as a
// replay, also after a restart. With cc_data_dir it is kept in
// <cc_data_dir>/matrix-relay-seen-<bot localpart>.json (IDs and times only,
// never relay text); without it, in memory as before.
//
// A relay's payload time bounds how long its entry is needed: a relay older
// than relayMaxAge is refused as too old, so its entry is dropped only once
// its time is past that age, never while the relay could still verify. When
// the record is full of entries still inside that window, new relays are
// refused rather than an entry dropped.

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"maunium.net/go/mautrix/id"
)

const (
	// maxEventIDLen is the longest event ID Matrix allows (255 bytes).
	maxEventIDLen = 255
	// relaySeenMaxEntries bounds the record so the file stays under 64 KB
	// even when every ID is maxEventIDLen bytes (about 560 bytes an entry).
	relaySeenMaxEntries = 100
	// relayMaxAge: a relay whose payload time is older is refused; it matches
	// the inbox journal's age limit.
	relayMaxAge = inboxMaxAge
	// relayMaxSkew: a relay whose payload time is further ahead is refused.
	relayMaxSkew = 5 * time.Minute
)

type relaySeenEntry struct {
	Origin string `json:"origin_event"` // the operator's original event
	Event  string `json:"event_id"`     // the relay event that delivered it
	TS     int64  `json:"ts"`           // the relay's signed payload time, unix milliseconds
}

type relaySeen struct {
	mu      sync.Mutex
	path    string // "" keeps the record in memory only
	entries []relaySeenEntry
	// broken is set when the file exists but cannot be read: every relay is
	// refused, since an empty record would let old relays verify again.
	broken error
}

// relaySeenPath is the seen-relay file of the bot selfID in dataDir.
func relaySeenPath(dataDir string, selfID id.UserID) string {
	return filepath.Join(dataDir, "matrix-relay-seen-"+fileSafeLocalpart(selfID)+".json")
}

// loadRelaySeen reads the record at path; a missing file is an empty record
// and an empty path a record kept in memory only.
func loadRelaySeen(path string) *relaySeen {
	rs := &relaySeen{path: path}
	if path == "" {
		return rs
	}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return rs
	}
	if err == nil {
		// The record is written whole by rename, so an empty file or "null"
		// is damage, not an empty record.
		err = json.Unmarshal(b, &rs.entries)
		if err == nil && rs.entries == nil {
			err = errors.New("no entry list")
		}
	}
	if err != nil {
		rs.broken = fmt.Errorf("matrix: read seen-relay record: %w", err)
		rs.entries = nil
		slog.Error("matrix: the seen-relay record cannot be read; every relay is refused until it is fixed or removed and the connector restarted",
			"path", path, "error", err)
	}
	return rs
}

// relayTimeReason refuses a relay whose payload time ts is too old or in the
// future, or returns "".
func relayTimeReason(ts int64, now time.Time) string {
	t := time.UnixMilli(ts)
	if relayExpired(ts, now) {
		return "relayed message is too old (over 24 hours)"
	}
	if t.Sub(now) > relayMaxSkew {
		return "relayed message is dated in the future"
	}
	return ""
}

// relayExpired reports whether a relay with payload time ts is past
// relayMaxAge, so it can no longer verify and its entry is no longer needed.
func relayExpired(ts int64, now time.Time) bool {
	return now.Sub(time.UnixMilli(ts)) > relayMaxAge
}

// validEventID reports whether s looks like a Matrix event ID the record can
// hold within its size bound: "$", at most maxEventIDLen bytes, printable
// ASCII that JSON needs no escape for.
func validEventID(s string) bool {
	if len(s) < 2 || len(s) > maxEventIDLen || s[0] != '$' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= ' ' || c > '~' || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			return false
		}
	}
	return true
}

// record notes the verified relay of origin, delivered by event evt with
// payload time ts, and returns "" — or the reason to refuse it: origin was
// relayed before (a replay), the record is full or broken, or the entry
// could not be saved. redelivery is true when the durable inbox dispatches
// evt again after a restart interrupted its turn: the same event then is not
// a replay.
func (rs *relaySeen) record(origin, evt string, ts int64, now time.Time, redelivery bool) string {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.broken != nil {
		return "the record of relays already seen cannot be read"
	}
	kept := rs.entries[:0]
	for _, e := range rs.entries {
		if !relayExpired(e.TS, now) {
			kept = append(kept, e)
		}
	}
	rs.entries = kept
	for _, e := range rs.entries {
		if e.Origin == origin {
			if redelivery && evt != "" && e.Event == evt {
				return ""
			}
			return "this message was already relayed to you once (replay)"
		}
	}
	if len(rs.entries) >= relaySeenMaxEntries {
		slog.Warn("matrix: seen-relay record is full of relays under 24 hours old; refusing new relays",
			"entries", len(rs.entries))
		return "too many recent relays to remember another one"
	}
	rs.entries = append(rs.entries, relaySeenEntry{Origin: origin, Event: evt, TS: ts})
	if rs.path == "" {
		return ""
	}
	b, err := json.Marshal(rs.entries)
	if err == nil {
		err = writeFileAtomic(rs.path, b)
	}
	if err != nil {
		// Kept in memory, so this run still flags a copy; refused, since a
		// restart would forget it.
		slog.Error("matrix: write seen-relay record", "path", rs.path, "error", err)
		return "the relay could not be recorded as seen"
	}
	return ""
}

// relaySeenRecord opens the bot's seen-relay record once, from cc_data_dir
// when set. It returns nil while the bot's ID, which names the file, is not
// known.
func (p *Platform) relaySeenRecord(self id.UserID) *relaySeen {
	s := p.operatorRun
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.relaySeen == nil {
		path := ""
		if p.ccDataDir != "" {
			if self == "" {
				return nil
			}
			path = relaySeenPath(p.ccDataDir, self)
		}
		s.relaySeen = loadRelaySeen(path)
	}
	return s.relaySeen
}
