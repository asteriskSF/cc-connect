package matrix

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"

	"maunium.net/go/mautrix/id"
)

// heldAgent's session takes every prompt and never answers, so a turn stays
// in flight until the engine shuts down. Close ends the event stream, as the
// Claude Code session does when its process exits after stdin closes.
type heldAgent struct{ session *heldSession }

func (a *heldAgent) Name() string { return "held" }
func (a *heldAgent) StartSession(_ context.Context, _ string) (core.AgentSession, error) {
	return a.session, nil
}
func (a *heldAgent) ListSessions(_ context.Context) ([]core.AgentSessionInfo, error) {
	return nil, nil
}
func (a *heldAgent) Stop() error { return nil }

type heldSession struct {
	events    chan core.Event
	sent      chan string
	closeOnce sync.Once
	closed    chan struct{}
}

func newHeldSession() *heldSession {
	return &heldSession{events: make(chan core.Event), sent: make(chan string, 4), closed: make(chan struct{})}
}

func (s *heldSession) Send(prompt string, _ string, _ []core.ImageAttachment, _ []core.FileAttachment) error {
	s.sent <- prompt
	return nil
}
func (s *heldSession) RespondPermission(_ string, _ core.PermissionResult) error { return nil }
func (s *heldSession) Events() <-chan core.Event                                 { return s.events }
func (s *heldSession) CurrentSessionID() string                                  { return "held" }
func (s *heldSession) Alive() bool {
	select {
	case <-s.closed:
		return false
	default:
		return true
	}
}
func (s *heldSession) Close() error {
	s.die(false)
	return nil
}

// A bridge restart with a turn in flight must not lose the message: after
// the next start it is dispatched again, exactly once. Three shutdown orders:
//   - the engine stops first (SIGTERM to cc-connect alone): it cancels its
//     context, stops the platform and closes the agent;
//   - the agent process dies first (a service manager signalling the whole
//     process group), then the engine stops;
//   - the same, with the dying agent reporting an error event first.
//
// Either way the in-flight turn's deferred typing stop runs before exit and
// must leave the message in the journal.
func TestShutdownWithTurnInFlightReplaysMessageOnce(t *testing.T) {
	t.Run("engine stops first", func(t *testing.T) { shutdownWithTurnInFlight(t, engineStopsFirst) })
	t.Run("agent dies first", func(t *testing.T) { shutdownWithTurnInFlight(t, agentDiesFirst) })
	t.Run("agent dies with an error", func(t *testing.T) { shutdownWithTurnInFlight(t, agentDiesWithError) })
}

type shutdownOrder int

const (
	engineStopsFirst shutdownOrder = iota
	agentDiesFirst
	// agentDiesWithError: the killed process reports an error event before
	// its event stream closes, as Claude Code does when stderr had output.
	agentDiesWithError
)

// die ends the session as a killed process does: it is no longer alive,
// optionally reports an error, then its event stream closes.
func (s *heldSession) die(withError bool) {
	s.closeOnce.Do(func() {
		close(s.closed)
		if withError {
			s.events <- core.Event{Type: core.EventError, Error: errors.New("process killed")}
		}
		close(s.events)
	})
}

func shutdownWithTurnInFlight(t *testing.T, order shutdownOrder) {
	hs := newFakeHS(t)
	accRooms(hs)
	dataDir := t.TempDir()

	pl, err := New(map[string]any{
		"homeserver": hs.srv.URL, "access_token": "test-token", "user_id": string(accSelf),
		"require_member": string(accOperator), "cc_data_dir": dataDir, "auto_verify": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	session := newHeldSession()
	engine := core.NewEngine("shutdown-test", &heldAgent{session: session}, []core.Platform{pl}, "", core.LangEnglish)
	if err := engine.Start(); err != nil {
		t.Fatalf("engine start: %v", err)
	}
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			_ = engine.Stop()
		}
	})

	evtID := pushMessage(hs, roomDM, accOperator, "deploy the fix")
	select {
	case <-session.sent:
	case <-time.After(5 * time.Second):
		t.Fatal("the message never reached the agent")
	}
	journal := func() []inboxEntry {
		in, _ := loadInbox(inboxPath(dataDir, accSelf))
		return in.entries
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(journal()) != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := journal(); len(got) != 1 || got[0].Event != evtID {
		t.Fatalf("want the in-flight message journalled, got %v", got)
	}

	if order != engineStopsFirst {
		session.die(order == agentDiesWithError)
		time.Sleep(300 * time.Millisecond) // the turn unwinds while the engine still runs
	}
	if err := engine.Stop(); err != nil {
		t.Fatalf("engine stop: %v", err)
	}
	stopped = true
	select {
	case <-session.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("engine stop did not close the agent session")
	}
	time.Sleep(300 * time.Millisecond) // let the interrupted turn run its deferred stop
	if got := journal(); len(got) != 1 || got[0].Event != evtID {
		t.Fatalf("a turn cut short must leave the message in the journal, got %v", got)
	}

	_, rec := startWith(t, hs, dataDir)
	waitFor(rec, 1, 3*time.Second)
	time.Sleep(300 * time.Millisecond)
	again := rec.all()
	if len(again) != 1 || again[0].MessageID != string(evtID) {
		t.Errorf("want the interrupted message dispatched again exactly once after restart, got %v", contents(again))
	}
}

// answeringSession is a heldSession that reports each permission answer.
type answeringSession struct {
	*heldSession
	answered chan core.PermissionResult
}

func (s *answeringSession) RespondPermission(_ string, r core.PermissionResult) error {
	s.answered <- r
	return nil
}

type answeringAgent struct{ session *answeringSession }

func (a *answeringAgent) Name() string { return "answering" }
func (a *answeringAgent) StartSession(_ context.Context, _ string) (core.AgentSession, error) {
	return a.session, nil
}
func (a *answeringAgent) ListSessions(_ context.Context) ([]core.AgentSessionInfo, error) {
	return nil, nil
}
func (a *answeringAgent) Stop() error { return nil }

// A permission answer ("allow") is used by the engine without starting a
// turn. It must leave the durable inbox at once: after a restart only the
// message whose turn was cut short is dispatched again, never the answer.
func TestInboxPermissionAnswerNotReplayed(t *testing.T) {
	hs := newFakeHS(t)
	accRooms(hs)
	dataDir := t.TempDir()

	pl, err := New(map[string]any{
		"homeserver": hs.srv.URL, "access_token": "test-token", "user_id": string(accSelf),
		"require_member": string(accOperator), "cc_data_dir": dataDir, "auto_verify": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	session := &answeringSession{heldSession: newHeldSession(), answered: make(chan core.PermissionResult, 1)}
	engine := core.NewEngine("permission-test", &answeringAgent{session: session}, []core.Platform{pl}, "", core.LangEnglish)
	if err := engine.Start(); err != nil {
		t.Fatalf("engine start: %v", err)
	}
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			_ = engine.Stop()
		}
	})

	taskID := pushMessage(hs, roomDM, accOperator, "write the file")
	select {
	case <-session.sent:
	case <-time.After(5 * time.Second):
		t.Fatal("the message never reached the agent")
	}
	session.events <- core.Event{Type: core.EventPermissionRequest, RequestID: "req-1", ToolName: "Write",
		ToolInput: "notes.txt", ToolInputRaw: map[string]any{"file_path": "notes.txt"}}

	allowID := pushMessage(hs, roomDM, accOperator, "allow")
	select {
	case r := <-session.answered:
		if r.Behavior != "allow" {
			t.Fatalf("want the permission allowed, got %q", r.Behavior)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the permission answer never reached the agent")
	}
	journal := func() []id.EventID {
		in, _ := loadInbox(inboxPath(dataDir, accSelf))
		var ids []id.EventID
		for _, e := range in.entries {
			ids = append(ids, e.Event)
		}
		return ids
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(journal()) != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := journal(); len(got) != 1 || got[0] != taskID {
		t.Fatalf("want only the in-flight task journalled (not the answer %s), got %v", allowID, got)
	}

	if err := engine.Stop(); err != nil {
		t.Fatalf("engine stop: %v", err)
	}
	stopped = true
	time.Sleep(300 * time.Millisecond) // let the interrupted turn run its deferred stop

	_, rec := startWith(t, hs, dataDir)
	waitFor(rec, 1, 3*time.Second)
	time.Sleep(300 * time.Millisecond)
	again := rec.all()
	if len(again) != 1 || again[0].MessageID != string(taskID) {
		t.Errorf("want only the interrupted task dispatched after restart, got %v", contents(again))
	}
}
