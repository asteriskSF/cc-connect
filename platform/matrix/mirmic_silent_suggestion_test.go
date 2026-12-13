package matrix

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// replyingAgent answers every prompt with reply, then offers a prompt
// suggestion, as Claude Code does after a turn's result.
type replyingAgent struct{ session *replyingSession }

func (a *replyingAgent) Name() string { return "replying" }
func (a *replyingAgent) StartSession(_ context.Context, _ string) (core.AgentSession, error) {
	return a.session, nil
}
func (a *replyingAgent) ListSessions(_ context.Context) ([]core.AgentSessionInfo, error) {
	return nil, nil
}
func (a *replyingAgent) Stop() error { return nil }

type replyingSession struct {
	reply  string
	events chan core.Event
	queued chan struct{} // closed once the turn's events are all queued
}

func (s *replyingSession) Send(_ string, _ string, _ []core.ImageAttachment, _ []core.FileAttachment) error {
	go func() {
		s.events <- core.Event{Type: core.EventText, Content: s.reply}
		s.events <- core.Event{Type: core.EventResult, Content: s.reply, Done: true}
		s.events <- core.Event{Type: core.EventPromptSuggestion, Content: "check the logs"}
		close(s.queued)
	}()
	return nil
}
func (s *replyingSession) RespondPermission(_ string, _ core.PermissionResult) error { return nil }
func (s *replyingSession) Events() <-chan core.Event                                 { return s.events }
func (s *replyingSession) CurrentSessionID() string                                  { return "replying" }
func (s *replyingSession) Alive() bool                                               { return true }
func (s *replyingSession) Close() error                                              { return nil }

// An agent that stays quiet sends nothing to the room: when its turn resolves
// to NO_REPLY, the prompt suggestion that follows is not posted either. A
// turn that answers still gets its suggestion, so the check can see one.
func TestAccC4NoReplyTurnPostsNoSuggestion(t *testing.T) {
	for _, tc := range []struct {
		name, reply   string
		wantSuggested bool
	}{
		{"silent turn", "NO_REPLY", false},
		{"answered turn", "the build is green", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hs := newFakeHS(t)
			accRooms(hs)
			pl, err := New(map[string]any{
				"homeserver": hs.srv.URL, "access_token": "test-token", "user_id": string(accSelf),
				"require_member": string(accOperator), "listen_all": true, "prompt_suggestions": true,
				"auto_verify": false,
			})
			if err != nil {
				t.Fatal(err)
			}
			session := &replyingSession{reply: tc.reply, events: make(chan core.Event, 4), queued: make(chan struct{})}
			engine := core.NewEngine("silent-test", &replyingAgent{session: session}, []core.Platform{pl}, "", core.LangEnglish)
			if err := engine.Start(); err != nil {
				t.Fatalf("engine start: %v", err)
			}
			t.Cleanup(func() { _ = engine.Stop() })

			// In the meeting, the operator addresses another agent only.
			pushMessage(hs, roomMeet, accOperator, "@other please file the issue")

			suggested := func() bool {
				for _, b := range sentBodies(hs, roomMeet) {
					if strings.Contains(b, "check the logs") {
						return true
					}
				}
				return false
			}
			deadline := time.Now().Add(3 * time.Second)
			for !suggested() && time.Now().Before(deadline) {
				time.Sleep(20 * time.Millisecond)
			}
			if tc.wantSuggested {
				if !suggested() {
					t.Fatalf("an answered turn keeps its suggestion, sent %v", sentBodies(hs, roomMeet))
				}
				return
			}
			// The silent turn really ran: the agent got the message and the
			// engine read all of its events, the suggestion included.
			select {
			case <-session.queued:
			default:
				t.Fatal("the message never reached the agent")
			}
			if n := len(session.events); n != 0 {
				t.Fatalf("the engine left %d of the turn's events unread", n)
			}
			if got := sentBodies(hs, roomMeet); len(got) != 0 {
				t.Errorf("a NO_REPLY turn must send nothing to the room, sent %v", got)
			}
		})
	}
}
