package matrix

import (
	"context"
	"strings"
	"testing"
)

// With none of the operator options, the connector keeps upstream behaviour:
// edits arrive as before, NO_REPLY and status lines are posted as m.text.
func TestOperatorOptionsOffKeepUpstreamBehaviour(t *testing.T) {
	hs, p, rec := setup(t, nil)
	deliver(p, editEvent(roomDM, accOther, "$orig", "corrected"))
	if n := len(rec.all()); n != 1 {
		t.Errorf("without require_member an edit is dispatched as before, got %d", n)
	}
	rctx := replyContext{roomID: roomMeet, messageID: "$q"}
	_ = p.Send(context.Background(), rctx, "NO_REPLY")
	_ = p.Send(context.Background(), rctx, "📬 queued")
	got := sentBodies(hs, roomMeet)
	if len(got) != 2 || got[0] != "m.text: NO_REPLY" || got[1] != "m.text: 📬 queued" {
		t.Errorf("want both sent as m.text without the options, got %v", got)
	}
}

func TestHasAtName(t *testing.T) {
	for _, tc := range []struct {
		body string
		want bool
	}{
		{"@alpha hi", true},
		{"hi @Alpha", true},
		{"@alpha:example.org hi", true},
		{"(@alpha)", true},
		{"@alpha-2 hi", false},
		{"@alphabet hi", false},
		{"mail@alpha", false},
		{"alpha", false},
	} {
		if got := hasAtName(tc.body, "alpha"); got != tc.want {
			t.Errorf("hasAtName(%q) = %v, want %v", tc.body, got, tc.want)
		}
	}
}

// With single_session, the operator's commands stay unlabelled so the engine
// still runs them; another agent's "/" text is labelled, so it cannot.
func TestSingleSessionLabelsOnlyNonOperatorCommands(t *testing.T) {
	_, p, rec := setup(t, map[string]any{"single_session": true, "require_member": string(accOperator)})
	deliver(p, textEvent(roomDM, accOperator, "/status"))
	deliver(p, textEvent(roomMeet, accOther, addressed("/new")))
	got := rec.all()
	if len(got) != 2 {
		t.Fatalf("want both dispatched, got %d", len(got))
	}
	if got[0].Content != "/status" {
		t.Errorf("operator command must stay a command, got %q", got[0].Content)
	}
	if !strings.HasPrefix(got[1].Content, "[meeting | pm] ") {
		t.Errorf("another agent's command must be labelled, got %q", got[1].Content)
	}
}
