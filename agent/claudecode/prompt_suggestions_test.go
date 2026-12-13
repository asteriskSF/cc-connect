package claudecode

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// fakeClaudeScript writes a stand-in for the claude CLI: it records its
// arguments, one per line, and answers every user message on stdin with a
// stream-json result followed by a prompt_suggestion line.
func fakeClaudeScript(t *testing.T) (script, argsFile string) {
	t.Helper()
	dir := t.TempDir()
	argsFile = filepath.Join(dir, "args")
	script = filepath.Join(dir, "claude")
	body := "#!/bin/sh\n" +
		"printf '%s\\n' \"$@\" > '" + argsFile + "'\n" +
		"while IFS= read -r line; do\n" +
		"  case \"$line\" in\n" +
		"    *'\"type\":\"user\"'*)\n" +
		"      echo '{\"type\":\"result\",\"subtype\":\"success\",\"result\":\"done\",\"session_id\":\"fake-session\",\"num_turns\":1}'\n" +
		"      echo '{\"type\":\"prompt_suggestion\",\"suggestion\":\"run the tests\"}'\n" +
		"      ;;\n" +
		"  esac\n" +
		"done\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return script, argsFile
}

// AC9: with prompt_suggestions, claude starts with --prompt-suggestions exactly
// once (also when cmd already carries it), and its prompt_suggestion line
// becomes an EventPromptSuggestion after the turn's result.
func TestPromptSuggestionsFlagAndEvent(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses a POSIX shell script as a fake claude binary")
	}
	for _, tc := range []struct {
		name     string
		cmdExtra string
		enabled  bool
		want     int
	}{
		{"option on", "", true, 1},
		{"option on, cmd already carries the flag", " --prompt-suggestions", true, 1},
		{"option off", "", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script, argsFile := fakeClaudeScript(t)
			ag, err := New(map[string]any{
				"work_dir": t.TempDir(), "cmd": script + tc.cmdExtra,
				"cc_data_dir": t.TempDir(), "prompt_suggestions": tc.enabled,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			sess, err := ag.StartSession(ctx, "")
			if err != nil {
				t.Fatalf("StartSession: %v", err)
			}
			defer func() { _ = sess.Close() }()
			if err := sess.Send("hello", "m1", nil, nil); err != nil {
				t.Fatalf("Send: %v", err)
			}

			var order []core.EventType
			suggestion := ""
		read:
			for {
				select {
				case evt := <-sess.Events():
					switch evt.Type {
					case core.EventResult, core.EventPromptSuggestion:
						order = append(order, evt.Type)
						if evt.Type == core.EventPromptSuggestion {
							suggestion = evt.Content
							break read
						}
					}
				case <-ctx.Done():
					t.Fatalf("no prompt suggestion event; saw %v", order)
				}
			}
			if len(order) != 2 || order[0] != core.EventResult || suggestion != "run the tests" {
				t.Errorf("want the result then the suggestion %q, got %v %q", "run the tests", order, suggestion)
			}

			b, err := os.ReadFile(argsFile)
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			for _, a := range strings.Split(string(b), "\n") {
				if a == "--prompt-suggestions" {
					n++
				}
			}
			if n != tc.want {
				t.Errorf("--prompt-suggestions passed %d times, want %d; args:\n%s", n, tc.want, b)
			}
		})
	}
}

func TestCarriesFlag(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{nil, false},
		{[]string{"--prompt-suggestions"}, true},
		{[]string{"code", "-a", "--verbose --prompt-suggestions"}, true},
		{[]string{"--prompt-suggestions-extra"}, false},
	} {
		if got := carriesFlag(tc.args, "--prompt-suggestions"); got != tc.want {
			t.Errorf("carriesFlag(%q) = %v, want %v", tc.args, got, tc.want)
		}
	}
}
