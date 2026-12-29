//go:build !windows

package claudecode

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// withUmask sets the process umask for the test and restores it after.
// The umask is process-wide, so tests using it must not run in parallel.
func withUmask(t *testing.T, mask int) {
	t.Helper()
	old := syscall.Umask(mask)
	t.Cleanup(func() { syscall.Umask(old) })
}

// promptFileFromSession starts a session on the fake claude CLI, waits for
// one turn, and returns the --append-system-prompt-file path claude got.
// The session stays open until the test ends, so a per-spawn file still exists.
func promptFileFromSession(t *testing.T, opts map[string]any) string {
	t.Helper()
	script, argsFile := fakeClaudeScript(t)
	opts["cmd"] = script
	opts["work_dir"] = t.TempDir()
	ag, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	sess, err := ag.StartSession(ctx, "")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	if err := sess.Send("hello", "m1", nil, nil); err != nil {
		t.Fatalf("Send: %v", err)
	}
	for done := false; !done; {
		select {
		case evt := <-sess.Events():
			done = evt.Type == core.EventResult
		case <-ctx.Done():
			t.Fatal("timed out waiting for the turn's result")
		}
	}
	raw, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("read fake claude args: %v", err)
	}
	args := strings.Split(strings.TrimSpace(string(raw)), "\n")
	for i, a := range args {
		if a == "--append-system-prompt-file" && i+1 < len(args) {
			return args[i+1]
		}
	}
	t.Fatalf("claude was not given --append-system-prompt-file; args: %q", args)
	return ""
}

func assertPerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("%s mode = %o, want %o", path, got, want)
	}
}

// With prompt_dir set and umask 077, the shared prompt file and a per-spawn
// temp file land in prompt_dir; the folder is 0755 even though it already
// existed at 0700, and the files are 0644, so a run_as_user agent can read
// them while data_dir stays private.
func TestPromptDir_SetUnderUmask077(t *testing.T) {
	withUmask(t, 0o077)
	dataDir := t.TempDir()
	if err := os.Chmod(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	promptDir := filepath.Join(t.TempDir(), "agent-prompts")
	if err := os.Mkdir(promptDir, 0o700); err != nil {
		t.Fatal(err)
	}

	shared := promptFileFromSession(t, map[string]any{
		"cc_data_dir": dataDir, "prompt_dir": promptDir,
	})
	if want := filepath.Join(promptDir, "cc-connect-system.md"); shared != want {
		t.Errorf("shared prompt file = %q, want %q", shared, want)
	}
	assertPerm(t, shared, 0o644)

	perSpawn := promptFileFromSession(t, map[string]any{
		"cc_data_dir": dataDir, "prompt_dir": promptDir,
		"append_system_prompt": "Prefer concise answers.",
	})
	if filepath.Dir(perSpawn) != promptDir || perSpawn == shared {
		t.Errorf("per-spawn prompt file = %q, want a temp file in %q", perSpawn, promptDir)
	}
	assertPerm(t, perSpawn, 0o644)
	assertPerm(t, promptDir, 0o755)

	if _, err := os.Stat(filepath.Join(dataDir, "agent-prompts")); !os.IsNotExist(err) {
		t.Errorf("data_dir/agent-prompts exists with prompt_dir set (stat err: %v)", err)
	}
}

// With prompt_dir unset, both files are written to <cc_data_dir>/agent-prompts/,
// as before the option existed.
func TestPromptDir_UnsetUsesDataDir(t *testing.T) {
	dataDir := t.TempDir()
	want := filepath.Join(dataDir, "agent-prompts")

	shared := promptFileFromSession(t, map[string]any{"cc_data_dir": dataDir})
	if shared != filepath.Join(want, "cc-connect-system.md") {
		t.Errorf("shared prompt file = %q, want it in %q", shared, want)
	}
	perSpawn := promptFileFromSession(t, map[string]any{
		"cc_data_dir": dataDir, "append_system_prompt": "Prefer concise answers.",
	})
	if filepath.Dir(perSpawn) != want || perSpawn == shared {
		t.Errorf("per-spawn prompt file = %q, want a temp file in %q", perSpawn, want)
	}
}

// When prompt_dir doesn't exist yet, it is created at 0755, umask or not.
func TestPromptDir_CreatedWhenMissing(t *testing.T) {
	withUmask(t, 0o077)
	promptDir := filepath.Join(t.TempDir(), "missing", "agent-prompts")

	if _, err := New(map[string]any{
		"work_dir": t.TempDir(), "cmd": "/bin/true",
		"cc_data_dir": t.TempDir(), "prompt_dir": promptDir,
	}); err != nil {
		t.Fatalf("New: %v", err)
	}
	assertPerm(t, promptDir, 0o755)
	assertPerm(t, filepath.Join(promptDir, "cc-connect-system.md"), 0o644)
}
