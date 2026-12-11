package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// TestRelayCommandHelperProcess runs `cc-connect relay` in a child process,
// so the exit status can be checked. It does nothing in a normal test run.
func TestRelayCommandHelperProcess(t *testing.T) {
	if os.Getenv("CC_CONNECT_RELAY_SWITCH_TEST") != "1" {
		return
	}
	args := os.Args
	for i, a := range args {
		if a == "--" {
			args = args[i+1:]
			break
		}
	}
	runRelay(args)
	os.Exit(0)
}

func runRelayChild(t *testing.T, env []string, args ...string) (string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestRelayCommandHelperProcess$", "--"}, args...)...)
	cmd.Env = core.MergeEnv(os.Environ(), append([]string{"CC_CONNECT_RELAY_SWITCH_TEST=1", "GORACE=atexit_sleep_ms=0"}, env...))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	code := 0
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		code = exitErr.ExitCode()
	} else if err != nil {
		t.Fatalf("running the relay command: %v", err)
	}
	return stderr.String(), code
}

// AC14: in an agent session where the engine switched the built-in relay off,
// `cc-connect relay` exits 2 and points at the deployment's meet and relay.
func TestRelayCommandWhenSwitchedOff(t *testing.T) {
	stderr, code := runRelayChild(t, []string{core.RelayDisabledEnv + "=1"}, "send", "--to", "other", "hello")
	if code != 2 {
		t.Fatalf("exit status = %d, want 2 (stderr %q)", code, stderr)
	}
	for _, want := range []string{"meet", "relay"} {
		if !strings.Contains(stderr, "`"+want+"`") {
			t.Errorf("message does not name %q: %q", want, stderr)
		}
	}

	// With the relay on, help still works as before.
	stderr, code = runRelayChild(t, []string{core.RelayDisabledEnv + "="}, "--help")
	if code != 0 {
		t.Errorf("relay --help with the relay on exited %d (stderr %q)", code, stderr)
	}
}
