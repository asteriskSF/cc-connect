//go:build !windows

package core

// Tests for the agent socket (mirmic_agentsocket.go): only meet, relay and
// send; send as the named session's bot; relays carry no key from the agent
// and are signed by the platform; mode 0660 with the configured group; the
// admin socket stays 0600.

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
)

// messengerPlatform is a platform with bots that can meet and relay. Its
// relay signs what it passes on with its own key, as a real platform does.
type messengerPlatform struct {
	stubPlatformEngine
	key ed25519.PrivateKey

	mu     sync.Mutex
	meets  []string // "rctx|target|text"
	relays []signedRelay
}

type signedRelay struct {
	ReplyCtx any
	Target   string
	Event    string
	Note     string
	Signed   []byte
	Sig      []byte
}

func (p *messengerPlatform) AgentMeet(_ context.Context, rctx any, target, text string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.meets = append(p.meets, fmt.Sprintf("%v|%s|%s", rctx, target, text))
	return "posted", nil
}

func (p *messengerPlatform) AgentRelay(_ context.Context, rctx any, target, eventID, note string) (string, error) {
	signed, _ := json.Marshal(map[string]any{"event": eventID, "to": target, "relayer": rctx})
	p.mu.Lock()
	defer p.mu.Unlock()
	p.relays = append(p.relays, signedRelay{ReplyCtx: rctx, Target: target, Event: eventID, Note: note,
		Signed: signed, Sig: ed25519.Sign(p.key, signed)})
	return "relayed", nil
}

func (p *messengerPlatform) relayed() []signedRelay {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]signedRelay(nil), p.relays...)
}

func newMessengerPlatform(t *testing.T, name string) (*messengerPlatform, ed25519.PublicKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &messengerPlatform{stubPlatformEngine: stubPlatformEngine{n: name}, key: priv}, pub
}

// shortTempDir is a temporary folder with a path short enough for a Unix socket.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ccas")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// startAgentSocket serves an agent socket with one engine per project, each
// with one session "<project>-session" on its platform.
func startAgentSocket(t *testing.T, group string, projects map[string]Platform) *AgentSocket {
	t.Helper()
	s, err := NewAgentSocket(filepath.Join(shortTempDir(t), "agent.sock"), group)
	if err != nil {
		t.Fatalf("NewAgentSocket: %v", err)
	}
	for name, p := range projects {
		e := NewEngine(name, &stubAgent{}, []Platform{p}, "", LangEnglish)
		e.interactiveStates[name+"-session"] = &interactiveState{platform: p, replyCtx: name + "-room"}
		s.RegisterEngine(name, e)
	}
	s.Start()
	t.Cleanup(s.Stop)
	return s
}

func socketClient(path string) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", path)
		},
	}}
}

func agentPost(t *testing.T, c *http.Client, path string, body any) (int, string) {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Post("http://agent"+path, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

func TestAccDeployAgentSocketOnlyThreeCalls(t *testing.T) {
	p, _ := newMessengerPlatform(t, "chat")
	s := startAgentSocket(t, "", map[string]Platform{"alpha": p})
	c := socketClient(s.SocketPath())

	if code, out := agentPost(t, c, "/meet", map[string]any{"project": "alpha", "session_key": "alpha-session", "target": "beta", "text": "hello"}); code != http.StatusOK {
		t.Errorf("/meet: %d %s", code, out)
	}
	if code, out := agentPost(t, c, "/relay", map[string]any{"project": "alpha", "session_key": "alpha-session", "target": "beta", "event": "$e1"}); code != http.StatusOK {
		t.Errorf("/relay: %d %s", code, out)
	}
	if code, out := agentPost(t, c, "/send", map[string]any{"project": "alpha", "session_key": "alpha-session", "message": "done"}); code != http.StatusOK {
		t.Errorf("/send: %d %s", code, out)
	}
	// Every admin call, and anything else, is refused.
	for _, path := range []string{"/sessions", "/cron/add", "/cron/exec", "/cron/run", "/timer/add",
		"/relay/send", "/relay/bind", "/relay/binding", "/send/", "/", "/admin"} {
		if code, _ := agentPost(t, c, path, map[string]any{"project": "alpha", "session_key": "alpha-session"}); code != http.StatusNotFound {
			t.Errorf("%s: want 404, got %d", path, code)
		}
	}
	resp, err := c.Get("http://agent/send")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET /send: want 405, got %d", resp.StatusCode)
	}
	// A call must name the session it acts for.
	if code, _ := agentPost(t, c, "/send", map[string]any{"project": "alpha", "message": "x"}); code != http.StatusBadRequest {
		t.Errorf("/send without session_key: want 400, got %d", code)
	}
	if got := len(p.getSent()); got != 1 {
		t.Errorf("want exactly the one accepted send posted, got %d", got)
	}
}

func TestAccDeployAgentSocketSendAsSessionBot(t *testing.T) {
	alpha, _ := newMessengerPlatform(t, "chat")
	beta, _ := newMessengerPlatform(t, "chat")
	s := startAgentSocket(t, "", map[string]Platform{"alpha": alpha, "beta": beta})
	c := socketClient(s.SocketPath())

	if code, out := agentPost(t, c, "/send", map[string]any{"project": "beta", "session_key": "beta-session", "message": "from beta"}); code != http.StatusOK {
		t.Fatalf("/send: %d %s", code, out)
	}
	if got := beta.getSent(); len(got) != 1 || got[0] != "from beta" {
		t.Errorf("want the message posted by beta's bot, got %v", got)
	}
	if got := alpha.getSent(); len(got) != 0 {
		t.Errorf("alpha's bot must post nothing, got %v", got)
	}
	// A session of another project is not reachable through this project.
	if code, _ := agentPost(t, c, "/send", map[string]any{"project": "alpha", "session_key": "beta-session", "message": "x"}); code == http.StatusOK {
		t.Errorf("a session key from another project must not resolve")
	}
	if code, _ := agentPost(t, c, "/send", map[string]any{"project": "gamma", "session_key": "beta-session", "message": "x"}); code != http.StatusNotFound {
		t.Errorf("unknown project: want 404, got %d", code)
	}
}

func TestAccDeployRelaySignedByBridge(t *testing.T) {
	p, pub := newMessengerPlatform(t, "chat")
	s := startAgentSocket(t, "", map[string]Platform{"alpha": p})
	c := socketClient(s.SocketPath())

	// The agent names the target, the operator's event and a note; no key.
	code, out := agentPost(t, c, "/relay", map[string]any{"project": "alpha", "session_key": "alpha-session",
		"target": "beta", "event": "$op1", "note": "please review"})
	if code != http.StatusOK {
		t.Fatalf("/relay: %d %s", code, out)
	}
	got := p.relayed()
	if len(got) != 1 {
		t.Fatalf("want one relay handed to the session's platform, got %d", len(got))
	}
	r := got[0]
	if r.ReplyCtx != "alpha-room" || r.Target != "beta" || r.Event != "$op1" || r.Note != "please review" {
		t.Errorf("relay = %+v", r)
	}
	if !ed25519.Verify(pub, r.Signed, r.Sig) {
		t.Errorf("want the relay signed with the bridge's key")
	}

	// An agent cannot pass a key, a signature or a signed payload of its own.
	for _, field := range []string{"key", "sig", "signed", "private_key"} {
		code, _ := agentPost(t, c, "/relay", map[string]any{"project": "alpha", "session_key": "alpha-session",
			"target": "beta", "event": "$op2", field: base64.StdEncoding.EncodeToString([]byte("x"))})
		if code != http.StatusBadRequest {
			t.Errorf("relay with %q: want 400, got %d", field, code)
		}
	}
	if n := len(p.relayed()); n != 1 {
		t.Errorf("refused relays must not reach the platform, got %d relays", n)
	}

	// A platform without agent messaging refuses.
	plain := &stubPlatformEngine{n: "plain"}
	s2 := startAgentSocket(t, "", map[string]Platform{"solo": plain})
	if code, _ := agentPost(t, socketClient(s2.SocketPath()), "/relay", map[string]any{"session_key": "solo-session", "target": "beta", "event": "$op3"}); code != http.StatusNotImplemented {
		t.Errorf("relay on a platform without agent messaging: want 501, got %d", code)
	}
}

// otherGroup is a group of this process other than its primary one, if any,
// so the test sees the socket's group change.
func otherGroup() int {
	gids, _ := os.Getgroups()
	for _, g := range gids {
		if g != os.Getgid() {
			return g
		}
	}
	return os.Getgid()
}

// groupName is the name of group gid, or "" when it has none.
func groupName(t *testing.T, gid int) string {
	t.Helper()
	g, err := user.LookupGroupId(strconv.Itoa(gid))
	if err != nil {
		return ""
	}
	return g.Name
}

func TestAccDeployAgentSocketMode(t *testing.T) {
	gid := otherGroup()
	for _, group := range []string{strconv.Itoa(gid), groupName(t, gid)} {
		if group == "" {
			continue
		}
		s := startAgentSocket(t, group, map[string]Platform{"alpha": &stubPlatformEngine{n: "chat"}})
		fi, err := os.Stat(s.SocketPath())
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode()&os.ModeSocket == 0 || fi.Mode().Perm() != 0o660 {
			t.Errorf("group %q: want a socket with mode 0660, got %v", group, fi.Mode())
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatalf("no stat_t")
		}
		if int(st.Gid) != gid {
			t.Errorf("group %q: want the socket's group %d, got %d", group, gid, st.Gid)
		}
	}
	// A non-socket file at the path is never replaced.
	path := filepath.Join(shortTempDir(t), "agent.sock")
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewAgentSocket(path, ""); err == nil {
		t.Errorf("want an error for a regular file at the socket path")
	}
	if b, _ := os.ReadFile(path); string(b) != "keep" {
		t.Errorf("the file at the socket path was changed")
	}
	if _, err := NewAgentSocket(filepath.Join(shortTempDir(t), "agent.sock"), "no-such-group-xyz"); err == nil {
		t.Errorf("want an error for an unknown group")
	}
}

func TestAccDeployAdminSocketStays0600(t *testing.T) {
	dataDir := shortTempDir(t)
	admin, err := NewAPIServer(dataDir)
	if err != nil {
		t.Fatalf("NewAPIServer: %v", err)
	}
	t.Cleanup(admin.Stop)
	agent, err := NewAgentSocket(filepath.Join(dataDir, "run", "agent.sock"), strconv.Itoa(otherGroup()))
	if err != nil {
		t.Fatalf("NewAgentSocket: %v", err)
	}
	t.Cleanup(agent.Stop)
	fi, err := os.Stat(admin.SocketPath())
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("admin socket mode = %v, want 0600", fi.Mode().Perm())
	}
	if admin.SocketPath() == agent.SocketPath() {
		t.Errorf("the agent socket must be a separate socket")
	}
}

// Regression: a body with data after its JSON object is refused, and a
// socket another process is listening on is never replaced.
func TestAgentSocketRefusesTrailingDataAndLiveSocket(t *testing.T) {
	p, _ := newMessengerPlatform(t, "chat")
	s := startAgentSocket(t, "", map[string]Platform{"alpha": p})
	c := socketClient(s.SocketPath())
	body := `{"project":"alpha","session_key":"alpha-session","message":"one"} {"message":"two"}`
	resp, err := c.Post("http://agent/send", "application/json", bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("trailing data: want 400, got %d", resp.StatusCode)
	}
	if n := len(p.getSent()); n != 0 {
		t.Errorf("a refused request must post nothing, got %d", n)
	}
	if _, err := NewAgentSocket(s.SocketPath(), ""); err == nil {
		t.Errorf("want an error for a socket that is in use")
	}
	if code, out := agentPost(t, c, "/send", map[string]any{"project": "alpha", "session_key": "alpha-session", "message": "still here"}); code != http.StatusOK {
		t.Errorf("the running socket must keep serving: %d %s", code, out)
	}
}
