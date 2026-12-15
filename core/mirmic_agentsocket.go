package core

// The agent socket: a second local socket, beside the admin API socket, for
// the agents a bridge runs. It offers three calls and nothing else:
//
//	POST /meet   {project, session_key, target, text}   open or reuse a meeting with another agent and post there
//	POST /relay  {project, session_key, target, event, note}   pass one of the operator's messages on, signed by the platform
//	POST /send   {project, session_key, message, images, files}   post in the session's room as the session's bot
//
// It is mode 0660 and owned by a configured group, so agents running as
// another Unix user in that group can reach it while the admin socket (0600)
// stays the bridge's own. Agents supply no key: a relay is signed by the
// platform. The socket cannot verify which agent calls; session_key names the
// session to act for, and must be given.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// AgentMessenger is implemented by a platform whose bots can talk to each
// other on an agent's behalf. replyCtx is the session's reply context; the
// result is a short description of what was done, for the agent.
type AgentMessenger interface {
	// AgentMeet opens or reuses a meeting room with target (with the operator
	// invited) and posts text there, addressed to target.
	AgentMeet(ctx context.Context, replyCtx any, target, text string) (string, error)
	// AgentRelay passes the operator's message eventID on to target, signed by
	// the platform with its own key, with the agent's note.
	AgentRelay(ctx context.Context, replyCtx any, target, eventID, note string) (string, error)
}

// agentSocketSmallBody bounds a /meet or /relay request.
const agentSocketSmallBody int64 = 64 << 10

// AgentMeetRequest is the JSON body for POST /meet on the agent socket.
type AgentMeetRequest struct {
	Project    string `json:"project"`
	SessionKey string `json:"session_key"`
	Target     string `json:"target"`
	Text       string `json:"text"`
}

// AgentRelayRequest is the JSON body for POST /relay on the agent socket.
type AgentRelayRequest struct {
	Project    string `json:"project"`
	SessionKey string `json:"session_key"`
	Target     string `json:"target"`
	Event      string `json:"event"`
	Note       string `json:"note,omitempty"`
}

// AgentSendRequest is the JSON body for POST /send on the agent socket.
type AgentSendRequest struct {
	Project    string            `json:"project"`
	SessionKey string            `json:"session_key"`
	Message    string            `json:"message,omitempty"`
	Images     []ImageAttachment `json:"images,omitempty"`
	Files      []FileAttachment  `json:"files,omitempty"`
}

// AgentSocket serves the agent socket.
type AgentSocket struct {
	socketPath string
	listener   net.Listener
	server     *http.Server
	mu         sync.RWMutex
	engines    map[string]*Engine
	maxBody    int64
}

// NewAgentSocket listens on path, mode 0660, owned by group (a name or a
// numeric ID; empty keeps the process's group). A stale socket at path is
// replaced; any other file there is an error.
func NewAgentSocket(path, group string) (*AgentSocket, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, fmt.Errorf("agent socket: path is required")
	}
	gid := -1
	if g := strings.TrimSpace(group); g != "" {
		id, err := lookupGroupID(g)
		if err != nil {
			return nil, fmt.Errorf("agent socket: group %q: %w", g, err)
		}
		gid = id
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("agent socket: create folder: %w", err)
	}
	if fi, err := os.Lstat(path); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("agent socket: %s exists and is not a socket", path)
		}
		// Only a socket nobody listens on (connection refused) is stale; one
		// that answers, or that this process may not even reach, is left alone.
		c, err := net.DialTimeout("unix", path, time.Second)
		if err == nil {
			_ = c.Close()
			return nil, fmt.Errorf("agent socket: %s is in use by another process", path)
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			return nil, fmt.Errorf("agent socket: %s exists and cannot be checked: %w", path, err)
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("agent socket: remove stale socket: %w", err)
		}
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("agent socket: listen: %w", err)
	}
	fail := func(err error) (*AgentSocket, error) {
		_ = listener.Close()
		_ = os.Remove(path)
		return nil, err
	}
	if gid >= 0 {
		if err := os.Chown(path, -1, gid); err != nil {
			return fail(fmt.Errorf("agent socket: set group: %w", err))
		}
	}
	if err := os.Chmod(path, 0o660); err != nil {
		return fail(fmt.Errorf("agent socket: chmod: %w", err))
	}
	s := &AgentSocket{
		socketPath: path,
		listener:   listener,
		engines:    map[string]*Engine{},
		maxBody:    DefaultMaxAttachmentSize*4/3 + sendBodyEnvelope,
	}
	return s, nil
}

// lookupGroupID resolves a group name or numeric ID.
func lookupGroupID(group string) (int, error) {
	if runtime.GOOS == "windows" {
		return 0, errors.New("socket groups are not supported on Windows")
	}
	if n, err := strconv.Atoi(group); err == nil && n >= 0 {
		return n, nil
	}
	g, err := user.LookupGroup(group)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(g.Gid)
}

// SocketPath is the socket's path.
func (s *AgentSocket) SocketPath() string { return s.socketPath }

// RegisterEngine makes project name reachable through the socket.
func (s *AgentSocket) RegisterEngine(name string, e *Engine) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.engines[name] = e
}

// SetMaxAttachmentSize sizes the /send body limit to an attachment limit in
// bytes, as the admin socket does. Non-positive values are ignored.
func (s *AgentSocket) SetMaxAttachmentSize(bytes int64) {
	if bytes <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxBody = bytes*4/3 + sendBodyEnvelope
}

// Handler is the socket's HTTP handler: only /meet, /relay and /send.
func (s *AgentSocket) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/meet", s.handleMeet)
	mux.HandleFunc("/relay", s.handleRelay)
	mux.HandleFunc("/send", s.handleSend)
	return mux
}

// Start serves the socket in the background.
func (s *AgentSocket) Start() {
	s.server = &http.Server{Handler: s.Handler()}
	go func() {
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("agent socket error", "error", err)
		}
	}()
	slog.Info("agent socket started", "socket", s.socketPath)
}

// Stop closes the socket and removes it.
func (s *AgentSocket) Stop() {
	if s.server != nil {
		if err := s.server.Close(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Debug("agent socket close failed", "error", err)
		}
	} else if s.listener != nil {
		_ = s.listener.Close()
	}
	if err := os.Remove(s.socketPath); err != nil && !os.IsNotExist(err) {
		slog.Debug("agent socket remove failed", "error", err)
	}
}

// decodeAgentRequest reads a POST body into v, refusing unknown fields: an
// agent passes no key, signature or other option the socket does not offer.
func decodeAgentRequest(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return false
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, limit))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		http.Error(w, "invalid request: "+err.Error(), http.StatusBadRequest)
		return false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		http.Error(w, "invalid request: data after the JSON object", http.StatusBadRequest)
		return false
	}
	return true
}

// engineFor resolves the project (the only one when empty) and requires a
// session key.
func (s *AgentSocket) engineFor(w http.ResponseWriter, project, sessionKey string) (*Engine, bool) {
	if strings.TrimSpace(sessionKey) == "" {
		http.Error(w, "session_key is required", http.StatusBadRequest)
		return nil, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if project != "" {
		if e, ok := s.engines[project]; ok {
			return e, true
		}
		http.Error(w, fmt.Sprintf("project %q not found", project), http.StatusNotFound)
		return nil, false
	}
	if len(s.engines) == 1 {
		for _, e := range s.engines {
			return e, true
		}
	}
	http.Error(w, "project is required", http.StatusBadRequest)
	return nil, false
}

// messengerFor finds the platform and reply context of sessionKey, and
// requires the platform to offer agent messaging.
func (s *AgentSocket) messengerFor(w http.ResponseWriter, e *Engine, sessionKey string) (AgentMessenger, any, bool) {
	target, err := e.resolveSendTarget(sessionKey, false)
	if err != nil || target.platform == nil {
		msg := fmt.Sprintf("no session %q", sessionKey)
		if err != nil {
			msg += ": " + err.Error()
		}
		http.Error(w, msg, http.StatusNotFound)
		return nil, nil, false
	}
	m, ok := target.platform.(AgentMessenger)
	if !ok {
		http.Error(w, fmt.Sprintf("platform %s: %v", target.platform.Name(), ErrNotSupported), http.StatusNotImplemented)
		return nil, nil, false
	}
	return m, target.replyCtx, true
}

func agentResult(w http.ResponseWriter, result string, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	apiJSON(w, http.StatusOK, map[string]string{"status": "ok", "result": result})
}

func (s *AgentSocket) handleMeet(w http.ResponseWriter, r *http.Request) {
	var req AgentMeetRequest
	if !decodeAgentRequest(w, r, agentSocketSmallBody, &req) {
		return
	}
	if strings.TrimSpace(req.Target) == "" || strings.TrimSpace(req.Text) == "" {
		http.Error(w, "target and text are required", http.StatusBadRequest)
		return
	}
	e, ok := s.engineFor(w, req.Project, req.SessionKey)
	if !ok {
		return
	}
	m, rctx, ok := s.messengerFor(w, e, req.SessionKey)
	if !ok {
		return
	}
	slog.Info("agent socket: meet", "project", req.Project, "session", req.SessionKey, "target", req.Target)
	result, err := m.AgentMeet(r.Context(), rctx, req.Target, req.Text)
	agentResult(w, result, err)
}

func (s *AgentSocket) handleRelay(w http.ResponseWriter, r *http.Request) {
	var req AgentRelayRequest
	if !decodeAgentRequest(w, r, agentSocketSmallBody, &req) {
		return
	}
	if strings.TrimSpace(req.Target) == "" || strings.TrimSpace(req.Event) == "" {
		http.Error(w, "target and event are required", http.StatusBadRequest)
		return
	}
	e, ok := s.engineFor(w, req.Project, req.SessionKey)
	if !ok {
		return
	}
	m, rctx, ok := s.messengerFor(w, e, req.SessionKey)
	if !ok {
		return
	}
	slog.Info("agent socket: relay", "project", req.Project, "session", req.SessionKey, "target", req.Target, "event", req.Event)
	result, err := m.AgentRelay(r.Context(), rctx, req.Target, strings.TrimSpace(req.Event), req.Note)
	agentResult(w, result, err)
}

func (s *AgentSocket) handleSend(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	limit := s.maxBody
	s.mu.RUnlock()
	var req AgentSendRequest
	if !decodeAgentRequest(w, r, limit, &req) {
		return
	}
	if req.Message == "" && len(req.Images) == 0 && len(req.Files) == 0 {
		http.Error(w, "message or attachment is required", http.StatusBadRequest)
		return
	}
	e, ok := s.engineFor(w, req.Project, req.SessionKey)
	if !ok {
		return
	}
	if err := e.SendToSessionWithOptions(req.SessionKey, req.Message, req.Images, req.Files, SendOptions{}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	apiJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
