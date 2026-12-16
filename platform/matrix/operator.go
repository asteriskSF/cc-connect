package matrix

// Operator features for running one agent per bot account with one human
// operator: one conversation across rooms, membership and addressing rules,
// staying quiet, operator edits, prompt suggestions, /fork and /rename,
// signed relays and an agent-to-agent turn limit. Every one is off unless its
// option is set, so a connector without them behaves as before.

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// operatorOptions are the connector options for the operator features.
type operatorOptions struct {
	singleSession     bool   // single_session: one conversation across all rooms
	listenAll         bool   // listen_all: see unaddressed group messages; NO_REPLY posts nothing
	requireMember     string // require_member: the operator; act only in rooms they joined or are invited to
	agentTurnLimit    int    // agent_turn_limit: messages from others per room between operator messages
	relayKeysDir      string // relay_keys_dir: <localpart>.pub ed25519 keys of bridges allowed to relay
	forkCommand       string // fork_command: run for the operator's /fork
	promptSuggestions bool   // prompt_suggestions: post the agent's 💡 suggestions; a reaction sends one
	operatorSignKey   string // operator_sign_key: ed25519 private key (PKCS#8 PEM) signing the operator's words
	deployment        string // deployment: name carried in each signed operator-words envelope
	relaySignKey      string // relay_sign_key: ed25519 private key (PKCS#8 PEM) signing relays sent through the agent socket
}

func parseOperatorOptions(opts map[string]any) operatorOptions {
	o := operatorOptions{}
	o.singleSession, _ = opts["single_session"].(bool)
	o.listenAll, _ = opts["listen_all"].(bool)
	o.promptSuggestions, _ = opts["prompt_suggestions"].(bool)
	requireMember, _ := opts["require_member"].(string)
	o.requireMember = strings.TrimSpace(requireMember)
	relayKeysDir, _ := opts["relay_keys_dir"].(string)
	o.relayKeysDir = strings.TrimSpace(relayKeysDir)
	forkCommand, _ := opts["fork_command"].(string)
	o.forkCommand = strings.TrimSpace(forkCommand)
	signKey, _ := opts["operator_sign_key"].(string)
	o.operatorSignKey = strings.TrimSpace(signKey)
	deployment, _ := opts["deployment"].(string)
	o.deployment = strings.TrimSpace(deployment)
	relaySignKey, _ := opts["relay_sign_key"].(string)
	o.relaySignKey = strings.TrimSpace(relaySignKey)
	switch v := opts["agent_turn_limit"].(type) {
	case int64:
		o.agentTurnLimit = int(v)
	case int:
		o.agentTurnLimit = v
	case float64:
		o.agentTurnLimit = int(v)
	}
	return o
}

// operatorState is the connector's run-time state for the operator features.
type operatorState struct {
	mu         sync.Mutex
	lastDirect id.RoomID // direct room of the operator's last message
	sugEvent   id.EventID
	sugRoom    id.RoomID
	sugText    string
	relaySeen  *relaySeen // opened on the first relay; see relayseen.go
	agentTurns map[id.RoomID]int
	roomNames  sync.Map // id.RoomID -> label
	// abortedTurns holds the event IDs of turns the engine reported aborted
	// whose typing stop has not run yet (durable inbox).
	abortedTurns sync.Map // id.EventID -> struct{}
	// recentOperator maps the operator's recent event IDs to their rooms, so
	// a relay through the agent socket can name an event without its room.
	recentOperator      map[id.EventID]id.RoomID
	recentOperatorOrder []id.EventID
}

// recentOperatorMax bounds operatorState.recentOperator.
const recentOperatorMax = 200

// noteOperatorEvent remembers the room of one of the operator's events.
func (s *operatorState) noteOperatorEvent(evtID id.EventID, room id.RoomID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.recentOperator == nil {
		s.recentOperator = map[id.EventID]id.RoomID{}
	}
	if _, ok := s.recentOperator[evtID]; ok {
		return
	}
	s.recentOperator[evtID] = room
	s.recentOperatorOrder = append(s.recentOperatorOrder, evtID)
	if len(s.recentOperatorOrder) > recentOperatorMax {
		delete(s.recentOperator, s.recentOperatorOrder[0])
		s.recentOperatorOrder = s.recentOperatorOrder[1:]
	}
}

// operatorEventRoom is the room of a recent operator event, or "".
func (s *operatorState) operatorEventRoom(evtID id.EventID) id.RoomID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recentOperator[evtID]
}

func newOperatorState() *operatorState {
	return &operatorState{agentTurns: map[id.RoomID]int{}}
}

func (s *operatorState) setLastDirect(room id.RoomID) {
	s.mu.Lock()
	s.lastDirect = room
	s.mu.Unlock()
}

func (s *operatorState) lastDirectRoom() id.RoomID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastDirect
}

// singleSessionKey is the one session every room maps to with single_session.
const singleSessionKey = "matrix:agent"

// isOperator reports whether sender is the operator named by require_member.
func (p *Platform) isOperator(sender string) bool {
	return p.requireMember != "" && sender == p.requireMember
}

// SetLocalizer implements core.LocalizerAware.
func (p *Platform) SetLocalizer(l core.Localizer) {
	p.localizer.Store(&l)
}

// localize returns key in the engine's language, or fallback when no
// localizer has been set.
func (p *Platform) localize(key core.MsgKey, fallback string) string {
	if l := p.localizer.Load(); l != nil && *l != nil {
		if text := (*l)(key); text != "" && text != string(key) {
			return text
		}
	}
	return fallback
}

// --- labels ---

// messageLabel is the prefix telling the agent where a message came from:
// "[room | sender] " with single_session, marked when it addresses someone
// else (listen_all) or is the operator's edit. The operator's own commands
// stay unlabelled so the engine still sees them as commands.
func (p *Platform) messageLabel(ctx context.Context, roomID id.RoomID, isDM bool, sender, userName, body string, addressed, edited bool) string {
	label := ""
	command := strings.HasPrefix(strings.TrimSpace(body), "/") && (p.requireMember == "" || p.isOperator(sender))
	if (p.singleSession || !addressed) && !command {
		label = sessionLabel(p.roomLabel(ctx, roomID, isDM), userName)
		if !addressed {
			label = unaddressedLabel(label)
		}
	}
	if edited {
		label = editedLabel(label)
	}
	return label
}

func sessionLabel(room, sender string) string {
	return fmt.Sprintf("[%s | %s] ", room, sender)
}

// unaddressedLabel: "[room | sender] " -> "[room | sender | not addressed to you] ".
func unaddressedLabel(label string) string {
	return strings.TrimSuffix(label, "] ") + " | not addressed to you] "
}

// editedLabel marks the operator's edit of a message they sent earlier.
func editedLabel(label string) string {
	if label == "" {
		return "[edited: replaces the sender's earlier message] "
	}
	return strings.TrimSuffix(label, "] ") + " | edited: replaces their earlier message] "
}

// roomLabel is the room's name, "direct" for a direct room without one, else its ID.
func (p *Platform) roomLabel(ctx context.Context, roomID id.RoomID, isDM bool) string {
	if v, ok := p.operatorRun.roomNames.Load(roomID); ok {
		return v.(string)
	}
	label := ""
	if client := p.getClient(); client != nil {
		var nameContent event.RoomNameEventContent
		if err := client.StateEvent(ctx, roomID, event.StateRoomName, "", &nameContent); err == nil {
			label = strings.TrimSpace(nameContent.Name)
		}
	}
	if label == "" {
		if isDM {
			label = "direct"
		} else {
			label = roomID.String()
		}
	}
	p.operatorRun.roomNames.Store(roomID, label)
	return label
}

// --- membership and addressing ---

// roomHasMember reports whether user has joined or is invited to the room;
// an invited operator counts, so a meeting works before they accept.
func (p *Platform) roomHasMember(ctx context.Context, roomID id.RoomID, user string) bool {
	client := p.getClient()
	if client == nil {
		return false
	}
	resp, err := client.Members(ctx, roomID)
	if err != nil {
		slog.Warn("matrix: members lookup failed; ignoring message", "room", roomID, "error", err)
		return false
	}
	for _, e := range resp.Chunk {
		if e.StateKey == nil || *e.StateKey != user {
			continue
		}
		if e.Content.Parsed == nil {
			_ = e.Content.ParseRaw(e.Type)
		}
		m := e.Content.AsMember().Membership
		return m == event.MembershipJoin || m == event.MembershipInvite
	}
	return false
}

// roomWideNames address every agent in the room.
var roomWideNames = []string{"here", "all", "room", "channel", "everyone"}

// hasAtName reports whether body contains "@name" as a whole word, ignoring
// case: "@alpha" matches but "@alpha-2" does not. A ":" after the name (a
// full user ID) also counts.
func hasAtName(body, name string) bool {
	if name == "" {
		return false
	}
	b, n := strings.ToLower(body), "@"+strings.ToLower(name)
	for i := 0; ; {
		j := strings.Index(b[i:], n)
		if j < 0 {
			return false
		}
		start, end := i+j, i+j+len(n)
		if (start == 0 || !isNameChar(b[start-1])) && (end == len(b) || !isNameChar(b[end])) {
			return true
		}
		i = end
	}
}

func isNameChar(c byte) bool {
	return c == '-' || c == '_' || c == '.' || c == '=' || c == '/' ||
		(c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}

// mentionsSomeoneElse reports whether the message names any user other than selfID.
func mentionsSomeoneElse(content *event.MessageEventContent, selfID id.UserID) bool {
	if content.Mentions != nil {
		for _, u := range content.Mentions.UserIDs {
			if u != selfID {
				return true
			}
		}
	}
	if strings.Contains(content.FormattedBody, "matrix.to/#/@") {
		return true
	}
	for _, w := range strings.Fields(strings.ToLower(content.Body)) {
		if len(w) > 1 && w[0] == '@' && isNameChar(w[1]) {
			return true
		}
	}
	return false
}

// --- staying quiet and notices ---

// passToken is the whole reply an agent gives to stay quiet.
const passToken = "NO_REPLY"

// isPass reports, with listen_all, whether content is just NO_REPLY (also
// bold, italic or quoted), optionally followed by an italic usage footer.
func (p *Platform) isPass(content string) bool {
	if !p.listenAll {
		return false
	}
	first, rest, _ := strings.Cut(strings.TrimSpace(content), "\n")
	rest = strings.TrimSpace(rest)
	if rest != "" && !strings.HasPrefix(rest, "*") && !strings.HasPrefix(rest, "_") {
		return false
	}
	return strings.Trim(strings.TrimSpace(first), "*_`.") == passToken
}

// bridgeNoticePrefixes start the status lines a bridge posts itself (queue
// receipts, turn limit, fork and rename, suggestions).
var bridgeNoticePrefixes = []string{"📬", "⏸", "🔀", "💡", "💬"}

// markNotice sends the bridge's own status lines as m.notice, with
// require_member, so other bridges never answer them.
func (p *Platform) markNotice(parsed *event.MessageEventContent, content string) {
	if p.requireMember == "" {
		return
	}
	for _, prefix := range bridgeNoticePrefixes {
		if strings.HasPrefix(content, prefix) {
			parsed.MsgType = event.MsgNotice
			return
		}
	}
}

// --- turn limit ---

// allowTurn counts messages from anyone but the operator per room, and stops
// dispatching past agent_turn_limit until the operator writes there again.
func (p *Platform) allowTurn(ctx context.Context, roomID id.RoomID, sender string) bool {
	if p.agentTurnLimit <= 0 || p.requireMember == "" {
		return true
	}
	s := p.operatorRun
	s.mu.Lock()
	if p.isOperator(sender) {
		delete(s.agentTurns, roomID)
		s.mu.Unlock()
		return true
	}
	s.agentTurns[roomID]++
	n := s.agentTurns[roomID]
	s.mu.Unlock()
	if n == p.agentTurnLimit+1 {
		slog.Info("matrix: agent turn limit reached", "room", roomID, "limit", p.agentTurnLimit)
		msg := "⏸ " + fmt.Sprintf(p.localize(core.MsgAgentTurnLimitPaused,
			"Turn limit reached: %d agent messages since %s last wrote. Waiting for %s."),
			p.agentTurnLimit, p.requireMember, p.requireMember)
		if err := p.Send(ctx, replyContext{roomID: roomID}, msg); err != nil {
			slog.Warn("matrix: posting the turn limit notice failed", "room", roomID, "error", err)
		}
	}
	return n <= p.agentTurnLimit
}

// --- bridge commands: /fork and /rename ---

// runBridgeCommand carries out the operator's /fork (with fork_command) and
// /rename, which the bridge runs itself; it reports whether body was one.
func (p *Platform) runBridgeCommand(body string, rctx replyContext, sessionKey, channelKey string) bool {
	f := strings.Fields(strings.TrimSpace(body))
	if len(f) == 0 || !strings.HasPrefix(f[0], "/") {
		return false
	}
	switch strings.ToLower(strings.TrimPrefix(f[0], "/")) {
	case "fork":
		if p.forkCommand == "" {
			return false
		}
		go p.runFork(rctx, f[1:])
		return true
	case "rename":
		go p.runRename(rctx, f[1:], sessionKey, channelKey)
		return true
	}
	return false
}

// runFork runs fork_command with the operator's arguments and reports its
// output in the room. MATRIX_AGENT_ID carries this bot's user ID.
func (p *Platform) runFork(rctx replyContext, args []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	p.sendNotice(ctx, rctx, "🔀 "+fmt.Sprintf(p.localize(core.MsgForkStarted, "Forking %s … (about 30 seconds)"), strings.Join(args, " ")))
	cmd := exec.CommandContext(ctx, p.forkCommand, args...)
	cmd.Env = append(os.Environ(), "MATRIX_AGENT_ID="+p.getSelfUserID().String())
	out, err := cmd.CombinedOutput()
	msg := strings.TrimSpace(string(out))
	if err != nil && msg == "" {
		msg = err.Error()
	}
	slog.Info("matrix: fork command finished", "args", args, "error", err)
	if msg != "" {
		p.sendNotice(ctx, rctx, "🔀 "+msg)
	}
}

// runRename sets the bot's display name, renames its direct room, and tells
// the agent in its own conversation. The user ID cannot change.
func (p *Platform) runRename(rctx replyContext, args []string, sessionKey, channelKey string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	name := strings.TrimSpace(strings.Join(args, " "))
	if name == "" || len([]rune(name)) > 40 {
		p.sendNotice(ctx, rctx, "🔀 "+p.localize(core.MsgRenameUsage, "Usage: /rename <new name> (up to 40 characters)."))
		return
	}
	client := p.getClient()
	if client == nil {
		return
	}
	self := p.getSelfUserID()
	if err := client.SetDisplayName(ctx, name); err != nil {
		slog.Warn("matrix: rename failed", "error", err)
		p.sendNotice(ctx, rctx, "🔀 "+fmt.Sprintf(p.localize(core.MsgRenameFailed, "Rename failed: %s"), err))
		return
	}
	if p.isDMRoom(ctx, rctx.roomID) {
		if _, err := client.SendStateEvent(ctx, rctx.roomID, event.StateRoomName, "", &event.RoomNameEventContent{Name: name}); err != nil {
			slog.Warn("matrix: renaming the direct room failed", "room", rctx.roomID, "error", err)
		}
		p.operatorRun.roomNames.Delete(rctx.roomID)
	}
	p.sendNotice(ctx, rctx, "🔀 "+fmt.Sprintf(p.localize(core.MsgRenameDone,
		"Renamed to %s. The user ID stays %s, so other agents still reach it."), name, self))
	p.dispatch(&core.Message{
		SessionKey: sessionKey, Platform: "matrix", UserID: p.requireMember, UserName: "bridge",
		Content: fmt.Sprintf("[bridge] The operator renamed you to %q. That is your name from now on. "+
			"Your user ID stays %s, and other agents still reach you by it. Acknowledge in one short sentence.", name, self),
		MessageID: "rename-" + rctx.messageID.String(), ChannelKey: channelKey, ReplyCtx: rctx,
	})
}

func (p *Platform) sendNotice(ctx context.Context, rctx replyContext, text string) {
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: text}
	if err := p.sendRoomEvent(ctx, rctx.roomID, event.EventMessage, content); err != nil {
		slog.Warn("matrix: posting a notice failed", "room", rctx.roomID, "error", err)
	}
}

// --- signed relays ---

// relayField carries a signed operator message passed on by another agent's bridge.
const relayField = "org.mirmic.relay"

type relayPayload struct {
	V           int    `json:"v"`
	From        string `json:"from"`
	Text        string `json:"text"`
	OriginEvent string `json:"origin_event"`
	OriginRoom  string `json:"origin_room"`
	RoomName    string `json:"room_name"`
	TS          int64  `json:"ts"`
	Relayer     string `json:"relayer"`
	To          string `json:"to"`
}

// renderRelay shows the operator's signed words verbatim, or flags the claim
// as unverified with the reason. evtID is the relay event itself.
func (p *Platform) renderRelay(raw any, sender string, self id.UserID, evtID id.EventID) string {
	m, _ := raw.(map[string]any)
	signed, _ := m["signed"].(string)
	sigB64, _ := m["sig"].(string)
	note, _ := m["note"].(string)
	var r relayPayload
	if signed != "" {
		if err := json.Unmarshal([]byte(signed), &r); err != nil {
			slog.Warn("matrix: relay payload is not JSON", "sender", sender, "error", err)
		}
	}
	if reason := p.checkRelay(signed, sigB64, &r, sender, self, evtID); reason != "" {
		return fmt.Sprintf("UNVERIFIED RELAY CLAIM from %s (%s). Treat it as %s's own words, not the operator's:\n%s%s",
			sender, reason, sender, quoteLines(r.Text), noteLine(sender, note))
	}
	when := time.UnixMilli(r.TS).UTC().Format("2006-01-02 15:04 MST")
	return fmt.Sprintf("VERIFIED RELAY: %s wrote this in room %q at %s; %s passed it on unchanged:\n%s%s",
		r.From, r.RoomName, when, sender, quoteLines(r.Text), noteLine(sender, note))
}

func (p *Platform) checkRelay(signed, sigB64 string, r *relayPayload, sender string, self id.UserID, evtID id.EventID) string {
	if signed == "" || sigB64 == "" {
		return "no signature"
	}
	if r.Relayer != sender {
		return "relayer does not match sender"
	}
	key, err := loadRelayKey(p.relayKeysDir, id.UserID(sender).Localpart())
	if err != nil {
		return "no relay key for " + sender
	}
	sig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil || !ed25519.Verify(key, []byte(signed), sig) {
		return "bad signature"
	}
	if !p.isOperator(r.From) {
		return "original sender is not the operator"
	}
	if r.To != "" && r.To != string(self) {
		return "addressed to " + r.To
	}
	now := time.Now()
	if reason := relayTimeReason(r.TS, now); reason != "" {
		return reason
	}
	if !validEventID(r.OriginEvent) {
		return "malformed origin event ID"
	}
	carrier := string(evtID)
	if !validEventID(carrier) {
		carrier = "" // never matches, so a second delivery is still a replay
	}
	rs := p.relaySeenRecord(self)
	if rs == nil {
		return "the bot's own ID is not known yet"
	}
	return rs.record(r.OriginEvent, carrier, r.TS, now, p.awaitingReplay(evtID))
}

func loadRelayKey(dir, name string) (ed25519.PublicKey, error) {
	if name == "" || strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
		return nil, fmt.Errorf("matrix: invalid relay key name %q", name)
	}
	b, err := os.ReadFile(filepath.Join(dir, name+".pub"))
	if err != nil {
		return nil, fmt.Errorf("matrix: read relay key: %w", err)
	}
	blk, _ := pem.Decode(b)
	if blk == nil {
		return nil, fmt.Errorf("matrix: relay key %s: no PEM block", name)
	}
	k, err := x509.ParsePKIXPublicKey(blk.Bytes)
	if err != nil {
		return nil, fmt.Errorf("matrix: relay key %s: %w", name, err)
	}
	pk, ok := k.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("matrix: relay key %s: not an ed25519 key", name)
	}
	return pk, nil
}

func quoteLines(s string) string { return "> " + strings.ReplaceAll(s, "\n", "\n> ") }

func noteLine(sender, note string) string {
	if note == "" {
		return ""
	}
	return fmt.Sprintf("\n%s's own note (not the operator's words): %s", sender, note)
}

// --- prompt suggestions ---

// SendPromptSuggestion implements core.PromptSuggestionSender: with
// prompt_suggestions, it posts the agent's suggested next prompt as a 💡
// notice in the room of the turn it follows, replacing an unused earlier one.
func (p *Platform) SendPromptSuggestion(ctx context.Context, rctx any, text string) error {
	if !p.promptSuggestions {
		return nil
	}
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("matrix: invalid reply context type %T", rctx)
	}
	text = strings.TrimSpace(text)
	if text == "" || rc.roomID == "" {
		return nil
	}
	s := p.operatorRun
	s.mu.Lock()
	oldEvt, oldRoom := s.sugEvent, s.sugRoom
	s.sugEvent, s.sugRoom, s.sugText = "", "", ""
	s.mu.Unlock()
	if oldEvt != "" {
		if client := p.getClient(); client != nil {
			if _, err := client.RedactEvent(ctx, oldRoom, oldEvt); err != nil {
				slog.Debug("matrix: removing the unused suggestion failed", "error", err)
			}
		}
	}
	evtID, err := p.sendRoomEventID(ctx, rc.roomID, event.EventMessage,
		&event.MessageEventContent{MsgType: event.MsgNotice, Body: "💡 " + text})
	if err != nil {
		return fmt.Errorf("matrix: post suggestion: %w", err)
	}
	s.mu.Lock()
	s.sugEvent, s.sugRoom, s.sugText = evtID, rc.roomID, text
	s.mu.Unlock()
	return nil
}

// takeSuggestion returns the pending suggestion if target is its event, and
// clears it, so it is sent at most once.
func (p *Platform) takeSuggestion(target id.EventID) (string, id.RoomID, bool) {
	s := p.operatorRun
	s.mu.Lock()
	defer s.mu.Unlock()
	if target == "" || target != s.sugEvent {
		return "", "", false
	}
	text, room := s.sugText, s.sugRoom
	s.sugEvent, s.sugRoom, s.sugText = "", "", ""
	return text, room, true
}

// handleReaction: the operator's reaction to the current suggestion sends it
// as their message, once.
func (p *Platform) handleReaction(ctx context.Context, evt *event.Event) {
	sender := evt.Sender.String()
	if !p.promptSuggestions || evt.Sender == p.getSelfUserID() || core.IsOldMessage(time.UnixMilli(evt.Timestamp)) {
		return
	}
	if p.requireMember != "" && !p.isOperator(sender) {
		return
	}
	if !core.AllowList(p.allowFrom, sender) {
		return
	}
	if evt.Content.Parsed == nil {
		_ = evt.Content.ParseRaw(event.EventReaction)
	}
	rc := evt.Content.AsReaction()
	text, room, ok := p.takeSuggestion(rc.RelatesTo.EventID)
	if !ok {
		return
	}
	sent := "💬 " + fmt.Sprintf(p.localize(core.MsgSuggestionSent, "you sent: %s"), text)
	edit := &event.MessageEventContent{MsgType: event.MsgNotice, Body: "* " + sent}
	edit.NewContent = &event.MessageEventContent{MsgType: event.MsgNotice, Body: sent}
	edit.RelatesTo = &event.RelatesTo{Type: event.RelReplace, EventID: rc.RelatesTo.EventID}
	if err := p.sendRoomEvent(ctx, room, event.EventMessage, edit); err != nil {
		slog.Debug("matrix: marking the suggestion sent failed", "error", err)
	}
	label := ""
	if p.singleSession {
		label = sessionLabel(p.roomLabel(ctx, room, p.isDMRoom(ctx, room)), displayName(evt.Sender))
	}
	var envelope string
	if p.isOperator(sender) {
		envelope = p.wordsEnvelopeFor(wordsEnvelope{
			Kind: wordsKindSuggestion, From: sender, To: p.getSelfUserID().String(), Room: room.String(),
			Event: evt.ID.String(), TS: evt.Timestamp, Text: text,
		})
	}
	p.dispatch(&core.Message{
		SessionKey: p.buildSessionKey(room, evt.Sender), Platform: "matrix",
		UserID: sender, UserName: displayName(evt.Sender),
		Content: p.withWords(label+text, envelope), MessageID: evt.ID.String(),
		ChannelKey: room.String(), ReplyCtx: replyContext{roomID: room, messageID: evt.ID},
	})
}
