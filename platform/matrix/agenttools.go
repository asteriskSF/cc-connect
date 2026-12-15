package matrix

// Agent messaging for the agent socket (core.AgentMessenger): an agent opens
// a meeting room with another agent's bot, with the operator invited, and
// posts there; or passes on one of the operator's messages, which this bot
// fetches from the homeserver (the agent cannot retype it) and signs with
// relay_sign_key. The receiving bridge verifies it with this bot's public key
// in its relay_keys_dir (renderRelay). The agent never holds a key or a token.

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// meetJoinTimeout is how long a meeting waits for the other agent's bot to join.
var meetJoinTimeout = 30 * time.Second

// meetJoinPoll is how often the wait checks.
var meetJoinPoll = time.Second

var _ core.AgentMessenger = (*Platform)(nil)

// AgentMeet implements core.AgentMessenger.
func (p *Platform) AgentMeet(ctx context.Context, _ any, target, text string) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", errors.New("matrix: meet: text is required")
	}
	m, err := p.ensureMeeting(ctx, target)
	if err != nil {
		return "", err
	}
	if err := p.postToAgent(ctx, m, text, html.EscapeString(text), nil); err != nil {
		return "", err
	}
	return fmt.Sprintf("Posted in room %q. %s answers there; the operator can see it.", m.name, m.target), nil
}

// AgentRelay implements core.AgentMessenger.
func (p *Platform) AgentRelay(ctx context.Context, rctx any, target, eventID, note string) (string, error) {
	if p.relayKey == nil {
		return "", errors.New("matrix: relay: relay_sign_key is not set")
	}
	if p.requireMember == "" {
		return "", errors.New("matrix: relay: require_member (the operator) is not set")
	}
	evtID := id.EventID(strings.TrimSpace(eventID))
	if !validEventID(string(evtID)) {
		return "", fmt.Errorf("matrix: relay: %q is not an event ID", eventID)
	}
	room := p.operatorRun.operatorEventRoom(evtID)
	if room == "" {
		if rc, ok := rctx.(replyContext); ok {
			room = rc.roomID
		}
	}
	if room == "" {
		return "", fmt.Errorf("matrix: relay: the room of %s is not known", evtID)
	}
	origin, text, err := p.fetchOperatorMessage(ctx, room, evtID)
	if err != nil {
		return "", err
	}
	m, err := p.ensureMeeting(ctx, target)
	if err != nil {
		return "", err
	}
	roomName := p.roomLabel(ctx, room, p.isDMRoom(ctx, room))
	payload, err := json.Marshal(relayPayload{
		V: 1, From: p.requireMember, Text: text, OriginEvent: string(evtID), OriginRoom: string(room),
		RoomName: roomName, TS: origin.Timestamp, Relayer: p.getSelfUserID().String(), To: string(m.targetID),
	})
	if err != nil {
		return "", fmt.Errorf("matrix: relay: encode: %w", err)
	}
	sig := base64.StdEncoding.EncodeToString(ed25519.Sign(p.relayKey, payload))
	note = strings.TrimSpace(note)
	when := time.UnixMilli(origin.Timestamp).UTC().Format("2006-01-02 15:04 MST")
	body := fmt.Sprintf(p.localize(core.MsgAgentRelayBody, "relay: %s wrote in %q at %s:\n%s"),
		p.requireMember, roomName, when, quoteLines(text))
	formatted := fmt.Sprintf("%s<blockquote>%s</blockquote>", html.EscapeString(strings.SplitN(body, "\n", 2)[0]), html.EscapeString(text))
	if note != "" {
		line := fmt.Sprintf(p.localize(core.MsgAgentRelayNote, "Note from %s: %s"), p.getSelfUserID().Localpart(), note)
		body += "\n\n" + line
		formatted += "<p>" + html.EscapeString(line) + "</p>"
	}
	extra := map[string]any{relayField: map[string]any{"signed": string(payload), "sig": sig, "note": note}}
	if err := p.postToAgent(ctx, m, body, formatted, extra); err != nil {
		return "", err
	}
	slog.Info("matrix: relayed the operator's message", "event_id", evtID, "to", m.targetID, "room", m.room)
	return fmt.Sprintf("Relayed the operator's message %s to %s in %q, signed by the bridge.", evtID, m.target, m.name), nil
}

// fetchOperatorMessage reads evtID from the homeserver and returns it with the
// text the operator wrote; anything not a plain message of the operator's is
// refused.
func (p *Platform) fetchOperatorMessage(ctx context.Context, room id.RoomID, evtID id.EventID) (*event.Event, string, error) {
	client := p.getClient()
	if client == nil {
		return nil, "", errors.New("matrix: not connected")
	}
	evt, err := client.GetEvent(ctx, room, evtID)
	if err != nil {
		return nil, "", fmt.Errorf("matrix: relay: fetch %s: %w", evtID, err)
	}
	if evt.RoomID == "" {
		evt.RoomID = room
	}
	if evt.Type.Type == event.EventEncrypted.Type {
		if evt, err = p.decryptForReplay(ctx, evt); err != nil {
			return nil, "", fmt.Errorf("matrix: relay: decrypt %s: %w", evtID, err)
		}
	}
	if evt.Sender.String() != p.requireMember {
		return nil, "", fmt.Errorf("matrix: relay refused: %s was sent by %s, not the operator", evtID, evt.Sender)
	}
	if evt.Type.Type != event.EventMessage.Type {
		return nil, "", fmt.Errorf("matrix: relay refused: %s is not a message", evtID)
	}
	if _, relay := evt.Content.Raw[relayField]; relay {
		return nil, "", fmt.Errorf("matrix: relay refused: %s is itself a relay", evtID)
	}
	if evt.Content.Parsed == nil {
		if err := evt.Content.ParseRaw(event.EventMessage); err != nil {
			return nil, "", fmt.Errorf("matrix: relay: parse %s: %w", evtID, err)
		}
	}
	content := evt.Content.AsMessage()
	if content.RelatesTo != nil && content.RelatesTo.Type == event.RelReplace && content.NewContent != nil {
		content = content.NewContent
	}
	// A reply's quoted fallback is someone else's words, never the operator's.
	// mautrix removes it only from HTML replies with an mx-reply block; a
	// plain-text quote stays part of the text.
	clean := *content
	clean.RemoveReplyFallback()
	text := strings.TrimSpace(clean.Body)
	if text == "" {
		return nil, "", fmt.Errorf("matrix: relay refused: %s has no text", evtID)
	}
	return evt, text, nil
}

// meeting is a room shared with another agent's bot.
type meeting struct {
	room     id.RoomID
	name     string
	target   string // the other bot's localpart
	targetID id.UserID
}

// agentUserID turns "name", "@name" or "@name:server" into a user ID, on this
// bot's server when none is given.
func agentUserID(target string, self id.UserID) (id.UserID, error) {
	t := strings.TrimSpace(target)
	if t == "" {
		return "", errors.New("matrix: target is required")
	}
	if !strings.HasPrefix(t, "@") {
		t = "@" + t
	}
	if !strings.Contains(t, ":") {
		_, server, err := self.Parse()
		if err != nil {
			return "", fmt.Errorf("matrix: own user ID: %w", err)
		}
		t += ":" + server
	}
	uid := id.UserID(t)
	if _, _, err := uid.Parse(); err != nil {
		return "", fmt.Errorf("matrix: target %q: %w", target, err)
	}
	return uid, nil
}

// meetingName is the meeting room's name for two bots, the same from either side.
func meetingName(a, b id.UserID) string {
	names := []string{a.Localpart(), b.Localpart()}
	sort.Strings(names)
	return "meet: " + names[0] + " + " + names[1]
}

// ensureMeeting finds or creates the meeting room with target, makes sure the
// target and the operator are in it or invited, and waits for the target to join.
func (p *Platform) ensureMeeting(ctx context.Context, target string) (meeting, error) {
	client := p.getClient()
	if client == nil {
		return meeting{}, errors.New("matrix: not connected")
	}
	if p.requireMember == "" {
		return meeting{}, errors.New("matrix: meet: require_member (the operator) is not set")
	}
	self := p.getSelfUserID()
	targetID, err := agentUserID(target, self)
	if err != nil {
		return meeting{}, err
	}
	if targetID == self {
		return meeting{}, errors.New("matrix: meet: an agent cannot meet itself")
	}
	operator := id.UserID(p.requireMember)
	m := meeting{name: meetingName(self, targetID), target: targetID.Localpart(), targetID: targetID}

	joined, err := client.JoinedRooms(ctx)
	if err != nil {
		return meeting{}, fmt.Errorf("matrix: meet: list rooms: %w", err)
	}
	for _, r := range joined.JoinedRooms {
		if p.roomLabel(ctx, r, false) == m.name && p.ownMeeting(ctx, r, self, targetID) &&
			p.onlyMembers(ctx, r, self, targetID, operator) {
			m.room = r
			break
		}
	}
	if m.room == "" {
		resp, err := client.CreateRoom(ctx, &mautrix.ReqCreateRoom{
			Preset: "private_chat", Name: m.name, Invite: []id.UserID{targetID, operator},
		})
		if err != nil {
			return meeting{}, fmt.Errorf("matrix: meet: create room: %w", err)
		}
		m.room = resp.RoomID
		p.operatorRun.roomNames.Store(m.room, m.name)
	} else {
		for _, u := range []id.UserID{targetID, operator} {
			if p.roomHasMember(ctx, m.room, u.String()) {
				continue
			}
			if _, err := client.InviteUser(ctx, m.room, &mautrix.ReqInviteUser{UserID: u}); err != nil {
				return meeting{}, fmt.Errorf("matrix: meet: invite %s: %w", u, err)
			}
		}
	}
	if err := p.waitJoined(ctx, m.room, targetID); err != nil {
		return meeting{}, err
	}
	return m, nil
}

// ownMeeting reports whether room was created by one of the two bots and only
// admits invited members, so nobody else can have set it up or join it later.
func (p *Platform) ownMeeting(ctx context.Context, room id.RoomID, self, target id.UserID) bool {
	client := p.getClient()
	if client == nil {
		return false
	}
	create, err := client.FullStateEvent(ctx, room, event.StateCreate, "")
	if err != nil || create == nil || (create.Sender != self && create.Sender != target) {
		slog.Warn("matrix: meet: a room with the meeting's name was not created by either bot; not reusing it", "room", room)
		return false
	}
	var rules event.JoinRulesEventContent
	if err := client.StateEvent(ctx, room, event.StateJoinRules, "", &rules); err != nil || rules.JoinRule != event.JoinRuleInvite {
		slog.Warn("matrix: meet: a room with the meeting's name is not invite-only; not reusing it", "room", room)
		return false
	}
	return true
}

// onlyMembers reports whether everyone joined to or invited into room is one
// of allowed. A room anyone else can read is never reused as a meeting, even
// with the right name: whoever can invite the bot can name a room.
func (p *Platform) onlyMembers(ctx context.Context, room id.RoomID, allowed ...id.UserID) bool {
	client := p.getClient()
	if client == nil {
		return false
	}
	resp, err := client.Members(ctx, room)
	if err != nil {
		slog.Warn("matrix: meet: members lookup failed; not reusing the room", "room", room, "error", err)
		return false
	}
	for _, e := range resp.Chunk {
		if e.StateKey == nil {
			continue
		}
		if e.Content.Parsed == nil {
			_ = e.Content.ParseRaw(e.Type)
		}
		switch e.Content.AsMember().Membership {
		case event.MembershipJoin, event.MembershipInvite, event.MembershipKnock:
		default:
			continue
		}
		ok := false
		for _, u := range allowed {
			if id.UserID(*e.StateKey) == u {
				ok = true
			}
		}
		if !ok {
			slog.Warn("matrix: meet: a room with the meeting's name has another member; not reusing it",
				"room", room, "member", *e.StateKey)
			return false
		}
	}
	return true
}

// waitJoined waits until user has joined room: it must have, to see the first message.
func (p *Platform) waitJoined(ctx context.Context, room id.RoomID, user id.UserID) error {
	deadline := time.Now().Add(meetJoinTimeout)
	for {
		if client := p.getClient(); client != nil {
			if resp, err := client.JoinedMembers(ctx, room); err == nil {
				if _, ok := resp.Joined[user]; ok {
					return nil
				}
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("matrix: meet: %s did not join within %s (is it running?)", user, meetJoinTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(meetJoinPoll):
		}
	}
}

// postToAgent posts text to the meeting, addressed to its other bot, with
// extra fields merged into the content.
func (p *Platform) postToAgent(ctx context.Context, m meeting, text, formatted string, extra map[string]any) error {
	content := &event.MessageEventContent{
		MsgType:       event.MsgText,
		Body:          "@" + m.target + " " + text,
		Format:        event.FormatHTML,
		FormattedBody: fmt.Sprintf(`<a href="https://matrix.to/#/%s">%s</a> %s`, m.targetID, html.EscapeString(m.target), formatted),
		Mentions:      &event.Mentions{UserIDs: []id.UserID{m.targetID}},
	}
	var payload any = content
	if len(extra) > 0 {
		payload = &event.Content{Raw: extra, Parsed: content}
	}
	if err := p.sendRoomEvent(ctx, m.room, event.EventMessage, payload); err != nil {
		return fmt.Errorf("matrix: post to %s: %w", m.targetID, err)
	}
	return nil
}
