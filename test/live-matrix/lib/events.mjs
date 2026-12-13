// Pure checks over a room timeline (oldest first), as returned by
// GET /rooms/{id}/messages. The live check's verdicts come from these, never
// from a screenshot.

export function relType(ev) {
  return ev?.content?.['m.relates_to']?.rel_type || '';
}

export function relTarget(ev) {
  return ev?.content?.['m.relates_to']?.event_id || '';
}

// isAgentReply: a message from the bot that is the agent's own text: not a
// bridge status line (m.notice), not an edit, not redacted.
export function isAgentReply(ev, botId) {
  return (
    ev.type === 'm.room.message' &&
    ev.sender === botId &&
    typeof ev.content?.body === 'string' &&
    ev.content.msgtype !== 'm.notice' &&
    relType(ev) !== 'm.replace'
  );
}

// after returns the events that follow the event with id eventId. An unknown
// id yields nothing, so a check never passes on events it cannot place.
export function after(events, eventId) {
  const i = events.findIndex((e) => e.event_id === eventId);
  return i < 0 ? [] : events.slice(i + 1);
}

export function agentRepliesAfter(events, botId, eventId) {
  return after(events, eventId).filter((e) => isAgentReply(e, botId));
}

// newOwnMessage finds the operator's message with this body that is not in
// known (event IDs seen before it was sent).
export function newOwnMessage(events, userId, body, known) {
  return events.find(
    (e) =>
      !known.has(e.event_id) &&
      e.type === 'm.room.message' &&
      e.sender === userId &&
      relType(e) !== 'm.replace' &&
      (e.content?.body || '').trim() === body.trim(),
  );
}

// editOf finds a new m.replace event by userId targeting target.
export function editOf(events, userId, target, known) {
  return events.find(
    (e) => !known.has(e.event_id) && e.type === 'm.room.message' && e.sender === userId && relType(e) === 'm.replace' && relTarget(e) === target,
  );
}

export function reactionOf(events, userId, target, known) {
  return events.find(
    (e) => !known.has(e.event_id) && e.type === 'm.reaction' && e.sender === userId && relTarget(e) === target,
  );
}

// latestSuggestion: the newest 💡 notice from the bot that is still live (not
// redacted, not yet edited into "you sent").
export function latestSuggestion(events, botId) {
  const edited = new Set(events.filter((e) => relType(e) === 'm.replace').map(relTarget));
  for (let i = events.length - 1; i >= 0; i--) {
    const e = events[i];
    if (
      e.type === 'm.room.message' &&
      e.sender === botId &&
      e.content?.msgtype === 'm.notice' &&
      relType(e) !== 'm.replace' &&
      (e.content?.body || '').startsWith('💡') &&
      !edited.has(e.event_id)
    ) {
      return e;
    }
  }
  return undefined;
}

// suggestionSentEdits: the bot's m.replace edits of target whose new text is a
// "💬 you sent:" line.
export function suggestionSentEdits(events, botId, target) {
  return events.filter((e) => {
    if (e.sender !== botId || relType(e) !== 'm.replace' || relTarget(e) !== target) return false;
    const nc = e.content?.['m.new_content'] || {};
    return nc.msgtype === 'm.notice' && (nc.body || '').startsWith('💬 you sent:');
  });
}

// displayNameEvent: the user's m.room.member event after eventId that sets
// the given display name.
export function displayNameEvent(events, userId, name, eventId) {
  return after(events, eventId).find(
    (e) => e.type === 'm.room.member' && e.state_key === userId && e.content?.membership === 'join' && e.content?.displayname === name,
  );
}

export function messagesFromAfter(events, userId, eventId) {
  return after(events, eventId).filter((e) => e.type === 'm.room.message' && e.sender === userId);
}

export function containsWord(text, word) {
  return new RegExp(`\\b${word.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`, 'i').test(text || '');
}

export function excerpt(text, n = 80) {
  const t = (text || '').replace(/\s+/g, ' ').trim();
  return t.length > n ? `${t.slice(0, n - 1)}…` : t;
}
