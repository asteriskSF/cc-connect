// Step 5 needs a 💡 suggestion, and Claude does not offer one after every
// turn. When none has come by step 5, the harness sends these follow-ups, one
// at a time: each is a natural next task, standing on its own, that invites a
// next prompt.

export const MAX_SUGGESTION_TURNS = 3; // the turns before step 5, then two follow-ups

export function followUps(botName, word) {
  return [
    `@${botName} List three things we could do next with the word ${word}.`,
    `@${botName} Pick one thing we could do next with the word ${word} and tell me the first step.`,
  ];
}

// suggestionTurns says, for the report, after which turn a suggestion came.
export function suggestionTurns(turn, found) {
  const of = `of ${MAX_SUGGESTION_TURNS}`;
  if (!found) return `no suggestion after ${turn} turns ${of}`;
  const which = turn === 1 ? 'before any follow-up' : `after ${turn - 1} follow-up${turn > 2 ? 's' : ''}`;
  return `suggestion offered at turn ${turn} ${of} (${which})`;
}
