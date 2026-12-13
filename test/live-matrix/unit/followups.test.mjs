import { test } from 'node:test';
import assert from 'node:assert/strict';
import { MAX_SUGGESTION_TURNS, followUps, suggestionTurns } from '../lib/followups.mjs';

test('step 5 sends at most two task-like follow-ups, each standing on its own', () => {
  const f = followUps('bot', 'walnut');
  assert.equal(MAX_SUGGESTION_TURNS, 3);
  assert.equal(f.length, MAX_SUGGESTION_TURNS - 1);
  assert.equal(new Set(f).size, f.length);
  for (const m of f) {
    assert.ok(m.startsWith('@bot '), m);
    assert.ok(m.includes('walnut'), m);
  }
});

test('the report names the turn the suggestion came at', () => {
  assert.equal(suggestionTurns(1, true), 'suggestion offered at turn 1 of 3 (before any follow-up)');
  assert.equal(suggestionTurns(2, true), 'suggestion offered at turn 2 of 3 (after 1 follow-up)');
  assert.equal(suggestionTurns(3, true), 'suggestion offered at turn 3 of 3 (after 2 follow-ups)');
  assert.equal(suggestionTurns(3, false), 'no suggestion after 3 turns of 3');
});
