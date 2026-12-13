import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  agentRepliesAfter,
  containsWord,
  displayNameEvent,
  latestSuggestion,
  newOwnMessage,
  suggestionSentEdits,
} from '../lib/events.mjs';
import { localpart, redactor } from '../lib/redact.mjs';

const SERVER = 'example.org';
const id = (name) => `@${name}:${SERVER}`;
const bot = id('bot');
const op = id('op');
const msg = (id, sender, body, extra = {}) => ({
  event_id: id,
  type: 'm.room.message',
  sender,
  content: { msgtype: 'm.text', body, ...extra },
});

test('agent replies after a message skip notices, edits and earlier replies', () => {
  const tl = [
    msg('$0', bot, 'earlier'),
    msg('$1', op, 'hello'),
    msg('$2', bot, '📬 status', { msgtype: 'm.notice' }),
    msg('$3', bot, '* fixed', { 'm.relates_to': { rel_type: 'm.replace', event_id: '$0' } }),
    msg('$4', bot, 'hi there'),
  ];
  assert.deepEqual(agentRepliesAfter(tl, bot, '$1').map((e) => e.event_id), ['$4']);
  assert.deepEqual(agentRepliesAfter(tl, bot, '$missing'), []);
});

test('two replies to the same message are both counted', () => {
  const tl = [msg('$1', op, 'story'), msg('$2', bot, 'once'), msg('$3', bot, 'twice')];
  assert.equal(agentRepliesAfter(tl, bot, '$1').length, 2);
});

test('own message is found by body among new events only', () => {
  const tl = [msg('$1', op, 'same'), msg('$2', op, 'same')];
  assert.equal(newOwnMessage(tl, op, 'same', new Set(['$1'])).event_id, '$2');
  assert.equal(newOwnMessage(tl, op, 'same', new Set(['$1', '$2'])), undefined);
});

test('latest live suggestion ignores edited ones', () => {
  const tl = [
    msg('$s1', bot, '💡 old', { msgtype: 'm.notice' }),
    msg('$s2', bot, '💡 new', { msgtype: 'm.notice' }),
    msg('$e', bot, '* 💬 you sent: new', {
      msgtype: 'm.notice',
      'm.new_content': { msgtype: 'm.notice', body: '💬 you sent: new' },
      'm.relates_to': { rel_type: 'm.replace', event_id: '$s2' },
    }),
  ];
  assert.equal(latestSuggestion(tl, bot).event_id, '$s1');
  assert.equal(suggestionSentEdits(tl, bot, '$s2').length, 1);
  assert.equal(suggestionSentEdits(tl, bot, '$s1').length, 0);
});

test('display name event must follow the command', () => {
  const member = { event_id: '$m', type: 'm.room.member', state_key: bot, content: { membership: 'join', displayname: 'new' } };
  assert.equal(displayNameEvent([msg('$c', op, '/rename new'), member], bot, 'new', '$c').event_id, '$m');
  assert.equal(displayNameEvent([member, msg('$c', op, '/rename new')], bot, 'new', '$c'), undefined);
});

test('word match is whole-word and case-insensitive', () => {
  assert.ok(containsWord('The word was **Walnut**.', 'walnut'));
  assert.ok(!containsWord('walnuts', 'walnut'));
});

test('redactor hides server names, longest first', () => {
  const server = `hs.${SERVER}`;
  const r = redactor({ [`http://${server}:8008`]: '<homeserver>', [server]: '<server>' });
  assert.equal(r(`@a:${server} at http://${server}:8008/x`), '@a:<server> at <homeserver>/x');
  assert.equal(localpart(`@a:${server}`), '@a');
});

test('bridge config keeps the run settings but sets identity, folders and operator itself', async () => {
  const { bridgeConfig } = await import('../harness.mjs');
  const cfg = {
    homeserver: 'http://hs.example.org:8008',
    agent: { type: 'claudecode', options: { mode: 'auto', work_dir: 'elsewhere' } },
    project: { reset_on_idle_mins: 0, name: 'other' },
    platform: { single_session: true, access_token: 'x', fork_command: 'y', user_id: 'z' },
  };
  const out = bridgeConfig(cfg, { dataDir: 'D', workDir: 'W', botId: id('bot'), botToken: 'T', operatorId: id('op') });
  const p = out.projects[0];
  assert.equal(out.data_dir, 'D');
  assert.equal(p.name, 'live-check');
  assert.equal(p.reset_on_idle_mins, 0);
  assert.equal(p.agent.options.work_dir, 'W');
  assert.equal(p.agent.options.mode, 'auto');
  const o = p.platforms[0].options;
  assert.deepEqual(o, { single_session: true, homeserver: cfg.homeserver, access_token: 'T', user_id: id('bot'), require_member: id('op') });
});
