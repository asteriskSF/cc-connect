// The Matrix live check (test-plan L1) run by itself: two throwaway accounts,
// a bridge built from this tree, Element Web driven headless as the operator,
// verdicts read from the homeserver, a screenshot report. Started by run.sh.

import { spawn, execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { chromium } from 'playwright';
import { parse as parseToml, stringify as stringifyToml } from 'smol-toml';

import * as el from './lib/element.mjs';
import * as ev from './lib/events.mjs';
import { Client, deactivate, login, loginStatus, register } from './lib/matrix.mjs';
import { localpart, redactor } from './lib/redact.mjs';
import { followUps, suggestionTurns } from './lib/followups.mjs';
import { writeReport } from './lib/report.mjs';
import * as ui from './lib/ui.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const REPORT_DIR = join(HERE, 'report');
const REPLY_MS = 180_000; // longest wait for one agent reply
const SILENCE_MS = 60_000; // how long "no reply" must hold
const QUIET_MS = 10_000; // a turn counts as over after this long without a bot message
const RESTART_WINDOW_MS = 120_000; // step 9: replies counted this long after the start
const WATCHDOG_MS = 25 * 60_000; // whole run, cleanup included
const WORDS = ['walnut', 'marigold', 'lantern', 'quokka', 'saffron', 'tundra', 'juniper', 'cobalt'];
const STEP_TITLES = [
  'DM, with a word to remember',
  'The word recalled in a meeting room via @name',
  '@room',
  'An edit',
  'React to a 💡 suggestion, then react again',
  '/rename',
  '/fork',
  'Silence when another member is addressed',
  'SIGTERM while a turn is in flight, then a start',
];

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function poll(fn, ms, every = 2_000) {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() >= end) return undefined;
    await sleep(every);
  }
}

function describe(e) {
  if (!e) return 'none';
  const c = e.content || {};
  const kind = [e.type, c.msgtype].filter(Boolean).join(' ');
  const text = c['m.new_content']?.body ?? c.body ?? c.displayname ?? c['m.relates_to']?.key ?? '';
  return `${e.event_id} (${kind} from ${localpart(e.sender)}${text ? `: "${ev.excerpt(text)}"` : ''})`;
}

// loadConfig reads the private run config named by LIVE_MATRIX_CONFIG.
export function loadConfig(path) {
  if (!path) throw new Error('LIVE_MATRIX_CONFIG is not set: name the private run config (see config.example.toml)');
  const st = statSync(path);
  const cfg = parseToml(readFileSync(path, 'utf8'));
  for (const k of ['homeserver', 'registration_token_file']) {
    if (typeof cfg[k] !== 'string' || !cfg[k] || cfg[k].startsWith('<')) throw new Error(`run config: ${k} is not set`);
  }
  // relative paths are relative to the run config's folder
  for (const k of ['registration_token_file', 'fork_command']) {
    if (typeof cfg[k] === 'string' && cfg[k]) cfg[k] = resolve(dirname(resolve(path)), cfg[k]);
  }
  if (!existsSync(cfg.registration_token_file)) throw new Error('run config: registration_token_file does not exist');
  if (!cfg.agent?.type) throw new Error('run config: [agent] type is not set');
  return { cfg, groupReadable: (st.mode & 0o077) !== 0 };
}

// bridgeConfig builds the throwaway bridge's cc-connect config from the run
// config's settings; identity, folders and the operator are the harness's own.
export function bridgeConfig(cfg, { dataDir, workDir, botId, botToken, operatorId }) {
  const platform = { ...(cfg.platform || {}) };
  for (const k of ['homeserver', 'access_token', 'user_id', 'require_member', 'fork_command']) delete platform[k];
  Object.assign(platform, { homeserver: cfg.homeserver, access_token: botToken, user_id: botId, require_member: operatorId });
  if (cfg.fork_command) platform.fork_command = cfg.fork_command;
  const out = { data_dir: dataDir, language: cfg.language || 'en' };
  if (cfg.display) out.display = cfg.display;
  out.log = cfg.log || { level: 'info' };
  out.projects = [
    {
      ...(cfg.project || {}),
      name: 'live-check',
      agent: { type: cfg.agent.type, options: { ...(cfg.agent.options || {}), work_dir: workDir } },
      platforms: [{ type: 'matrix', options: platform }],
    },
  ];
  return out;
}

class Run {
  constructor({ tmp, bin, root, cfg }) {
    this.tmp = tmp;
    this.bin = bin;
    this.root = root;
    this.cfg = cfg;
    this.hs = cfg.homeserver;
    this.accounts = [];
    this.steps = [];
    this.cleanupLines = [];
    this.meta = {};
    this.word = WORDS[randomBytes(1)[0] % WORDS.length];
    const tag = randomBytes(3).toString('hex');
    this.opName = `lm-op-${tag}`;
    this.botName = `lm-bot-${tag}`;
    this.newName = `lm-renamed-${tag}`;
    this.forkName = `lm-fork-${tag}`;
    this.redact = (s) => String(s);
    this.shotTerms = [];
    this.cleaned = false;
  }

  log(line) {
    console.log(this.redact(line));
  }

  // --- setup ---

  async setup() {
    const cache = join(process.env.XDG_CACHE_HOME || join(homedir(), '.cache'), 'cc-connect-live-matrix');
    const tarball = await el.fetchElement(cache);
    this.log(`element: ${el.ELEMENT_FILE} sha256 ok`);

    for (const [name, role] of [[this.opName, 'operator'], [this.botName, 'bridge']]) {
      const password = randomBytes(24).toString('base64url');
      const acct = { name, password, role };
      this.accounts.push(acct); // before registering, so cleanup tries it whatever happens
      const r = await register(this.hs, name, password, this.cfg.registration_token_file, role === 'bridge' ? 'CC-CONNECT' : undefined);
      Object.assign(acct, { token: r.access_token, userId: r.user_id });
    }
    const [op, bot] = this.accounts;
    this.serverName = op.userId.split(':').slice(1).join(':');
    this.redact = redactor({
      [this.hs]: '<homeserver>',
      [this.serverName]: '<server>',
      [this.tmp]: '<tmp>',
      [homedir()]: '~',
      ...Object.fromEntries(this.accounts.flatMap((a) => [[a.token, '<secret>'], [a.password, '<secret>']])),
    });
    this.shotTerms = [[this.serverName, '<server>'], [this.tmp, '<tmp>'], [homedir(), '~']];
    this.opId = op.userId;
    this.botId = bot.userId;
    this.op = new Client(this.hs, op.token, op.userId);
    await new Client(this.hs, bot.token, bot.userId).setDisplayName(this.botName);
    this.log(`accounts: registered ${this.opName} (operator) and ${this.botName} (bridge)`);

    this.dataDir = join(this.tmp, 'data');
    this.workDir = join(this.tmp, 'work');
    mkdirSync(this.dataDir, { recursive: true, mode: 0o700 });
    mkdirSync(this.workDir, { recursive: true, mode: 0o700 });
    this.bridgeCfg = join(this.tmp, 'bridge.toml');
    const conf = bridgeConfig(this.cfg, {
      dataDir: this.dataDir,
      workDir: this.workDir,
      botId: this.botId,
      botToken: bot.token,
      operatorId: this.opId,
    });
    writeFileSync(this.bridgeCfg, stringifyToml(conf), { mode: 0o600 });
    this.bridgeLog = join(this.tmp, 'bridge.log');
    this.startBridge();
    await sleep(3_000);
    if (this.bridge.exitCode !== null) throw new Error(`the bridge exited at once (code ${this.bridge.exitCode})`);

    this.dm = await this.op.createRoom({ preset: 'trusted_private_chat', is_direct: true, invite: [this.botId] });
    await this.op.markDirect(this.dm, this.botId);
    this.meeting = await this.op.createRoom({ preset: 'private_chat', name: 'meet: live check', invite: [this.botId] });
    for (const room of [this.dm, this.meeting]) {
      const joined = await poll(async () => (await this.op.membership(room, this.botId)) === 'join', 90_000);
      if (!joined) throw new Error('the bridge did not join its rooms within 90 s');
      if ((await this.op.events(room)).some((e) => e.type === 'm.room.encryption')) {
        throw new Error('the rooms are encrypted; the check reads plain events');
      }
    }

    const elementDir = join(this.tmp, 'element');
    el.unpack(tarball, elementDir);
    el.writeElementConfig(elementDir, this.hs, this.serverName);
    this.web = await el.serve(elementDir);
    this.browser = await chromium.launch();
    this.page = await this.browser.newPage({ viewport: { width: 1280, height: 900 } });
    await ui.login(this.page, this.web.url, this.opName, op.password);
    this.log('element: logged in as the operator');
  }

  startBridge() {
    if (this.aborting) return;
    const fd = openSync(this.bridgeLog, 'a', 0o600);
    const env = { ...process.env };
    for (const k of Object.keys(env)) if (k.startsWith('LIVE_MATRIX')) delete env[k];
    this.bridge = spawn(this.bin, ['-config', this.bridgeCfg], { cwd: this.tmp, stdio: ['ignore', fd, fd], env });
    this.bridge.on('error', () => {});
    closeSync(fd);
    this.log(`bridge: started (pid ${this.bridge.pid})`);
  }

  // stopBridge stops the bridge this run started, by its PID; SIGKILL after 30 s.
  async stopBridge(signal = 'SIGTERM') {
    const child = this.bridge;
    if (!child || child.exitCode !== null || child.signalCode !== null) return { already: true };
    const exited = new Promise((r) => child.once('exit', (code, sig) => r({ code, sig })));
    const t0 = Date.now();
    try {
      process.kill(child.pid, signal);
    } catch {
      /* it exited meanwhile */
    }
    let res = await Promise.race([exited, sleep(30_000).then(() => null)]);
    if (!res) {
      try {
        process.kill(child.pid, 'SIGKILL');
      } catch {
        /* it exited meanwhile */
      }
      res = await exited;
      res.killed = true;
    }
    res.ms = Date.now() - t0;
    return res;
  }

  // --- helpers over Element and the homeserver ---

  async open(room) {
    if (this.openRoomId === room) return;
    await ui.openRoom(this.page, this.web.url, room);
    this.openRoomId = room;
  }

  async known(room) {
    return new Set((await this.op.events(room)).map((e) => e.event_id));
  }

  async sendAndFind(room, text) {
    await this.open(room);
    const known = await this.known(room);
    await ui.send(this.page, text);
    const sent = await poll(async () => ev.newOwnMessage(await this.op.events(room), this.opId, text, known), 30_000);
    if (!sent) throw new Error(`the message "${text}" did not reach the homeserver`);
    return sent;
  }

  // settle waits until the bot has posted nothing new in either room for
  // QUIET_MS (at most REPLY_MS), so a late message from one step's turn is not
  // taken for the next step's reply.
  async settle() {
    const count = async () => {
      let n = 0;
      for (const room of [this.dm, this.meeting]) {
        n += (await this.op.events(room)).filter((e) => e.sender === this.botId && e.type === 'm.room.message').length;
      }
      return n;
    };
    let last = await count();
    let since = Date.now();
    const end = Date.now() + REPLY_MS;
    while (Date.now() < end && Date.now() - since < QUIET_MS) {
      await sleep(2_000);
      const n = await count();
      if (n !== last) {
        last = n;
        since = Date.now();
      }
    }
  }

  async replyAfter(room, eventId, ms = REPLY_MS, match = () => true) {
    return poll(async () => ev.agentRepliesAfter(await this.op.events(room), this.botId, eventId).find(match), ms);
  }

  async shoot(n, suffix = '') {
    const file = `step-${n}${suffix}.png`;
    await this.page.waitForTimeout(1_500);
    await ui.screenshot(this.page, join(REPORT_DIR, file), this.shotTerms);
    return file;
  }

  // --- the nine steps ---

  async step1() {
    const text = `Remember the word ${this.word}. Then say hi.`;
    const sent = await this.sendAndFind(this.dm, text);
    this.step1Msg = sent;
    const reply = await this.replyAfter(this.dm, sent.event_id);
    return {
      verdict: reply ? 'PASS' : 'FAIL',
      assertion: `an agent reply in the DM after the step-1 message ${sent.event_id}${reply ? '' : ` (none within ${REPLY_MS / 1000} s)`}`,
      event: describe(reply),
      room: this.dm,
    };
  }

  async step2() {
    const sent = await this.sendAndFind(this.meeting, `@${this.botName} what word did I ask you to remember?`);
    const reply = await this.replyAfter(this.meeting, sent.event_id, REPLY_MS, (e) => ev.containsWord(e.content.body, this.word));
    const any = reply || ev.agentRepliesAfter(await this.op.events(this.meeting), this.botId, sent.event_id)[0];
    return {
      verdict: reply ? 'PASS' : 'FAIL',
      assertion: `an agent reply in the meeting room containing the step-1 word "${this.word}"`,
      event: describe(any),
      notes: reply ? [] : [any ? 'the reply does not contain the word' : `no reply within ${REPLY_MS / 1000} s`],
      room: this.meeting,
    };
  }

  async step3() {
    this.step3Text = '@room say ok if you can read this';
    const sent = await this.sendAndFind(this.meeting, this.step3Text);
    this.step3Msg = sent;
    const reply = await this.replyAfter(this.meeting, sent.event_id);
    return {
      verdict: reply ? 'PASS' : 'FAIL',
      assertion: `an agent reply in the meeting room after the @room message ${sent.event_id}`,
      event: describe(reply),
      room: this.meeting,
    };
  }

  async step4() {
    if (!this.step3Msg) throw new Error('step 3 sent no message to edit');
    await this.open(this.meeting);
    const known = await this.known(this.meeting);
    await ui.editLast(this.page, '@room say okay if you can read this');
    const edit = await poll(
      async () => ev.editOf(await this.op.events(this.meeting), this.opId, this.step3Msg.event_id, known),
      30_000,
    );
    if (!edit) throw new Error('no m.replace event for the step-3 message reached the homeserver');
    const reply = await this.replyAfter(this.meeting, edit.event_id);
    return {
      verdict: reply ? 'PASS' : 'FAIL',
      assertion: `the agent's reply following the m.replace event ${edit.event_id}`,
      event: describe(reply),
      room: this.meeting,
    };
  }

  async step5() {
    const find = async () => {
      for (const room of [this.meeting, this.dm]) {
        const s = ev.latestSuggestion(await this.op.events(room), this.botId);
        if (s) return { room, s };
      }
      return undefined;
    };
    // Claude does not offer a suggestion after every turn: if none has come,
    // send up to two task-like follow-ups, each after the previous turn is
    // over, waiting for a suggestion after each
    const notes = [];
    let turn = 1;
    let found = await poll(find, 60_000);
    for (const text of followUps(this.botName, this.word)) {
      if (found) break;
      turn++;
      await this.settle();
      const sent = await this.sendAndFind(this.meeting, text);
      const reply = await this.replyAfter(this.meeting, sent.event_id);
      notes.push(`follow-up ${turn - 1}: ${sent.event_id}${reply ? '' : ` (no reply within ${REPLY_MS / 1000} s)`}`);
      found = await poll(find, 60_000);
    }
    // the follow-up's turn is over before the reaction starts a new one
    if (found && turn > 1) await this.settle();
    if (!found) {
      return {
        verdict: 'FAIL',
        assertion: `a 💡 suggestion from the bridge to react to (${suggestionTurns(turn, false)}; prompt_suggestions on?)`,
        notes,
        event: 'none',
        room: this.meeting,
      };
    }
    const { room, s } = found;
    await this.open(room);
    let known = await this.known(room);
    await ui.react(this.page, s.event_id, '👍');
    const r1 = await poll(async () => ev.reactionOf(await this.op.events(room), this.opId, s.event_id, known), 30_000);
    if (!r1) throw new Error('the first reaction did not reach the homeserver');
    const reply = await this.replyAfter(room, r1.event_id);
    const shotFirst = await this.shoot(5, 'a');
    known = await this.known(room);
    await ui.react(this.page, s.event_id, '🎉');
    const r2 = await poll(async () => ev.reactionOf(await this.op.events(room), this.opId, s.event_id, known), 30_000);
    if (!r2) throw new Error('the second reaction did not reach the homeserver');
    await sleep(SILENCE_MS);
    const events = await this.op.events(room);
    const edits = ev.suggestionSentEdits(events, this.botId, s.event_id);
    const afterFirst = ev.agentRepliesAfter(events, this.botId, r1.event_id);
    const afterSecond = ev.agentRepliesAfter(events, this.botId, r2.event_id);
    const pass = edits.length === 1 && afterFirst.length === 1 && afterSecond.length === 0;
    return {
      verdict: pass ? 'PASS' : 'FAIL',
      assertion:
        `exactly one m.notice edited to "💬 you sent:" (found ${edits.length}), exactly one agent reply after the first ` +
        `reaction (found ${afterFirst.length}) and none after the second (found ${afterSecond.length}, ${SILENCE_MS / 1000} s); ` +
        `${suggestionTurns(turn, true)}`,
      event: `${describe(edits[0])}; reply ${describe(reply)}`,
      notes: [...notes, `suggestion ${describe(s)}`, `reactions ${r1.event_id} then ${r2.event_id}`],
      room,
      shots: [shotFirst],
    };
  }

  async step6() {
    const sent = await this.sendAndFind(this.dm, `/rename ${this.newName}`);
    const member = await poll(
      async () => ev.displayNameEvent(await this.op.events(this.dm), this.botId, this.newName, sent.event_id),
      60_000,
    );
    // the agent acknowledges its new name; wait for it so the turn is over
    // before the next step
    const ack = await this.replyAfter(this.dm, sent.event_id);
    return {
      verdict: member ? 'PASS' : 'FAIL',
      assertion: `the bot's m.room.member displayname event with the new name "${this.newName}"`,
      event: describe(member),
      notes: [`agent acknowledgement: ${describe(ack)}`],
      room: this.dm,
    };
  }

  async step7() {
    if (!this.cfg.fork_command) {
      return {
        verdict: 'SKIPPED',
        assertion: 'not configured: the run config sets no fork_command, so /fork was not sent',
        event: 'none',
        room: this.dm,
      };
    }
    const sent = await this.sendAndFind(this.dm, `/fork ${this.forkName}`);
    const filter = { room: { timeline: { limit: 0 }, state: { types: [] }, ephemeral: { types: [] } }, presence: { types: [] } };
    const invite = await poll(async () => {
      const r = await this.op.sync(null, 0, filter);
      for (const [roomId, room] of Object.entries(r.rooms?.invite || {})) {
        const e = (room.invite_state?.events || []).find(
          (x) => x.type === 'm.room.member' && x.state_key === this.opId && x.content?.membership === 'invite' && localpart(x.sender) === `@${this.forkName}`,
        );
        if (e) return { roomId, sender: e.sender };
      }
      return undefined;
    }, 300_000, 5_000);
    if (!invite) {
      return {
        verdict: 'FAIL',
        assertion: `an invitation from the new account @${this.forkName} (none within 300 s of ${sent.event_id})`,
        event: 'none',
        room: this.dm,
      };
    }
    this.forkId = invite.sender;
    await this.op.join(invite.roomId);
    this.forkRoom = invite.roomId;
    const ask = await this.sendAndFind(invite.roomId, 'what word did I ask you to remember?');
    const reply = await poll(
      async () =>
        ev.after(await this.op.events(invite.roomId), ask.event_id).find(
          (e) => e.sender === this.forkId && ev.isAgentReply(e, this.forkId) && ev.containsWord(e.content.body, this.word),
        ),
      REPLY_MS,
    );
    return {
      verdict: reply ? 'PASS' : 'FAIL',
      assertion: `an invitation from the new account @${this.forkName} and its reply containing the step-1 word "${this.word}"`,
      event: describe(reply),
      notes: [`invited to its direct room by ${localpart(invite.sender)}`],
      room: invite.roomId,
    };
  }

  async step8() {
    if (!this.cfg.fork_command) {
      return {
        verdict: 'SKIPPED',
        assertion: 'skipped with step 7: the run config sets no fork_command, so there is no second account to address',
        event: 'none',
        room: this.meeting,
      };
    }
    if (!this.forkId) throw new Error("step 7's account is missing");
    await this.op.invite(this.meeting, this.forkId);
    const joined = await poll(async () => (await this.op.membership(this.meeting, this.forkId)) === 'join', 90_000);
    if (!joined) throw new Error(`@${this.forkName} did not join the meeting room within 90 s`);
    const sent = await this.sendAndFind(this.meeting, `@${this.forkName} just you: say hi`);
    await sleep(SILENCE_MS);
    const events = await this.op.events(this.meeting);
    const fromBot = ev.messagesFromAfter(events, this.botId, sent.event_id);
    const fromFork = ev.messagesFromAfter(events, this.forkId, sent.event_id);
    return {
      verdict: fromBot.length === 0 ? 'PASS' : 'FAIL',
      assertion: `no message from ${this.botName} in the meeting room within ${SILENCE_MS / 1000} s of ${sent.event_id}, addressed to @${this.forkName} alone (found ${fromBot.length})`,
      event: fromBot.length ? describe(fromBot[0]) : describe(sent),
      notes: [`@${this.forkName} answered: ${describe(fromFork[0])}`],
      room: this.meeting,
    };
  }

  async step9() {
    // the earlier turns are over: no reply is pending in the DM
    const filter = {
      presence: { types: [] },
      account_data: { types: [] },
      room: { rooms: [this.dm], timeline: { limit: 0 }, state: { types: [] }, account_data: { types: [] }, ephemeral: { types: ['m.typing'] } },
    };
    let since = (await this.op.sync(null, 0, filter)).next_batch;
    let typing = false;
    let stop = false;
    const watcher = (async () => {
      while (!stop) {
        const r = await this.op.sync(since, 5_000, filter).catch(() => null);
        if (!r) {
          await sleep(1_000);
          continue;
        }
        since = r.next_batch;
        for (const e of r.rooms?.join?.[this.dm]?.ephemeral?.events || []) {
          if (e.type === 'm.typing') typing = (e.content?.user_ids || []).includes(this.botId);
        }
      }
    })();
    try {
      typing = false;
      const t0 = Date.now();
      const sent = await this.sendAndFind(this.dm, 'Write a 300-word story about a pelican.');
      const ready = await poll(async () => {
        const n = ev.agentRepliesAfter(await this.op.events(this.dm), this.botId, sent.event_id).length;
        if (n > 0) return 'replied';
        return typing ? 'typing' : undefined;
      }, REPLY_MS, 300);
      if (ready !== 'typing') {
        return {
          verdict: 'FAIL',
          assertion: ready === 'replied'
            ? 'the agent replied before a typing notice was seen, so SIGTERM could not be sent mid-turn'
            : `no typing notice for the step-9 message within ${REPLY_MS / 1000} s`,
          event: describe(sent),
          room: this.dm,
        };
      }
      const typingAfter = ((Date.now() - t0) / 1000).toFixed(1);
      const stopped = await this.stopBridge('SIGTERM');
      // a reply can land between the last read and the signal; then the step
      // did not test a restart mid-turn
      const early = ev.agentRepliesAfter(await this.op.events(this.dm), this.botId, sent.event_id);
      if (early.length) {
        this.startBridge();
        return {
          verdict: 'FAIL',
          assertion: 'a reply to the step-9 message landed before SIGTERM took effect, so the restart was not tested mid-turn',
          event: describe(early[0]),
          room: this.dm,
        };
      }
      this.startBridge();
      const started = Date.now();
      let replies = [];
      await poll(async () => {
        replies = ev.agentRepliesAfter(await this.op.events(this.dm), this.botId, sent.event_id);
        return replies.length >= 2 || Date.now() - started >= RESTART_WINDOW_MS;
      }, RESTART_WINDOW_MS + 5_000);
      return {
        verdict: replies.length === 1 ? 'PASS' : 'FAIL',
        assertion:
          `SIGTERM sent while ${this.botName} was typing for the step-9 message and before any reply to it; exactly one ` +
          `agent reply to it within ${RESTART_WINDOW_MS / 1000} s of the start (found ${replies.length})`,
        event: replies.length ? replies.map(describe).join('; ') : `none after ${describe(sent)}`,
        notes: [
          `typing seen ${typingAfter} s after sending; bridge exited ${(stopped.ms / 1000).toFixed(1)} s after SIGTERM ` +
            `(code ${stopped.code}, signal ${stopped.sig}${stopped.killed ? ', needed SIGKILL' : ''}); started again (pid ${this.bridge.pid})`,
        ],
        room: this.dm,
      };
    } finally {
      stop = true;
      await watcher;
    }
  }

  async runSteps() {
    const fns = [this.step1, this.step2, this.step3, this.step4, this.step5, this.step6, this.step7, this.step8, this.step9];
    for (let i = 0; i < fns.length; i++) {
      if (this.aborting) return;
      const n = i + 1;
      let r;
      try {
        await this.settle();
        r = await fns[i].call(this);
      } catch (e) {
        r = { verdict: 'FAIL', assertion: `error: ${e.message}`, event: 'none' };
      }
      const shots = [...(r.shots || [])];
      try {
        if (r.room) await this.open(r.room);
        shots.push(await this.shoot(n));
      } catch (e) {
        (r.notes ||= []).push(`screenshot failed: ${e.message}`);
      }
      this.steps.push({ n, title: STEP_TITLES[i], ...r, shots });
      this.log(`step ${n}: ${r.verdict}: ${r.assertion}`);
    }
  }

  // --- cleanup, on every path ---

  async cleanup() {
    if (this.cleaned) return;
    this.cleaned = true;
    await this.browser?.close().catch(() => {});
    const stopped = await this.stopBridge('SIGTERM').catch((e) => ({ error: e.message }));
    if (this.bridge) this.cleanupLines.push(`bridge stopped${stopped.error ? `: ${stopped.error}` : ''}`);
    await this.web?.close().catch(() => {});
    for (const a of [...this.accounts].reverse()) {
      try {
        // registered but no session kept (the reply was lost): log in to deactivate
        if (!a.token) a.token = (await login(this.hs, a.name, a.password).catch(() => ({}))).access_token;
        if (a.token) await deactivate(this.hs, a.token, a.name, a.password);
        const s = await loginStatus(this.hs, a.name, a.password);
        if (s.errcode === 'M_FORBIDDEN' && !a.token) {
          this.cleanupLines.push(`${a.name}: never registered`);
          continue;
        }
        const gone = s.errcode === 'M_USER_DEACTIVATED' || (s.status === 403 && s.errcode !== 'M_FORBIDDEN');
        this.cleanupLines.push(`${a.name} deactivated: login now HTTP ${s.status} ${s.errcode}${gone ? '' : ' (NOT deactivated)'}`);
        if (!gone) this.cleanupFailed = true;
      } catch (e) {
        this.cleanupLines.push(`${a.name}: deactivation failed: ${e.message}`);
        this.cleanupFailed = true;
      }
    }
    if (this.forkId) {
      this.cleanupLines.push(`@${this.forkName} (made by fork_command) is still active: its account and process are fork_command's to stop`);
    }
    // a step still running when a signal came may have started the bridge again
    await this.stopBridge('SIGTERM').catch(() => {});
    // the agent's Claude history for the temporary work folder
    if (this.workDir) {
      const claudeDir = this.cfg.agent?.options?.env?.CLAUDE_CONFIG_DIR || process.env.CLAUDE_CONFIG_DIR || join(homedir(), '.claude');
      const hist = join(claudeDir, 'projects', this.workDir.replace(/[^A-Za-z0-9]/g, '-'));
      if (hist.includes('cc-live-matrix') && existsSync(hist)) {
        rmSync(hist, { recursive: true, force: true });
        this.cleanupLines.push("removed the agent's Claude history for the temporary work folder");
      }
    }
    for (const l of this.cleanupLines) this.log(`cleanup: ${l}`);
  }

  writeReport(fatal) {
    for (let n = this.steps.length + 1; n <= STEP_TITLES.length; n++) {
      this.steps.push({ n, title: STEP_TITLES[n - 1], verdict: 'FAIL', assertion: `not run: ${fatal || 'the run stopped'}`, event: 'none', shots: [] });
    }
    let commit = '';
    try {
      commit = execFileSync('git', ['-C', this.root, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
      const dirty = execFileSync('git', ['-C', this.root, 'status', '--porcelain', '--untracked-files=no'], { encoding: 'utf8' }).trim();
      if (dirty) commit += ' (with local changes)';
    } catch {
      commit = 'unknown';
    }
    const meta = {
      'Bridge built from': commit,
      'Element Web': `${el.ELEMENT_VERSION} (sha256 checked)`,
      Date: new Date().toISOString(),
      Operator: `@${this.opName} (throwaway)`,
      Bridge: `@${this.botName} (throwaway)`,
      fork_command: this.cfg.fork_command ? 'set' : 'not set',
      'Step-1 word': this.word,
      Cleanup: this.cleanupLines.join('; ') || 'none',
      Note: 'server names are shown as <server>, in text and screenshots',
    };
    if (fatal) meta['Run error'] = fatal;
    writeReport(REPORT_DIR, this.steps, meta, this.redact);
    // the bridge's log, redacted, next to the report
    try {
      writeFileSync(join(REPORT_DIR, 'bridge.log'), this.redact(readFileSync(this.bridgeLog, 'utf8')));
    } catch {
      /* no log */
    }
  }
}

async function main() {
  const { values } = parseArgs({ options: { tmp: { type: 'string' }, bin: { type: 'string' }, root: { type: 'string' } } });
  if (!values.tmp || !values.bin || !values.root) throw new Error('usage: harness.mjs --tmp <dir> --bin <cc-connect> --root <repo>');
  const { cfg, groupReadable } = loadConfig(process.env.LIVE_MATRIX_CONFIG);
  if (groupReadable) console.log('warning: the run config is readable by others; chmod 600 it');
  rmSync(REPORT_DIR, { recursive: true, force: true });
  mkdirSync(REPORT_DIR, { recursive: true });

  const run = new Run({ tmp: resolve(values.tmp), bin: resolve(values.bin), root: resolve(values.root), cfg });
  const finish = async (fatal) => {
    await run.cleanup();
    run.writeReport(fatal);
    const failed = run.steps.some((s) => s.verdict === 'FAIL') || run.cleanupFailed;
    console.log(`report: ${join('test', 'live-matrix', 'report', 'index.html')}`);
    return failed ? 1 : 0;
  };
  let stopping = false;
  const onSignal = async (sig) => {
    if (stopping) return;
    stopping = true;
    run.aborting = true;
    process.exit(await finish(`interrupted by ${sig}`).then(() => 1));
  };
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);
  const watchdog = setTimeout(() => onSignal('the watchdog'), WATCHDOG_MS);

  let fatal = '';
  try {
    await run.setup();
    await run.runSteps();
  } catch (e) {
    fatal = run.redact(e.message);
    console.log(`error: ${fatal}`);
  }
  clearTimeout(watchdog);
  if (stopping) return new Promise(() => {}); // the signal handler exits
  return finish(fatal);
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main().then(
    (code) => process.exit(code),
    (e) => {
      console.log(`error: ${e.message}`);
      process.exit(1);
    },
  );
}
