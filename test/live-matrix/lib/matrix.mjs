// Minimal Matrix client-server API calls for the live check. Secrets (passwords,
// access tokens, the registration token) are passed in memory only and never
// appear in an error message.

import { readFileSync } from 'node:fs';

export class MatrixError extends Error {
  constructor(what, status, errcode) {
    super(`${what}: HTTP ${status}${errcode ? ` ${errcode}` : ''}`);
    this.status = status;
    this.errcode = errcode || '';
  }
}

// call makes one request; a 429 is retried after the server's retry_after_ms
// (at most 5 times, at most 60 s each).
async function call(hs, method, path, opts = {}) {
  for (let i = 0; ; i++) {
    const r = await callOnce(hs, method, path, opts);
    if (r.status !== 429 || i >= 5) return r;
    const wait = Math.min(Number(r.json.retry_after_ms) || 5_000, 60_000);
    await new Promise((res) => setTimeout(res, wait));
  }
}

async function callOnce(hs, method, path, { token, body, what } = {}) {
  const headers = { 'Content-Type': 'application/json' };
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(hs.replace(/\/+$/, '') + path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(90_000),
  });
  const text = await res.text();
  let json = {};
  try {
    json = text ? JSON.parse(text) : {};
  } catch {
    json = {};
  }
  return { status: res.status, json, what: what || `${method} ${path.split('?')[0]}` };
}

function ok(r) {
  if (r.status >= 200 && r.status < 300) return r.json;
  throw new MatrixError(r.what, r.status, r.json.errcode);
}

const q = encodeURIComponent;

// register creates an account through the normal registration API, completing
// the registration-token stage with the token read in place from tokenFile. It
// resolves to the new session ({ access_token, user_id, device_id }), so no
// separate login is needed.
export async function register(hs, username, password, tokenFile, deviceId) {
  const body = { username, password, ...(deviceId ? { device_id: deviceId } : {}) };
  for (let i = 0; i < 4; i++) {
    const r = await call(hs, 'POST', '/_matrix/client/v3/register', { body, what: `register ${username}` });
    if (r.status === 200) return r.json;
    if (r.status !== 401) ok(r);
    const stages = (r.json.flows || []).flatMap((f) => f.stages || []);
    const done = r.json.completed || [];
    const auth = { session: r.json.session };
    if (stages.includes('m.login.registration_token') && !done.includes('m.login.registration_token')) {
      auth.type = 'm.login.registration_token';
      auth.token = readFileSync(tokenFile, 'utf8').trim();
    } else {
      auth.type = 'm.login.dummy';
    }
    body.auth = auth;
  }
  throw new MatrixError(`register ${username}`, 401, 'stages not completed');
}

export async function login(hs, username, password, deviceId) {
  const r = await call(hs, 'POST', '/_matrix/client/v3/login', {
    what: `login ${username}`,
    body: {
      type: 'm.login.password',
      identifier: { type: 'm.id.user', user: username },
      password,
      ...(deviceId ? { device_id: deviceId } : {}),
    },
  });
  return ok(r);
}

// loginStatus returns the HTTP status and errcode of a login attempt, for the
// check that a deactivated account can no longer log in.
export async function loginStatus(hs, username, password) {
  const r = await call(hs, 'POST', '/_matrix/client/v3/login', {
    body: { type: 'm.login.password', identifier: { type: 'm.id.user', user: username }, password },
  });
  return { status: r.status, errcode: r.json.errcode || '' };
}

export async function deactivate(hs, token, username, password) {
  const path = '/_matrix/client/v3/account/deactivate';
  let r = await call(hs, 'POST', path, { token, body: { erase: true }, what: `deactivate ${username}` });
  if (r.status === 401) {
    r = await call(hs, 'POST', path, {
      token,
      what: `deactivate ${username}`,
      body: {
        erase: true,
        auth: {
          type: 'm.login.password',
          identifier: { type: 'm.id.user', user: username },
          password,
          session: r.json.session,
        },
      },
    });
  }
  ok(r);
}

export class Client {
  constructor(hs, token, userId) {
    this.hs = hs;
    this.token = token;
    this.userId = userId;
  }

  req(method, path, body) {
    return call(this.hs, method, path, { token: this.token, body }).then(ok);
  }

  setDisplayName(name) {
    return this.req('PUT', `/_matrix/client/v3/profile/${q(this.userId)}/displayname`, { displayname: name });
  }

  async createRoom(opts) {
    return (await this.req('POST', '/_matrix/client/v3/createRoom', opts)).room_id;
  }

  async markDirect(roomId, otherUser) {
    const path = `/_matrix/client/v3/user/${q(this.userId)}/account_data/m.direct`;
    let direct = {};
    try {
      direct = await this.req('GET', path);
    } catch {
      direct = {};
    }
    direct[otherUser] = [...new Set([...(direct[otherUser] || []), roomId])];
    await this.req('PUT', path, direct);
  }

  invite(roomId, userId) {
    return this.req('POST', `/_matrix/client/v3/rooms/${q(roomId)}/invite`, { user_id: userId });
  }

  join(roomId) {
    return this.req('POST', `/_matrix/client/v3/join/${q(roomId)}`, {});
  }

  async membership(roomId, userId) {
    try {
      const m = await this.req('GET', `/_matrix/client/v3/rooms/${q(roomId)}/state/m.room.member/${q(userId)}`);
      return m.membership || '';
    } catch {
      return '';
    }
  }

  // events returns the room's timeline, oldest first (up to max events).
  async events(roomId, max = 1000) {
    const out = [];
    let from = '';
    while (out.length < max) {
      const qs = `dir=b&limit=200${from ? `&from=${q(from)}` : ''}`;
      const page = await this.req('GET', `/_matrix/client/v3/rooms/${q(roomId)}/messages?${qs}`);
      out.push(...(page.chunk || []));
      if (!page.end || !page.chunk || page.chunk.length === 0) break;
      from = page.end;
    }
    return out.reverse();
  }

  sync(since, timeoutMs, filter) {
    const qs = [`timeout=${timeoutMs}`, `filter=${q(JSON.stringify(filter))}`];
    if (since) qs.push(`since=${q(since)}`);
    return this.req('GET', `/_matrix/client/v3/sync?${qs.join('&')}`);
  }
}
