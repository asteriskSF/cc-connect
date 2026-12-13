// Element Web: one pinned release, checked by sha256 before use, unpacked into
// the run's temporary folder and served from localhost (a localhost page may
// talk to an http:// homeserver; a hosted Element on https refuses to).

import { createHash } from 'node:crypto';
import { createReadStream, existsSync, mkdirSync, renameSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import sirv from 'sirv';

export const ELEMENT_VERSION = 'v1.12.36';
export const ELEMENT_FILE = `element-${ELEMENT_VERSION}.tar.gz`;
export const ELEMENT_SHA256 = '505a513b5d7957ddec9d6a443b683ec0bf2cf550b9297f4efffb32bde770be48';
const ELEMENT_URL = `https://github.com/element-hq/element-web/releases/download/${ELEMENT_VERSION}/${ELEMENT_FILE}`;

export function sha256File(path) {
  return new Promise((resolve, reject) => {
    const h = createHash('sha256');
    createReadStream(path)
      .on('error', reject)
      .on('data', (d) => h.update(d))
      .on('end', () => resolve(h.digest('hex')));
  });
}

// verify throws an error naming the file when its sha256 is not the pinned one.
export async function verify(path, want = ELEMENT_SHA256) {
  const got = await sha256File(path);
  if (got !== want) {
    throw new Error(`sha256 mismatch for ${path.split('/').pop()}: got ${got}, want ${want}; delete the file to fetch it again`);
  }
}

// fetchElement downloads the release into cacheDir once; the cached copy is
// checked on every run.
export async function fetchElement(cacheDir) {
  mkdirSync(cacheDir, { recursive: true });
  const file = join(cacheDir, ELEMENT_FILE);
  if (!existsSync(file)) {
    const res = await fetch(ELEMENT_URL, { signal: AbortSignal.timeout(300_000) });
    if (!res.ok) throw new Error(`download ${ELEMENT_FILE}: HTTP ${res.status}`);
    const part = `${file}.part`;
    writeFileSync(part, Buffer.from(await res.arrayBuffer()));
    await verify(part);
    renameSync(part, file);
  }
  await verify(file);
  return file;
}

export function unpack(tarball, destDir) {
  mkdirSync(destDir, { recursive: true });
  execFileSync('tar', ['-xzf', tarball, '-C', destDir, '--strip-components=1', '--no-same-owner']);
}

export function writeElementConfig(dir, homeserver, serverName) {
  const config = {
    default_server_config: { 'm.homeserver': { base_url: homeserver, server_name: serverName } },
    disable_custom_urls: true,
    disable_guests: true,
    disable_3pid_login: true,
    brand: 'Element',
    default_theme: 'light',
    show_labs_settings: false,
    room_directory: { servers: [] },
    bug_report_endpoint_url: '',
    integrations_ui_url: '',
    integrations_rest_url: '',
    integrations_widgets_urls: [],
  };
  writeFileSync(join(dir, 'config.json'), JSON.stringify(config, null, 2));
}

// serve serves dir on 127.0.0.1 at a free port; it resolves to { url, close }.
export function serve(dir) {
  const handler = sirv(dir, { dev: true, single: false });
  const server = createServer((req, res) => handler(req, res, () => {
    res.statusCode = 404;
    res.end();
  }));
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({ url: `http://127.0.0.1:${port}`, close: () => new Promise((r) => server.close(() => r())) });
    });
  });
}
