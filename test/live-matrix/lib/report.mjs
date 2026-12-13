// The report: one HTML page with a section per step (verdict, assertion, the
// homeserver event that decided it, screenshots taken after the assertion).

import { writeFileSync } from 'node:fs';
import { join } from 'node:path';

const esc = (s) =>
  String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);

const COLORS = { PASS: '#1a7f37', FAIL: '#cf222e', SKIPPED: '#6e7781' };

// writeReport writes index.html into dir. steps: [{ n, title, verdict,
// assertion, event, notes[], shots[] }]; meta: { [label]: value }. Every text
// goes through redact first.
export function writeReport(dir, steps, meta, redact) {
  const failed = steps.filter((s) => s.verdict === 'FAIL').length;
  const rows = Object.entries(meta)
    .map(([k, v]) => `<tr><th>${esc(k)}</th><td>${esc(redact(v))}</td></tr>`)
    .join('');
  const summary = steps
    .map((s) => `<li><a href="#step-${s.n}">Step ${s.n}: ${esc(s.title)}</a> <b style="color:${COLORS[s.verdict]}">${s.verdict}</b></li>`)
    .join('');
  const sections = steps
    .map((s) => {
      const shots = (s.shots || []).map((f) => `<a href="${esc(f)}"><img src="${esc(f)}" alt="${esc(f)}"></a>`).join('');
      const notes = (s.notes || []).map((t) => `<li>${esc(redact(t))}</li>`).join('');
      return `<section id="step-${s.n}">
<h2>Step ${s.n}: ${esc(s.title)}</h2>
<p class="verdict" style="color:${COLORS[s.verdict]}">${s.verdict}</p>
<p><b>Assertion:</b> ${esc(redact(s.assertion))}</p>
<p><b>Event:</b> ${esc(redact(s.event || 'none'))}</p>
${notes ? `<ul>${notes}</ul>` : ''}
<div class="shots">${shots}</div>
</section>`;
    })
    .join('\n');
  const html = `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>Matrix live check</title>
<style>
body{font:15px/1.5 system-ui,sans-serif;max-width:1100px;margin:2em auto;padding:0 1em;color:#1f2328}
table{border-collapse:collapse}th,td{text-align:left;padding:2px 12px 2px 0;vertical-align:top}
section{border-top:1px solid #d0d7de;margin-top:1.5em}.verdict{font-weight:700;font-size:1.2em}
.shots img{max-width:100%;border:1px solid #d0d7de;margin:.5em 0}
</style></head><body>
<h1>Matrix live check: ${failed ? `<span style="color:${COLORS.FAIL}">${failed} step(s) failed</span>` : `<span style="color:${COLORS.PASS}">no step failed</span>`}</h1>
<table>${rows}</table>
<ol>${summary}</ol>
${sections}
</body></html>
`;
  writeFileSync(join(dir, 'index.html'), html);
}
