// Element Web driven as the operator. Each helper does what a person would do
// in the app; the harness checks the outcome on the homeserver afterwards.

const COMPOSER = '.mx_SendMessageComposer .mx_BasicMessageComposer_input';

// dismiss closes the prompts Element shows a new session (toasts, dialogs).
export async function dismiss(page) {
  for (const name of ['Dismiss', 'Not now', 'Later', 'Ok']) {
    const buttons = page.getByRole('button', { name, exact: true });
    const n = await buttons.count().catch(() => 0);
    for (let i = 0; i < n; i++) {
      await buttons.nth(i).click({ timeout: 2_000 }).catch(() => {});
    }
  }
}

export async function login(page, baseUrl, username, password) {
  await page.goto(`${baseUrl}/#/login`);
  await page.locator('#mx_LoginForm_username').fill(username, { timeout: 60_000 });
  await page.locator('#mx_LoginForm_password').fill(password);
  await page.locator('#mx_LoginForm_password').press('Enter');
  await page.locator('.mx_MatrixChat, .mx_LeftPanel').first().waitFor({ timeout: 90_000 });
  await page.waitForTimeout(3_000);
  await dismiss(page);
}

export async function openRoom(page, baseUrl, roomId) {
  await page.goto(`${baseUrl}/#/room/${encodeURIComponent(roomId)}`);
  await page.locator(COMPOSER).waitFor({ timeout: 60_000 });
  await dismiss(page);
}

async function closeAutocomplete(page) {
  if (await page.locator('.mx_Autocomplete').isVisible().catch(() => false)) {
    await page.keyboard.press('Escape');
  }
}

// send types text in the composer and sends it. A slash command Element does
// not know is sent as a message through its "Send as message" button.
export async function send(page, text) {
  const box = page.locator(COMPOSER);
  await box.click();
  await page.keyboard.type(text, { delay: 15 });
  await closeAutocomplete(page);
  await page.keyboard.press('Enter');
  if (text.startsWith('/')) {
    const asMessage = page.getByRole('button', { name: 'Send as message' });
    await asMessage.click({ timeout: 10_000 }).catch(() => {});
  }
}

// editLast edits the operator's last message in the open room to newText.
export async function editLast(page, newText) {
  await page.locator(COMPOSER).click();
  await page.keyboard.press('ArrowUp');
  const editor = page.locator('.mx_EditMessageComposer .mx_BasicMessageComposer_input');
  await editor.waitFor({ timeout: 15_000 });
  await editor.click();
  await page.keyboard.press('ControlOrMeta+A');
  await page.keyboard.press('Backspace');
  await page.keyboard.type(newText, { delay: 15 });
  await closeAutocomplete(page);
  await page.keyboard.press('Enter');
}

// react adds the emoji (one of Element's quick reactions) to an event.
export async function react(page, eventId, emoji) {
  const tile = page.locator(`[data-event-id="${eventId}"]`).first();
  await tile.scrollIntoViewIfNeeded({ timeout: 30_000 });
  await tile.hover();
  // the hover action bar's React button (a reaction row has its own)
  const bar = tile.locator('.mx_MessageActionBar');
  const button = (await bar.count()) ? bar.getByRole('button', { name: 'React' }) : tile.getByRole('button', { name: 'React' });
  await button.first().click({ timeout: 10_000 });
  const quick = page.getByRole('toolbar', { name: 'Quick Reactions' });
  await quick.waitFor({ timeout: 10_000 });
  await quick.getByRole('checkbox').filter({ hasText: emoji }).first().click({ timeout: 10_000 });
  if (await quick.isVisible().catch(() => false)) await page.keyboard.press('Escape');
}

// screenshot hides private names in the page's text before the shot.
export async function screenshot(page, path, terms) {
  await dismiss(page);
  await page.evaluate((pairs) => {
    const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    for (let n = walk.nextNode(); n; n = walk.nextNode()) {
      let t = n.nodeValue;
      for (const [term, ph] of pairs) t = t.split(term).join(ph);
      if (t !== n.nodeValue) n.nodeValue = t;
    }
    for (const el of document.querySelectorAll('[title], [aria-label]')) {
      for (const attr of ['title', 'aria-label']) {
        let v = el.getAttribute(attr);
        if (!v) continue;
        for (const [term, ph] of pairs) v = v.split(term).join(ph);
        el.setAttribute(attr, v);
      }
    }
  }, terms).catch(() => {});
  await page.screenshot({ path, fullPage: false });
}
