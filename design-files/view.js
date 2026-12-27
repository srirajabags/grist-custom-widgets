// View only: the row's design files as pictures, one at a time, filling the box.
import { PROXY, api, el, size, watchRow } from './common.js?v=3';

const app = document.getElementById('app');
const PICTURE = /\.(tiff?|psd|pdf)$/i;
let row = null;
let files = [];
let at = 0;
let asked = 0; // late answers for an old row or file are dropped
const pictures = new Map(); // file id -> promise of a picture address, for this row
const keyOf = (r) => r && `${r.table}/${r.rowId}`;

const img = el('img', { alt: '' });
const note = el('div', { class: 'note', role: 'status' });
const back = el('button', { class: 'go back', 'aria-label': 'Previous file', onclick: () => move(-1) }, '‹');
const next = el('button', { class: 'go next', 'aria-label': 'Next file', onclick: () => move(1) }, '›');
const name = el('span', { class: 'name' });
const count = el('span', { class: 'count' });
const download = el('button', { onclick: save }, 'Download');
const bar = el('div', { class: 'bar' }, name, count, download);
app.append(el('div', { class: 'stage' }, img, note, back, next), bar);
app.tabIndex = -1;

// Grist keeps a widget at least 300 px wide and hides what doesn't fit its box,
// so fit the part that can be seen.
const probe = el('div', { class: 'probe' });
document.body.append(probe);
new IntersectionObserver((seen) => {
  const { width } = seen.at(-1).intersectionRect;
  if (width) app.style.width = width < innerWidth - 1 ? `${width}px` : '';
}, { threshold: Array.from({ length: 101 }, (_, i) => i / 100) }).observe(probe);

document.addEventListener('keydown', (e) => {
  if (e.key === 'ArrowLeft') move(-1);
  if (e.key === 'ArrowRight') move(1);
});

function say(text, { bad, kind } = {}) {
  img.hidden = true;
  note.hidden = false;
  note.className = bad ? 'note bad' : 'note';
  note.replaceChildren(...(kind ? [el('span', { class: 'kind' }, kind)] : []), text);
}

function clear() {
  for (const p of pictures.values()) p.then((url) => URL.revokeObjectURL(url), () => {});
  pictures.clear();
  files = [];
  at = 0;
  bar.hidden = back.hidden = next.hidden = true;
}

function picture(file) {
  if (!pictures.has(file.id)) {
    const p = api('preview', { ...row, fileId: file.id }, { raw: true }).then(async (res) => URL.createObjectURL(await res.blob()));
    p.catch(() => pictures.delete(file.id)); // so coming back to it tries again
    pictures.set(file.id, p);
  }
  return pictures.get(file.id);
}

function move(by) {
  if (files.length < 2) return;
  at = (at + by + files.length) % files.length;
  show();
}

async function show() {
  const now = ++asked;
  const file = files[at];
  const kind = (file.name.match(/\.(\w+)$/)?.[1] || 'file').toUpperCase();
  bar.hidden = false;
  back.hidden = next.hidden = files.length < 2;
  name.textContent = name.title = file.name;
  count.replaceChildren(files.length > 1 ? `${at + 1} of ${files.length}` : '', el('span', { class: 'size' }, `${files.length > 1 ? ' · ' : ''}${size(file.size)}`));
  download.hidden = !file.ready;
  if (!file.ready) return say(file.uploading ? 'Still uploading.' : 'This upload did not finish.', { kind });
  if (!PICTURE.test(file.name)) return say('No picture for this type of file. Download it to open it.', { kind });
  say('Loading the picture…');
  try {
    const url = await picture(file);
    if (now !== asked) return;
    img.src = url;
    img.alt = `Picture of ${file.name}`;
    await img.decode();
    if (now !== asked) return;
    note.hidden = true;
    img.hidden = false;
    if (files.length > 1) { // have the next one ready
      const after = files[(at + 1) % files.length];
      if (after.ready && PICTURE.test(after.name)) picture(after).catch(() => {});
    }
  } catch (e) {
    if (now === asked) say(e.offline || e.status === 401 ? e.message : 'No picture for this file. Download it to open it.', { kind, bad: !!e.offline });
  }
}

async function save() {
  const file = files[at];
  const r = row;
  download.disabled = true;
  download.textContent = 'Getting it…';
  let said = 'Download';
  try {
    const { path } = await api('download-link', { ...r, fileId: file.id });
    const a = el('a', { href: PROXY + path, download: file.name });
    document.body.append(a);
    a.click();
    a.remove();
    said = '✓ Started';
  } catch (e) {
    if (r === row || keyOf(r) === keyOf(row)) say(e.message, { bad: true });
  }
  download.textContent = said;
  setTimeout(() => { download.textContent = 'Download'; download.disabled = false; }, 1500);
}

clear();
say('Select a row to see its design files.');
watchRow(async (r) => {
  const moved = keyOf(r) !== keyOf(row);
  row = r;
  const now = ++asked;
  if (moved || !r) {
    clear();
    say(r ? 'Loading…' : 'Select a row to see its design files.');
  }
  if (!r) return;
  try {
    const answer = await api('list', r);
    if (now !== asked) return;
    const seeing = files[at]?.id;
    files = answer.files;
    at = Math.max(0, files.findIndex((f) => f.id === seeing));
    if (files.length) return show();
    clear();
    say('No design files on this row yet.');
  } catch (e) {
    if (now !== asked) return;
    clear();
    say(e.message, { bad: true });
  }
});
