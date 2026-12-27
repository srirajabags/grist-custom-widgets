// One widget for a row's design files: upload, download, remove.
import { PROXY, api, el, size, watchRow } from './common.js?v=5';

const app = document.getElementById('app');
const TYPES = '.tif,.tiff,.rar,.zip,.7z,.tar,.psd,.pdf';
let row = null;
let busy = 0;
let queue = Promise.resolve(); // one file at a time

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const input = el('input', { type: 'file', multiple: true, accept: TYPES, id: 'pick', onchange: () => { add([...input.files]); input.value = ''; } });
const choose = el('button', { class: 'primary', onclick: () => input.click() }, 'Upload');
const drop = el('div', { class: 'drop' }, choose, input, el('span', {}, 'or drop files here'),
  el('div', { class: 'muted' }, 'TIFF, RAR, ZIP, 7Z, TAR, PSD or PDF, up to 1 GB each'));
const hint = el('div', { class: 'empty' }, 'Select a row to see its design files.');
const summary = el('div', { class: 'summary', role: 'status', hidden: true });
const list = el('div'); // uploads
const files = el('div'); // files already on the row
app.replaceChildren(hint, drop, summary, list, files);
drop.hidden = true;
const keyOf = (r) => r && `${r.table}/${r.rowId}`;
const jobs = new Set();
const mine = new Set(); // files this page is uploading: shown as uploads, not in the list

for (const type of ['dragenter', 'dragover', 'dragleave', 'drop']) {
  document.addEventListener(type, (e) => {
    e.preventDefault(); // a file dropped anywhere must never replace the page
    drop.classList.toggle('over', row !== null && (type === 'dragenter' || type === 'dragover'));
    if (type === 'drop' && row) add(e.dataTransfer.files);
  });
}
window.addEventListener('beforeunload', (e) => { if (busy) e.preventDefault(); });

watchRow((r) => {
  const moved = keyOf(r) !== keyOf(row);
  row = r;
  drop.hidden = !r;
  hint.hidden = !!r;
  if (moved) { scrollTo(0, 0); for (const j of [...jobs]) j.rowChanged(); }
  showFiles();
});

function add(chosen) {
  // The row is fixed now, so choosing another row later cannot move the file.
  // The newest choice goes on top, its files in upload order.
  const before = list.firstChild;
  for (const file of chosen) if (row) job({ ...row }, file, before);
}

// What the person sees, in order. `end` is where the bar stands once it is done.
const STEPS = [
  { key: 'pack', label: 'Make the file smaller, with nothing lost', end: 2 }, // TIFF only
  { key: 'access', label: 'Check the file type and your access', end: 3 },
  { key: 'send', label: 'Upload the file', end: 60 },
  { key: 'check', label: 'Check the file arrived correctly', end: 64 },
  { key: 'save', label: 'Save to WorkDrive', end: 94 },
  { key: 'tag', label: 'Add shop and order details', end: 97 },
  { key: 'link', label: 'Link the file in Grist', end: 98 },
  { key: 'picture', label: 'Save a preview picture', end: 100 }, // TIFF only
];
const isTiff = (file) => /\.tiff?$/i.test(file.name);
// The proxy's own step names
const PROXY_STEP = {
  'Checking the file': 'check',
  'Finding the shop\'s folder': 'save',
  'Saving to WorkDrive': 'save',
  'Adding the shop and order details': 'tag',
  'Saving the link in Grist': 'link',
  'Linking the copy already in WorkDrive': 'link',
  'Saving the preview picture': 'picture',
};
const left = (seconds) => seconds < 60 ? 'less than a minute left' : `about ${Math.ceil(seconds / 60)} min left`;

const tally = { total: 0, ok: 0, bad: 0 };
function showTally() {
  const { total, ok, bad } = tally;
  const open = total - ok - bad;
  summary.hidden = total < 2;
  summary.className = open ? 'summary' : bad ? 'summary bad' : 'summary ok';
  summary.textContent = [`${ok} of ${total} files uploaded`, bad && `${bad} failed`, open && `${open} to go`].filter(Boolean).join(' · ');
}

// Zoho makes no picture of a TIFF above 250 MB and is slow well before that, so
// this computer makes it while the file uploads. Null when it can't: Zoho is asked then.
const BIG_TIFF = 100e6;
function makePicture(file) {
  if (!isTiff(file) || file.size < BIG_TIFF) return null;
  return new Promise((resolve) => {
    const worker = new Worker(new URL('./tiff-picture.js?v=2', import.meta.url), { type: 'module' });
    const end = (blob) => { worker.terminate(); resolve(blob); };
    worker.onmessage = (e) => end(e.data);
    worker.onerror = () => end(null);
    setTimeout(end, 10 * 60_000, null);
    worker.postMessage(file);
  }).catch(() => null);
}

// Packs an uncompressed TIFF as Photoshop's LZW setting does and proves the copy
// gives back the same image. Null (the file goes as it is) when that isn't possible.
function packTiff(file, onPart) {
  return new Promise((resolve) => {
    const worker = new Worker(new URL('./tiff-pack.js?v=1', import.meta.url), { type: 'module' });
    const end = (blob) => { worker.terminate(); resolve(blob); };
    worker.onmessage = ({ data }) => ('part' in data ? onPart(data.part) : end(data.blob));
    worker.onerror = () => end(null);
    setTimeout(end, 5 * 60_000, null);
    worker.postMessage(file);
  }).catch(() => null);
}

function job(target, file, before) {
  const result = el('div', { class: 'result', role: 'status' });
  const bar = el('progress', { max: 100, value: 0, 'aria-label': `Progress of ${file.name}` });
  const percent = el('span', { class: 'percent' }, '0%');
  const steps = STEPS.filter((s) => !['pack', 'picture'].includes(s.key) || isTiff(file));
  const at = (key) => steps.findIndex((s) => s.key === key);
  const rows = steps.map((s) => {
    const detail = el('span', { class: 'muted' });
    const line = el('li', { class: 'todo' }, el('span', { class: 'mark', 'aria-hidden': 'true' }), el('span', {}, s.label, ' ', detail));
    return { line, detail };
  });
  const sizeLine = el('div', { class: 'muted' }, size(file.size));
  const other = el('div', { class: 'muted', hidden: true }, 'For another row');
  const retry = el('button', { class: 'primary', onclick: () => run() }, 'Try again');
  const cancel = el('button', { onclick: () => (state === 'busy' ? stop() : close()) }, 'Cancel');
  const box = el('div', { class: 'card' },
    el('div', { class: 'name' }, file.name),
    sizeLine,
    other,
    result,
    el('div', { class: 'barline' }, bar, percent),
    el('ol', { class: 'steps' }, rows.map((r) => r.line)),
    el('div', { class: 'row' }, retry, cancel));
  list.insertBefore(box, before);

  let state = ''; // busy, ok, bad
  let picture; // of a big TIFF
  let body = null; // what is sent: the file, or its packed copy
  let session = null, sent = new Set(), cancelled = false, xhr = null, step = 0;
  const headers = () => ({ 'X-Upload-Id': session.uploadId });

  function setBar(value) {
    bar.value = value;
    percent.textContent = `${Math.floor(value)}%`;
  }
  // Earlier steps are done, this one is running; `part` is 0 to 1 within it.
  function show(key, detail = '', part = 0) {
    step = at(key);
    rows.forEach((r, i) => {
      r.line.className = i < step ? 'done' : i === step ? 'now' : 'todo';
      if (i !== step) r.detail.textContent = '';
    });
    rows[step].detail.textContent = detail;
    const from = step ? steps[step - 1].end : 0;
    setBar(from + (steps[step].end - from) * part);
  }
  function setState(next, text) {
    if (state === 'ok' || state === 'bad') tally[state]--;
    if (next === 'ok' || next === 'bad') tally[next]++;
    state = next;
    box.className = `card ${next}`;
    result.className = `result ${next}`;
    result.textContent = text;
    retry.hidden = true;
    cancel.hidden = false;
    cancel.textContent = next === 'busy' ? 'Cancel' : 'Close';
    showTally();
  }
  function remove() {
    if (state === 'ok' || state === 'bad') tally[state]--;
    tally.total--;
    showTally();
    jobs.delete(me);
    box.remove();
  }
  function close() {
    // A failed upload keeps its place in Grist for Try again; closing gives it up.
    if (state === 'bad' && session) api('upload/cancel', null, { headers: headers() }).catch(() => {}).finally(() => { mine.delete(session.fileId); showFiles(); });
    remove();
  }
  const me = { rowChanged() {
    const here = keyOf(target) === keyOf(row);
    if (state === 'ok' && !here) return remove();
    other.hidden = here;
  } };
  jobs.add(me);

  function run() {
    cancelled = false;
    setState('busy', busy ? 'Waiting for the file before it…' : 'Starting…');
    box.classList.toggle('waiting', busy > 0);
    busy++;
    queue = queue.then(upload).catch((e) => {
      if (cancelled) return;
      if (e.status === 404) { session = null; sent = new Set(); } // the proxy forgot it: start over
      rows[step].line.className = 'failed';
      rows[step].detail.textContent = '';
      setState('bad', `Not uploaded. ${e.message}`);
      retry.hidden = e.status === 400 || e.status === 403; // trying again can't help
    }).finally(() => { busy--; });
  }

  async function stop() {
    cancelled = true;
    xhr?.abort();
    cancel.hidden = true;
    result.textContent = 'Cancelling…';
    if (session) {
      await api('upload/cancel', null, { headers: headers() }).catch(() => {});
      mine.delete(session.fileId);
    }
    session = null;
    remove();
    showFiles();
  }

  async function upload() {
    if (cancelled) return;
    setState('busy', 'Uploading. Keep this page open.');
    if (!body) {
      if (isTiff(file)) {
        show('pack');
        const packed = await packTiff(file, (p) => show('pack', `${Math.floor(p * 100)}%`, p));
        if (cancelled) return;
        if (packed) sizeLine.textContent = `${size(file.size)}, sent as ${size(packed.size)} with nothing lost`;
        body = packed || file;
      } else body = file;
    }
    if (!session) {
      show('access');
      session = await api('upload/start', { ...target, name: file.name, size: body.size, originalSize: file.size });
      mine.add(session.fileId);
      showFiles();
      if (cancelled) return api('upload/cancel', null, { headers: headers() });
    }
    picture ??= makePicture(file);
    const { partSize } = session;
    const begun = Date.now();
    const before = sent.size * partSize;
    const progress = (bytes) => {
      const now = Math.min(bytes, body.size);
      const seconds = (Date.now() - begun) / 1000;
      const speed = (now - before) / seconds;
      const more = seconds > 3 && speed > 0
        ? ` · ${(speed * 8 / 1e6).toFixed(1)} Mbps · ${left((body.size - now) / speed)}` : '';
      show('send', `${Math.floor((now / body.size) * 100)}% · ${size(now) || '0 KB'} of ${size(body.size)}${more}`, now / body.size);
    };
    for (let n = 0; n * partSize < body.size; n++) {
      if (sent.has(n)) continue;
      const from = n * partSize;
      progress(from);
      for (let tries = 1; ; tries++) {
        try {
          await part(n, body.slice(from, from + partSize), (loaded) => progress(from + loaded));
          break;
        } catch (e) {
          if (cancelled || !e.temporary || tries === 5) throw e;
          rows[step].detail.textContent = `Connection problem. Trying again (${tries} of 4)…`;
          await wait(1500 * 2 ** tries);
          if (cancelled) throw e;
        }
      }
      sent.add(n);
    }
    cancel.hidden = true; // from here the proxy finishes on its own
    result.textContent = 'Received. Now saving it to WorkDrive.';
    show('check');
    const made = await Promise.race([picture, wait(60_000)]);
    let answer = await api('upload/finish', made, { headers: headers() });
    for (let misses = 0; answer.state === 'working';) {
      const key = PROXY_STEP[answer.step];
      const { percent } = answer;
      if (key) show(key, percent === undefined ? '' : percent < 100 ? `${percent}%` : 'Sent. Waiting for WorkDrive to confirm; a big file can take a few minutes…', (percent || 0) / 100);
      await wait(1000);
      try {
        answer = await api('upload/status', null, { headers: headers(), method: 'GET' });
        misses = 0;
      } catch (e) {
        if (!e.offline || ++misses > 40) throw e;
        rows[step].detail.textContent = 'Connection problem. Still checking…';
      }
    }
    if (answer.state === 'failed') {
      if (PROXY_STEP[answer.step]) show(PROXY_STEP[answer.step]);
      throw new Error(answer.message);
    }
    rows.forEach((r) => { r.line.className = 'done'; r.detail.textContent = ''; });
    setBar(100);
    mine.delete(session.fileId);
    setState('ok', answer.message || 'Uploaded, saved in WorkDrive and linked to this row.');
    me.rowChanged();
    showFiles();
  }

  function part(n, blob, onSent) {
    return new Promise((resolve, reject) => {
      xhr = new XMLHttpRequest();
      xhr.open('PUT', `${PROXY}/design-files/upload/part?n=${n}`);
      xhr.setRequestHeader('X-Upload-Id', session.uploadId);
      xhr.timeout = 280000;
      xhr.upload.onprogress = (e) => onSent(Math.min(e.loaded, blob.size));
      const fail = (message, more) => reject(Object.assign(new Error(message), more));
      const lost = () => fail('The connection dropped. Click Try again to carry on from here.', { temporary: true });
      xhr.onerror = xhr.ontimeout = lost;
      xhr.onabort = () => fail('Cancelled');
      xhr.onload = () => {
        if (xhr.status === 200) { onSent(blob.size); return resolve(); }
        if (xhr.status >= 500) return lost();
        let message = 'The upload was refused.';
        try { message = JSON.parse(xhr.responseText).error || message; } catch { /* keep */ }
        fail(message, { status: xhr.status });
      };
      xhr.send(blob);
    });
  }

  tally.total++;
  run();
}

// ---- Files already on the row ----
let asked = 0; // late answers for an old row are dropped
let drawn = '';
async function showFiles() {
  const now = ++asked;
  const r = row;
  if (!r) { drawn = ''; files.replaceChildren(); return; }
  if (!drawn.startsWith(`${keyOf(r)} `)) files.replaceChildren(el('div', { class: 'empty' }, 'Loading…'));
  try {
    const answer = await api('list', r);
    if (now !== asked) return;
    const seen = answer.files.filter((f) => !mine.has(f.id));
    const what = `${keyOf(r)} ${JSON.stringify(seen)}`;
    if (what === drawn) return; // nothing new: keep previews and open questions
    drawn = what;
    files.replaceChildren(
      el('div', { class: 'heading' }, seen.length ? `Files on this row (${seen.length})` : 'No design files on this row yet.'),
      ...seen.map((f) => fileCard(r, f)));
  } catch (e) {
    if (now !== asked) return;
    drawn = '';
    files.replaceChildren(el('div', { class: 'card bad' },
      el('div', { class: 'bad', role: 'alert' }, e.message),
      el('div', { class: 'row' }, el('button', { onclick: showFiles }, 'Try again'))));
  }
}

function fileCard(r, file) {
  const note = el('div', { class: 'muted', role: 'status' });
  const say = (text, bad) => { note.className = bad ? 'bad' : 'muted'; note.textContent = text; };
  const when = file.uploadedAt
    ? new Date(file.uploadedAt * 1000).toLocaleDateString('en-IN', { timeZone: 'Asia/Kolkata', day: 'numeric', month: 'short', year: 'numeric' })
    : '';
  const download = el('button', { class: 'primary', onclick: async () => {
    download.disabled = true;
    say('Getting the file…');
    try {
      const { path } = await api('download-link', { ...r, fileId: file.id });
      const a = el('a', { href: PROXY + path, download: file.name });
      document.body.append(a);
      a.click();
      a.remove();
      say('Download started. See your browser’s downloads.');
    } catch (e) {
      say(e.message, true);
    }
    download.disabled = false;
  } }, 'Download');
  const ask = (on) => { question.hidden = !on; buttons.hidden = on; (on ? no : removeButton).focus(); };
  const removeButton = el('button', { onclick: () => { say(''); ask(true); } }, 'Remove');
  const buttons = el('div', { class: 'row' }, file.ready && download, !file.uploading && removeButton,
    !file.ready && file.uploading && el('button', { onclick: () => { drawn = ''; showFiles(); } }, 'Check again'));
  const yes = el('button', { class: 'danger', onclick: async () => {
    yes.disabled = no.disabled = true;
    say('Removing…');
    try {
      await api('remove', { ...r, fileId: file.id });
      box.replaceChildren(el('div', { class: 'ok', role: 'status' }, `✓ ${file.name} removed from this row.`));
      setTimeout(() => { if (keyOf(r) === keyOf(row)) showFiles(); }, 2500);
    } catch (e) {
      yes.disabled = no.disabled = false;
      ask(false);
      say(`Not removed. ${e.message}`, true);
    }
  } }, 'Yes, remove');
  const no = el('button', { onclick: () => ask(false) }, 'No, keep it');
  const question = el('div', { hidden: true },
    el('div', { class: 'question' }, 'Remove this file from this row?'),
    file.ready && el('div', { class: 'muted' }, 'It stays in WorkDrive. To bring it back, upload it again.'),
    el('div', { class: 'row' }, yes, no));
  const box = el('div', { class: 'card' },
    el('div', { class: 'name' }, file.name),
    el('div', { class: 'muted' }, [size(file.size), when].filter(Boolean).join(' · ')),
    !file.ready && el('div', { class: file.uploading ? 'muted' : 'bad' }, file.uploading ? 'Still uploading.' : 'This upload did not finish. Remove it and upload the file again.'),
    buttons, question, note);
  if (file.ready && /\.(tiff?|psd|pdf)$/i.test(file.name)) preview(r, file, box);
  return box;
}

async function preview(r, file, box) {
  try {
    const res = await api('preview', { ...r, fileId: file.id }, { raw: true });
    const url = URL.createObjectURL(await res.blob());
    const img = el('img', { src: url, alt: `Preview of ${file.name}` });
    img.onload = () => URL.revokeObjectURL(url);
    img.onerror = () => img.remove();
    if (box.querySelector('.name')) box.append(img); // not once it is removed
  } catch { /* no preview: the download still works */ }
}
