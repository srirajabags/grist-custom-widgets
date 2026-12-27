import { PROXY, api, el, size, watchRow } from './common.js?v=3';

const app = document.getElementById('app');
const TYPES = '.tif,.tiff,.rar,.zip,.7z,.tar,.psd,.pdf';
let row = null;
let busy = 0;
let queue = Promise.resolve(); // one file at a time

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const input = el('input', { type: 'file', multiple: true, accept: TYPES, id: 'pick', onchange: () => { add(input.files); input.value = ''; } });
const choose = el('button', { class: 'primary', onclick: () => input.click() }, 'Choose files');
const drop = el('div', { class: 'drop' }, el('div', {}, 'Drop design files here, or'), el('div', { class: 'row', style: 'justify-content:center' }, choose, input),
  el('div', { class: 'muted', style: 'margin-top:8px' }, 'TIFF, RAR, ZIP, 7Z, TAR, PSD or PDF, up to 1 GB each'));
const hint = el('div', { class: 'empty' }, 'Select a row to add design files.');
const summary = el('div', { class: 'summary', role: 'status', hidden: true });
const list = el('div');
app.replaceChildren(hint, drop, summary, list);
drop.hidden = true;

for (const type of ['dragenter', 'dragover', 'dragleave', 'drop']) {
  document.addEventListener(type, (e) => {
    e.preventDefault(); // a file dropped anywhere must never replace the page
    drop.classList.toggle('over', row !== null && (type === 'dragenter' || type === 'dragover'));
    if (type === 'drop' && row) add(e.dataTransfer.files);
  });
}
window.addEventListener('beforeunload', (e) => { if (busy) e.preventDefault(); });

watchRow((r) => { row = r; drop.hidden = !r; hint.hidden = !!r; });

function add(files) {
  // The row is fixed now, so choosing another row later cannot move the file.
  // The newest choice goes on top, its files in upload order.
  const before = list.firstChild;
  for (const file of files) if (row) job({ ...row }, file, before);
}

// What the person sees, in order. `end` is where the bar stands once it is done.
const STEPS = [
  { key: 'access', label: 'Check the file type and your access', end: 3 },
  { key: 'send', label: 'Upload the file', end: 60 },
  { key: 'check', label: 'Check the file arrived correctly', end: 64 },
  { key: 'save', label: 'Save to WorkDrive', end: 94 },
  { key: 'tag', label: 'Add shop and order details', end: 97 },
  { key: 'link', label: 'Link the file in Grist', end: 100 },
];
const at = (key) => STEPS.findIndex((s) => s.key === key);
// The proxy's own step names
const PROXY_STEP = {
  'Checking the file': 'check',
  'Finding the shop\'s folder': 'save',
  'Saving to WorkDrive': 'save',
  'Adding the shop and order details': 'tag',
  'Saving the link in Grist': 'link',
  'Linking the copy already in WorkDrive': 'link',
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

function job(target, file, before) {
  const result = el('div', { class: 'result', role: 'status' });
  const bar = el('progress', { max: 100, value: 0, 'aria-label': `Progress of ${file.name}` });
  const percent = el('span', { class: 'percent' }, '0%');
  const rows = STEPS.map((s) => {
    const detail = el('span', { class: 'muted' });
    const line = el('li', { class: 'todo' }, el('span', { class: 'mark', 'aria-hidden': 'true' }), el('span', {}, s.label, ' ', detail));
    return { line, detail };
  });
  const retry = el('button', { class: 'primary', onclick: () => run() }, 'Try again');
  const cancel = el('button', { onclick: () => (state === 'busy' ? stop() : remove()) }, 'Cancel');
  const box = el('div', { class: 'card' },
    el('div', { class: 'name' }, file.name),
    el('div', { class: 'muted' }, size(file.size)),
    result,
    el('div', { class: 'barline' }, bar, percent),
    el('ol', { class: 'steps' }, rows.map((r) => r.line)),
    el('div', { class: 'row' }, retry, cancel));
  list.insertBefore(box, before);

  let state = ''; // busy, ok, bad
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
    const from = step ? STEPS[step - 1].end : 0;
    setBar(from + (STEPS[step].end - from) * part);
  }
  function setState(next, text) {
    if (state === 'ok' || state === 'bad') tally[state]--;
    if (next === 'ok' || next === 'bad') tally[next]++;
    state = next;
    box.className = `card ${next}`;
    result.className = `result ${next}`;
    result.textContent = text;
    retry.hidden = true;
    cancel.hidden = next === 'ok';
    cancel.textContent = next === 'busy' ? 'Cancel' : 'Remove';
    showTally();
  }
  function remove() {
    if (state === 'ok' || state === 'bad') tally[state]--;
    tally.total--;
    showTally();
    box.remove();
  }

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
    if (session) await api('upload/cancel', null, { headers: headers() }).catch(() => {});
    session = null;
    remove();
  }

  async function upload() {
    if (cancelled) return;
    setState('busy', 'Uploading. Keep this page open.');
    if (!session) {
      show('access');
      session = await api('upload/start', { ...target, name: file.name, size: file.size });
      if (cancelled) return api('upload/cancel', null, { headers: headers() });
    }
    const { partSize } = session;
    const begun = Date.now();
    const before = sent.size * partSize;
    const progress = (bytes) => {
      const now = Math.min(bytes, file.size);
      const seconds = (Date.now() - begun) / 1000;
      const speed = (now - before) / seconds;
      const more = seconds > 3 && speed > 0
        ? ` · ${(speed * 8 / 1e6).toFixed(1)} Mbps · ${left((file.size - now) / speed)}` : '';
      show('send', `${Math.floor((now / file.size) * 100)}% · ${size(now) || '0 KB'} of ${size(file.size)}${more}`, now / file.size);
    };
    for (let n = 0; n * partSize < file.size; n++) {
      if (sent.has(n)) continue;
      const from = n * partSize;
      progress(from);
      for (let tries = 1; ; tries++) {
        try {
          await part(n, file.slice(from, from + partSize), (loaded) => progress(from + loaded));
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
    let answer = await api('upload/finish', null, { headers: headers() });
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
    setState('ok', answer.message || 'Uploaded, saved in WorkDrive and linked to this row.');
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
