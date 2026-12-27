import { PROXY, api, el, size, watchRow } from './common.js';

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
const list = el('div');
app.replaceChildren(hint, drop, list);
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
  for (const file of files) if (row) job({ ...row }, file);
}

function job(target, file) {
  const bar = el('progress', { max: 100, value: 0 });
  const status = el('div', { class: 'muted', role: 'status' }, 'Waiting…');
  const retry = el('button', { onclick: () => run() }, 'Try again');
  const cancel = el('button', { onclick: () => stop() }, 'Cancel');
  const buttons = el('div', { class: 'row' }, retry, cancel);
  const box = el('div', { class: 'card' }, el('div', { class: 'name' }, file.name), el('div', { class: 'muted' }, size(file.size)), bar, status, buttons);
  list.prepend(box);
  let session = null, sent = new Set(), cancelled = false, xhr = null;
  const say = (text, kind = 'muted') => { status.className = kind; status.textContent = text; };
  const headers = () => ({ 'X-Upload-Id': session.uploadId });

  function run() {
    retry.hidden = true;
    cancel.hidden = false;
    cancel.textContent = 'Cancel';
    cancelled = false;
    bar.hidden = false;
    say('Waiting…');
    busy++;
    queue = queue.then(upload).catch((e) => {
      if (cancelled) { box.remove(); return; }
      if (e.status === 404) { session = null; sent = new Set(); } // the proxy forgot it: start over
      say(e.message, 'bad');
      bar.hidden = true;
      retry.hidden = e.status === 400 || e.status === 403; // trying again can't help
      cancel.hidden = false;
      cancel.textContent = 'Remove';
    }).finally(() => { busy--; });
  }

  async function stop() {
    cancelled = true;
    xhr?.abort();
    cancel.hidden = true;
    say('Cancelling…');
    if (session) await api('upload/cancel', null, { headers: headers() }).catch(() => {});
    session = null;
    box.remove();
  }

  async function upload() {
    if (cancelled) return;
    if (!session) {
      say('Checking your access…');
      session = await api('upload/start', { ...target, name: file.name, size: file.size }, { readOnly: false });
      if (cancelled) return api('upload/cancel', null, { headers: headers() });
    }
    const { partSize } = session;
    for (let n = 0; n * partSize < file.size; n++) {
      if (sent.has(n)) continue;
      for (let tries = 1; ; tries++) {
        try {
          await part(n, file.slice(n * partSize, (n + 1) * partSize), n * partSize);
          break;
        } catch (e) {
          if (cancelled || !e.temporary || tries === 5) throw e;
          say('Connection problem. Trying again…');
          await wait(1500 * 2 ** tries);
          if (cancelled) throw e;
        }
      }
      sent.add(n);
    }
    cancel.hidden = true; // from here the proxy finishes on its own
    let state = await api('upload/finish', null, { headers: headers() });
    bar.removeAttribute('value');
    for (let misses = 0; state.state === 'working';) {
      say(`${state.step}…`);
      await wait(1500);
      try {
        state = await api('upload/status', null, { headers: headers(), method: 'GET' });
        misses = 0;
      } catch (e) {
        if (!e.offline || ++misses > 40) throw e;
      }
    }
    if (state.state === 'failed') throw new Error(state.message);
    bar.hidden = true;
    buttons.hidden = true;
    say(state.message || 'Uploaded and linked to this row.', 'ok');
  }

  function part(n, blob, before) {
    return new Promise((resolve, reject) => {
      xhr = new XMLHttpRequest();
      xhr.open('PUT', `${PROXY}/design-files/upload/part?n=${n}`);
      xhr.setRequestHeader('X-Upload-Id', session.uploadId);
      xhr.timeout = 280000;
      xhr.upload.onprogress = (e) => {
        const pct = Math.floor(((before + Math.min(e.loaded, blob.size)) / file.size) * 100);
        bar.value = pct;
        say(`Uploading… ${pct}%`);
      };
      const fail = (message, more) => reject(Object.assign(new Error(message), more));
      const lost = () => fail('The connection dropped. Click Try again to carry on from here.', { temporary: true });
      xhr.onerror = xhr.ontimeout = lost;
      xhr.onabort = () => fail('Cancelled');
      xhr.onload = () => {
        if (xhr.status === 200) return resolve();
        if (xhr.status >= 500) return lost();
        let message = 'The upload was refused.';
        try { message = JSON.parse(xhr.responseText).error || message; } catch { /* keep */ }
        fail(message, { status: xhr.status });
      };
      xhr.send(blob);
    });
  }
  run();
}
