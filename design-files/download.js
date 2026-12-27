import { PROXY, api, el, size, watchRow } from './common.js?v=2';

const app = document.getElementById('app');
let shown = 0; // goes up on every row change, so late answers for an old row are dropped
let last = '';

async function show(row) {
  const mine = ++shown;
  if (!row) { last = ''; app.replaceChildren(el('div', { class: 'empty' }, 'Select a row.')); return; }
  const key = `${row.table}/${row.rowId}`;
  if (key !== last) app.replaceChildren(el('div', { class: 'empty' }, 'Loading…'));
  last = key;
  try {
    const { files } = await api('list', row);
    if (mine !== shown) return;
    app.replaceChildren(...(files.length
      ? files.map((f) => card(row, f))
      : [el('div', { class: 'empty' }, 'No design files on this row.')]));
  } catch (e) {
    if (mine !== shown) return;
    app.replaceChildren(el('div', { class: 'card' },
      el('div', { class: 'bad', role: 'alert' }, e.message),
      el('div', { class: 'row' }, el('button', { onclick: () => show(row) }, 'Try again'))));
  }
}

function card(row, file) {
  const note = el('div', { class: 'muted', role: 'status' });
  const when = file.uploadedAt
    ? new Date(file.uploadedAt * 1000).toLocaleDateString('en-IN', { timeZone: 'Asia/Kolkata', day: 'numeric', month: 'short', year: 'numeric' })
    : '';
  const box = el('div', { class: 'card' },
    el('div', { class: 'name' }, file.name),
    el('div', { class: 'muted' }, [size(file.size), when].filter(Boolean).join(' · ')));
  if (!file.ready) {
    box.append(el('div', { class: 'muted' }, 'Still uploading.'),
      el('div', { class: 'row' }, el('button', { onclick: () => show(row) }, 'Check again')));
    return box;
  }
  const button = el('button', { class: 'primary', onclick: async () => {
    button.disabled = true;
    note.className = 'muted';
    note.textContent = 'Getting the file…';
    try {
      const { path } = await api('download-link', { ...row, fileId: file.id });
      const a = el('a', { href: PROXY + path, download: file.name });
      document.body.append(a);
      a.click();
      a.remove();
      note.textContent = 'Download started. See your browser’s downloads.';
    } catch (e) {
      note.className = 'bad';
      note.textContent = e.message;
    }
    button.disabled = false;
  } }, 'Download');
  box.append(el('div', { class: 'row' }, button, note));
  if (/\.(tiff?|psd|pdf)$/i.test(file.name)) preview(row, file, box);
  return box;
}

async function preview(row, file, box) {
  try {
    const res = await api('preview', { ...row, fileId: file.id }, { raw: true });
    const url = URL.createObjectURL(await res.blob());
    const img = el('img', { src: url, alt: `Preview of ${file.name}` });
    img.onload = () => URL.revokeObjectURL(url);
    img.onerror = () => img.remove();
    box.append(img);
  } catch { /* no preview: the download still works */ }
}

watchRow(show);
