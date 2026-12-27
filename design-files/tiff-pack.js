// Packs an uncompressed TIFF the way Photoshop's own LZW setting does (runs as a worker).
//
// Lossless: only the main image is packed. Every other tag is copied byte for byte,
// including Photoshop's layers (37724), resources (34377), XMP, ICC and Exif.
// Nothing is returned until the new file has been read back: every strip must unpack
// to exactly the original image bytes and every other tag must be unchanged.
//
// LZW, not ZIP: plate makers already receive LZW TIFFs from Photoshop.
//
// Throws NotSupported when a file is better left alone (already compressed, tiled,
// several pages, BigTIFF, unusual tags...); the original is uploaded then.
import { unLzw } from './tiff-picture.js?v=2';

const TYPE_SIZE = { 1: 1, 2: 1, 3: 2, 4: 4, 5: 8, 6: 1, 7: 1, 8: 2, 9: 4, 10: 8, 11: 4, 12: 8, 13: 4 };
const COMPRESSION = 259, STRIP_OFFSETS = 273, ROWS_PER_STRIP = 278, STRIP_BYTE_COUNTS = 279, PREDICTOR = 317;
const REWRITTEN = new Set([COMPRESSION, STRIP_OFFSETS, ROWS_PER_STRIP, STRIP_BYTE_COUNTS, PREDICTOR]);
// Directories pointed to by a tag; rewritten at their new place.
const SUB_IFDS = new Set([34665, 34853]); // Exif, GPS
// Tags holding file offsets this code doesn't relocate: free space, tiles, SubIFDs,
// old-style JPEG thumbnails, Exif interoperability directory.
const UNSUPPORTED = new Set([288, 289, 322, 323, 324, 325, 330, 513, 514, 40965]);
const STRIP = 1 << 18; // unpacked size of a new strip, as Photoshop makes them
const MIN_SAVING = 0.05; // not worth it below this

export class NotSupported extends Error {}

const read = async (blob, start, end) => new Uint8Array(await blob.slice(start, end).arrayBuffer());

async function readIfd(blob, offset, le) {
  const n = new DataView((await read(blob, offset, offset + 2)).buffer).getUint16(0, le);
  const dv = new DataView((await read(blob, offset + 2, offset + 2 + n * 12 + 4)).buffer);
  const entries = [];
  for (let i = 0; i < n; i++) {
    const p = i * 12;
    const tag = dv.getUint16(p, le);
    const type = dv.getUint16(p + 2, le);
    const count = dv.getUint32(p + 4, le);
    if (!TYPE_SIZE[type]) throw new NotSupported(`tag ${tag} has unknown type ${type}`);
    entries.push({
      tag, type, count,
      size: TYPE_SIZE[type] * count,
      inline: new Uint8Array(dv.buffer.slice(p + 8, p + 12)),
      offset: dv.getUint32(p + 8, le),
    });
  }
  return { entries, next: dv.getUint32(n * 12, le) };
}

// A tag's value bytes, wherever they are stored.
const valueBytes = (blob, e) =>
  e.size <= 4 ? Promise.resolve(e.inline.slice(0, e.size)) : read(blob, e.offset, e.offset + e.size);

// SHORT/LONG values as numbers.
async function numbers(blob, e, le) {
  const dv = new DataView((await valueBytes(blob, e)).buffer);
  const step = TYPE_SIZE[e.type];
  if (step !== 2 && step !== 4) throw new NotSupported(`tag ${e.tag} is not SHORT/LONG`);
  return Array.from({ length: e.count }, (_, i) => (step === 2 ? dv.getUint16(i * 2, le) : dv.getUint32(i * 4, le)));
}

function sameBytes(a, b) {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

// TIFF's LZW: codes of 9 to 12 bits, highest bit first, widened one code early.
const HASH = 1 << 14;
const hashKey = new Int32Array(HASH), hashCode = new Uint16Array(HASH);
function toLzw(src) {
  let out = new Uint8Array(src.length + (src.length >> 1) + 16); // 12-bit codes for 8-bit bytes at worst
  let at = 0, bits = 0, held = 0, width = 9, next = 258;
  const put = (code) => {
    bits = (bits << width) | code;
    held += width;
    while (held >= 8) { held -= 8; out[at++] = bits >>> held; }
    bits &= (1 << held) - 1;
  };
  const clear = () => { put(256); hashKey.fill(-1); next = 258; width = 9; };
  const grow = () => { if (++next === 4094) clear(); else if (next >= 1 << width) width++; };
  clear();
  let code = src[0];
  for (let i = 1; i < src.length; i++) {
    const key = (code << 8) | src[i];
    let h = (Math.imul(key, 0x9e3779b1) >>> 18) & (HASH - 1);
    while (hashKey[h] !== -1 && hashKey[h] !== key) h = (h + 1) & (HASH - 1);
    if (hashKey[h] === key) { code = hashCode[h]; continue; }
    put(code);
    hashKey[h] = key;
    hashCode[h] = next;
    grow();
    code = src[i];
  }
  put(code);
  grow();
  put(257);
  if (held) out[at++] = bits << (8 - held);
  return out.slice(0, at);
}

// Each value replaced by its difference from the pixel to its left, and back.
function difference(data, { rowBytes, step, depth, le }, back) {
  if (depth === 1) return data;
  const sign = back ? 1 : -1;
  const view = depth === 16 && new DataView(data.buffer, data.byteOffset, data.length);
  for (let r = 0; r < data.length; r += rowBytes) {
    const first = r + step, last = r + rowBytes;
    if (depth === 8) {
      if (back) for (let x = first; x < last; x++) data[x] += data[x - step];
      else for (let x = last - 1; x >= first; x--) data[x] -= data[x - step];
    } else {
      const one = (x) => view.setUint16(x, (view.getUint16(x, le) + sign * view.getUint16(x - step, le)) & 0xffff, le);
      if (back) for (let x = first; x < last; x += 2) one(x);
      else for (let x = last - 2; x >= first; x -= 2) one(x);
    }
  }
  return data;
}

// How the image lies in the file, and the byte ranges the new strips take from it.
async function imageLayout(file, ifd, le) {
  const values = async (tag, missing) => {
    const e = ifd.entries.find((x) => x.tag === tag);
    if (!e && missing === undefined) throw new NotSupported(`tag ${tag} is missing`);
    return e ? numbers(file, e, le) : [missing];
  };
  const one = async (tag, missing) => (await values(tag, missing))[0];
  const packed = await one(COMPRESSION, 1);
  if (packed !== 1) throw new NotSupported(`already compressed (${packed})`);
  const width = await one(256), height = await one(257), kind = await one(262), channels = await one(277, 1);
  const depths = await values(258, 1), depth = depths[0], planes = (await one(284, 1)) === 2 ? channels : 1;
  if (![0, 1, 2, 3, 5].includes(kind) || ![1, 8, 16].includes(depth) || depths.some((d) => d !== depth)
    || (await one(PREDICTOR, 1)) !== 1 || (await one(266, 1)) !== 1 || !width || !height) throw new NotSupported('kind of image not handled');
  const perPixel = planes > 1 ? 1 : channels;
  const rowBytes = Math.ceil((width * perPixel * depth) / 8);
  const oldRows = Math.min(await one(ROWS_PER_STRIP, height), height);
  const offsets = await values(STRIP_OFFSETS), counts = await values(STRIP_BYTE_COUNTS);
  const perPlane = Math.ceil(height / oldRows);
  if (offsets.length !== perPlane * planes || counts.length !== offsets.length) throw new NotSupported('unexpected number of strips');
  const rows = Math.max(1, Math.floor(STRIP / rowBytes));
  const strips = []; // each a list of [start, end) in the original
  for (let p = 0; p < planes; p++) {
    for (let s = 0; s < perPlane; s++) {
      const want = Math.min(oldRows, height - s * oldRows) * rowBytes, i = p * perPlane + s;
      if (counts[i] < want || offsets[i] + want > file.size) throw new NotSupported('strips do not match the image size');
    }
    for (let y = 0; y < height; y += rows) {
      const pieces = [];
      for (let r = y, end = Math.min(height, y + rows); r < end;) {
        const s = Math.floor(r / oldRows), upTo = Math.min(end, (s + 1) * oldRows);
        const from = offsets[p * perPlane + s] + (r - s * oldRows) * rowBytes, to = from + (upTo - r) * rowBytes;
        const before = pieces.at(-1);
        if (before && before[1] === from) before[1] = to; else pieces.push([from, to]);
        r = upTo;
      }
      strips.push(pieces);
    }
  }
  return { strips, rows, total: rowBytes * height * planes, how: { rowBytes, step: perPixel * (depth === 16 ? 2 : 1), depth, le } };
}
const original = async (file, pieces) =>
  new Uint8Array(await new Blob(pieces.map(([a, b]) => file.slice(a, b))).arrayBuffer());

export async function packTiff(file, onProgress = () => {}) {
  const head = await read(file, 0, 8);
  if (head.length < 8) throw new NotSupported('not a TIFF');
  const hv = new DataView(head.buffer);
  const order = hv.getUint16(0);
  const le = order === 0x4949;
  if (!le && order !== 0x4d4d) throw new NotSupported('not a TIFF');
  if (hv.getUint16(2, le) !== 42) throw new NotSupported('BigTIFF or not a TIFF');

  const ifd = await readIfd(file, hv.getUint32(4, le), le);
  if (ifd.next !== 0) throw new NotSupported('more than one page');
  for (const e of ifd.entries) {
    if (UNSUPPORTED.has(e.tag) || (e.type === 13 && !SUB_IFDS.has(e.tag))) throw new NotSupported(`tag ${e.tag} not handled`);
  }
  const { strips: ranges, rows, total, how } = await imageLayout(file, ifd, le);
  const subIfds = new Map();
  for (const e of ifd.entries.filter((x) => SUB_IFDS.has(x.tag))) {
    const sub = await readIfd(file, (await numbers(file, e, le))[0], le);
    if (sub.next !== 0) throw new NotSupported(`directory ${e.tag} is chained`);
    for (const s of sub.entries) {
      if (UNSUPPORTED.has(s.tag) || s.type === 13) throw new NotSupported(`tag ${s.tag} in ${e.tag} not handled`);
    }
    subIfds.set(e.tag, sub);
  }

  // 1. Pack, checking each strip straight away: it must unpack to the original bytes.
  const sizes = [];
  const packed = []; // blobs of several strips, so a big file does not sit in memory
  let pending = [], held = 0, done = 0;
  const flush = () => { if (held) packed.push(new Blob(pending)); pending = []; held = 0; };
  for (const pieces of ranges) {
    const was = await original(file, pieces);
    const data = toLzw(difference(was.slice(), how));
    if (!sameBytes(difference(unLzw(data, was.length), how, true), was)) throw new Error('packed copy failed its check');
    // Strips start on a word boundary.
    const pad = data.length % 2 ? [data, new Uint8Array(1)] : [data];
    pending.push(...pad);
    held += data.length + (data.length % 2);
    sizes.push(data.length);
    if (held > 8e6) flush();
    done += was.length;
    onProgress(0.7 * (done / total));
  }
  flush();

  // 2. Lay out the new file: header, IFD, values, sub-IFDs, strip tables, strips.
  // Predictor is new; the other two may be missing from the original.
  const entries = [...ifd.entries];
  for (const tag of [PREDICTOR, ROWS_PER_STRIP, COMPRESSION]) if (!entries.some((e) => e.tag === tag)) entries.push({ tag, size: 0 });
  entries.sort((a, b) => a.tag - b.tag);
  const parts = [];
  let pos = 0;
  const put = (part, length) => {
    if (pos % 2) { parts.push(new Uint8Array(1)); pos += 1; } // values start on a word boundary
    const at = pos;
    parts.push(part);
    pos += length;
    return at;
  };
  const u16 = (v) => { const b = new Uint8Array(2); new DataView(b.buffer).setUint16(0, v, le); return b; };
  const u32 = (v) => { const b = new Uint8Array(4); new DataView(b.buffer).setUint32(0, v, le); return b; };
  const longs = (vals) => { const b = new Uint8Array(vals.length * 4); const dv = new DataView(b.buffer); vals.forEach((v, i) => dv.setUint32(i * 4, v, le)); return b; };

  const ifdSize = (n) => 2 + n * 12 + 4;
  const ifdBuf = new Uint8Array(ifdSize(entries.length));
  head.set(u32(8), 4); // the directory follows the 8-byte header
  put(head, 8);
  put(ifdBuf, ifdBuf.length);

  // Copies a directory's out-of-line values and returns its entries' new 4-byte fields.
  const placeValues = async (list, skip) => {
    const fields = new Map();
    for (const e of list) {
      if (skip.has(e.tag)) continue;
      if (e.size <= 4) fields.set(e.tag, e.inline);
      else fields.set(e.tag, u32(put(file.slice(e.offset, e.offset + e.size), e.size)));
    }
    return fields;
  };
  const writeIfd = (buf, entries, fields, overrides) => {
    const dv = new DataView(buf.buffer);
    dv.setUint16(0, entries.length, le);
    entries.forEach((e, i) => {
      const o = overrides.get(e.tag) || { type: e.type, count: e.count, field: fields.get(e.tag) };
      const p = 2 + i * 12;
      dv.setUint16(p, e.tag, le);
      dv.setUint16(p + 2, o.type, le);
      dv.setUint32(p + 4, o.count, le);
      buf.set(o.field, p + 8);
    });
    dv.setUint32(2 + entries.length * 12, 0, le);
  };

  const fields = await placeValues(entries, new Set([...REWRITTEN, ...SUB_IFDS]));
  const overrides = new Map();
  for (const [tag, sub] of subIfds) {
    const subFields = await placeValues(sub.entries, new Set());
    const buf = new Uint8Array(ifdSize(sub.entries.length));
    writeIfd(buf, sub.entries, subFields, new Map());
    const pointer = ifd.entries.find((e) => e.tag === tag);
    overrides.set(tag, { type: pointer.type, count: 1, field: u32(put(buf, buf.length)) });
  }

  const countsField = sizes.length === 1 ? u32(sizes[0]) : u32(put(longs(sizes), sizes.length * 4));
  const offsetsTable = new Uint8Array(sizes.length * 4);
  const offsetsField = sizes.length === 1 ? null : u32(put(offsetsTable, offsetsTable.length));
  let next = put(packed[0], packed[0].size);
  for (const more of packed.slice(1)) put(more, more.size);
  const stripAt = sizes.map((n) => { const at = next; next += n + (n % 2); return at; });
  if (pos !== next || pos > 0xffffffff) throw new NotSupported('too big');
  offsetsTable.set(longs(stripAt));

  const short = (v) => { const b = new Uint8Array(4); b.set(u16(v)); return b; };
  overrides.set(COMPRESSION, { type: 3, count: 1, field: short(5) });
  overrides.set(PREDICTOR, { type: 3, count: 1, field: short(how.depth === 1 ? 1 : 2) });
  overrides.set(ROWS_PER_STRIP, { type: 4, count: 1, field: u32(rows) });
  overrides.set(STRIP_OFFSETS, { type: 4, count: sizes.length, field: offsetsField || u32(stripAt[0]) });
  overrides.set(STRIP_BYTE_COUNTS, { type: 4, count: sizes.length, field: countsField });
  writeIfd(ifdBuf, entries, fields, overrides);

  const blob = new Blob(parts, { type: 'image/tiff' });
  if (blob.size > file.size * (1 - MIN_SAVING)) throw new NotSupported('saves too little');

  // 3. Read the finished file back as any program would.
  await verify(file, ifd, subIfds, ranges, how, blob, le, (f) => onProgress(0.7 + 0.3 * f));
  return blob;
}

async function verify(file, ifd, subIfds, ranges, how, blob, le, onProgress) {
  const nh = new DataView((await read(blob, 0, 8)).buffer);
  const out = await readIfd(blob, nh.getUint32(4, le), le);
  const fail = (why) => { throw new Error(`compressed copy failed its check: ${why}`); };
  if (out.next !== 0) fail('directory shape');
  const kept = (list) => list.filter((e) => !REWRITTEN.has(e.tag));
  if (kept(out.entries).length !== kept(ifd.entries).length) fail('directory shape');

  const sameTags = async (a, b, skip) => {
    for (let i = 0; i < a.length; i++) {
      const x = a[i], y = b[i];
      if (x.tag !== y.tag) fail(`tag order at ${x.tag}`);
      if (skip.has(x.tag)) continue;
      if (x.type !== y.type || x.count !== y.count) fail(`tag ${x.tag} type/count`);
      if (!sameBytes(await valueBytes(file, x), await valueBytes(blob, y))) fail(`tag ${x.tag} value`);
    }
  };
  await sameTags(kept(ifd.entries), kept(out.entries), SUB_IFDS);
  for (const [tag, sub] of subIfds) {
    const e = out.entries.find((x) => x.tag === tag);
    const newSub = await readIfd(blob, (await numbers(blob, e, le))[0], le);
    if (newSub.entries.length !== sub.entries.length) fail(`directory ${tag} shape`);
    for (let i = 0; i < sub.entries.length; i++) {
      const x = sub.entries[i], y = newSub.entries[i];
      if (x.tag !== y.tag || x.type !== y.type || x.count !== y.count) fail(`tag ${x.tag} in ${tag}`);
      if (!sameBytes(await valueBytes(file, x), await valueBytes(blob, y))) fail(`tag ${x.tag} value in ${tag}`);
    }
  }

  const get = (tag) => out.entries.find((e) => e.tag === tag);
  if ((await numbers(blob, get(COMPRESSION), le))[0] !== 5) fail('compression tag');
  const offsets = await numbers(blob, get(STRIP_OFFSETS), le);
  const counts = await numbers(blob, get(STRIP_BYTE_COUNTS), le);
  if (offsets.length !== ranges.length) fail('strip count');
  for (let i = 0; i < offsets.length; i++) {
    const was = await original(file, ranges[i]);
    const back = difference(unLzw(await read(blob, offsets[i], offsets[i] + counts[i]), was.length), how, true);
    if (!sameBytes(back, was)) fail(`image data in strip ${i}`);
    onProgress((i + 1) / offsets.length);
  }
}

if (typeof WorkerGlobalScope !== 'undefined') {
  self.onmessage = async ({ data }) => {
    let last = 0;
    try {
      const blob = await packTiff(data, (part) => { if (part - last > 0.01) self.postMessage({ part: last = part }); });
      self.postMessage({ blob });
    } catch (e) {
      console.warn('Sent as it is:', e?.message);
      self.postMessage({ blob: null });
    }
  };
}
