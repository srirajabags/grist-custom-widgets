// Makes a small JPG of a big TIFF on the person's own computer (runs as a worker).
// Zoho makes no picture above 250 MB and is slow well before that.
// Reads only the rows it needs. Anything unusual throws: Zoho's picture is used then.
const LONG_SIDE = 1600;
const SAMPLES = 3; // rows and columns averaged per picture pixel, each way
const MAX_STRIP = 600e6;
const BYTES = { 1: 1, 3: 2, 4: 4 };

const read = async (file, from, length) => {
  const b = new Uint8Array(await file.slice(from, from + length).arrayBuffer());
  if (b.length !== length) throw new Error('file ends early');
  return b;
};

export function unLzw(src, size) {
  const out = new Uint8Array(size);
  const prefix = new Uint16Array(4097), suffix = new Uint8Array(4097), length = new Uint16Array(4097);
  for (let i = 0; i < 256; i++) { suffix[i] = i; length[i] = 1; }
  let next = 258, width = 9, old = -1, bits = 0, held = 0, at = 0;
  for (let i = 0; at < size;) {
    while (held < width) { if (i >= src.length) return out; bits = ((bits << 8) | src[i++]) & 0xffffff; held += 8; }
    const code = (bits >> (held - width)) & ((1 << width) - 1);
    held -= width;
    if (code === 257) break;
    if (code === 256) { next = 258; width = 9; old = -1; continue; }
    if (code > next || (old < 0 && code > 255)) throw new Error('damaged LZW data');
    const fresh = code === next; // the entry being made right now
    let c = fresh ? old : code;
    const n = length[c];
    for (let p = at + n - 1; p >= at; p--) { if (p < size) out[p] = suffix[c]; c = prefix[c]; }
    const first = out[at];
    at += n;
    if (fresh && at < size) out[at++] = first;
    if (old >= 0 && next < 4096) { prefix[next] = old; suffix[next] = first; length[next] = length[old] + 1; next++; }
    old = code;
    if (next >= (1 << width) - 1 && width < 12) width++;
  }
  return out;
}
function unPack(src, size) {
  const out = new Uint8Array(size);
  for (let i = 0, at = 0; i < src.length && at < size;) {
    const n = (src[i++] << 24) >> 24;
    if (n >= 0) { out.set(src.subarray(i, i + Math.min(n + 1, size - at)), at); i += n + 1; at += n + 1; }
    else if (n !== -128) { out.fill(src[i++], at, at + 1 - n); at += 1 - n; }
  }
  return out;
}
async function unZip(src, size) {
  const out = new Uint8Array(size);
  const reader = new Blob([src]).stream().pipeThrough(new DecompressionStream('deflate')).getReader();
  for (let at = 0; at < size;) {
    const { done, value } = await reader.read();
    if (done) break;
    out.set(value.subarray(0, size - at), at);
    at += value.length;
  }
  reader.cancel().catch(() => {});
  return out;
}

// Ink amounts (0 to 1) as they look printed; approximation of US Web Coated (SWOP), as used in pdf.js.
function inkToRgb(c, m, y, k) {
  return [
    255 + c * (-4.387332384609988 * c + 54.48615194189176 * m + 18.82290502165302 * y + 212.25662451639585 * k - 285.2331026137004) + m * (1.7149763477362134 * m - 5.6096736904047315 * y - 17.873870861415444 * k - 5.497006427196366) + y * (-2.5217340131683033 * y - 21.248923337353073 * k + 17.5119270841813) + k * (-21.86122147463605 * k - 189.48180835922747),
    255 + c * (8.841041422036149 * c + 60.118027045597366 * m + 6.871425592049007 * y + 31.159100130055922 * k - 79.2970844816548) + m * (-15.310361306967817 * m + 17.575251261109482 * y + 131.35250912493976 * k - 190.9453302588951) + y * (4.444339102852739 * y + 9.8632861493405 * k - 24.86741582555878) + k * (-20.737325471181034 * k - 187.80453709719578),
    255 + c * (0.8842522430003296 * c + 8.078677503112928 * m + 30.89978309703729 * y - 0.23883238689178934 * k - 14.183576799673286) + m * (10.49593273432072 * m + 63.02378494754052 * y + 50.606957656360734 * k - 112.23884253719248) + y * (0.03296041114873217 * y + 115.60384449646641 * k - 193.58209356861505) + k * (-22.33816807309886 * k - 180.12613974708367),
  ];
}

export async function tiffPixels(file) {
  const head = new DataView((await read(file, 0, 8)).buffer);
  const order = head.getUint16(0);
  const le = order === 0x4949;
  if ((!le && order !== 0x4d4d) || head.getUint16(2, le) !== 42) throw new Error('not a plain TIFF');
  const start = head.getUint32(4, le);
  const count = new DataView((await read(file, start, 2)).buffer).getUint16(0, le);
  const dir = new DataView((await read(file, start + 2, count * 12)).buffer);
  const tags = {};
  for (let p = 0; p < dir.byteLength; p += 12) {
    const type = dir.getUint16(p + 2, le), n = dir.getUint32(p + 4, le), step = BYTES[type];
    if (!step || n > 4e6) continue;
    tags[dir.getUint16(p, le)] = { type, n, step, at: n * step <= 4 ? start + 2 + p + 8 : dir.getUint32(p + 8, le) };
  }
  const values = async (tag, missing) => {
    const t = tags[tag];
    if (!t) { if (missing === undefined) throw new Error(`tag ${tag} is missing`); return [missing]; }
    const v = new DataView((await read(file, t.at, t.n * t.step)).buffer);
    return Array.from({ length: t.n }, (_, i) => (t.step === 1 ? v.getUint8(i) : t.step === 2 ? v.getUint16(i * 2, le) : v.getUint32(i * 4, le)));
  };
  const one = async (tag, missing) => (await values(tag, missing))[0];

  const width = await one(256), height = await one(257), kind = await one(262), packed = await one(259, 1);
  const channels = await one(277, 1), depths = await values(258, 1), depth = depths[0];
  const split = (await one(284, 1)) === 2; // one plane per colour
  const predictor = await one(317, 1);
  const rowsPerStrip = Math.min(await one(278, height), height);
  const inks = { 0: 1, 1: 1, 2: 3, 5: 4 }[kind];
  if (!width || !height || !inks || channels < inks || tags[322] || (await one(274, 1)) !== 1 || (await one(332, 1)) !== 1
    || (depth !== 8 && depth !== 16) || depths.some((d) => d !== depth)
    || ![1, 5, 8, 32946, 32773].includes(packed) || ![1, 2].includes(predictor)) throw new Error('kind of TIFF not handled');
  const offsets = await values(273), sizes = await values(279);
  const perPixel = split ? 1 : channels, bytes = depth / 8;
  const rowBytes = width * perPixel * bytes;
  const stripsPerPlane = Math.ceil(height / rowsPerStrip);
  if (offsets.length < stripsPerPlane * (split ? inks : 1)) throw new Error('strips are missing');

  // Image rows of one plane. Compressed strips are opened once, uncompressed rows read directly.
  const open = [];
  async function strip(plane, s) {
    if (open[plane]?.s === s) return open[plane].data;
    const size = Math.min(rowsPerStrip, height - s * rowsPerStrip) * rowBytes;
    if (size > MAX_STRIP) throw new Error('strip is too big');
    open[plane] = null;
    const i = plane * stripsPerPlane + s;
    const src = await read(file, offsets[i], sizes[i]);
    const data = packed === 5 ? unLzw(src, size) : packed === 32773 ? unPack(src, size) : await unZip(src, size);
    if (predictor === 2) {
      for (let r = 0; r < size; r += rowBytes) {
        if (bytes === 1) for (let x = r + perPixel; x < r + rowBytes; x++) data[x] += data[x - perPixel];
        else {
          const v = new DataView(data.buffer, r, rowBytes);
          for (let x = perPixel * 2; x < rowBytes; x += 2) v.setUint16(x, (v.getUint16(x, le) + v.getUint16(x - perPixel * 2, le)) & 0xffff, le);
        }
      }
    }
    open[plane] = { s, data };
    return data;
  }
  async function row(plane, y) {
    const s = Math.floor(y / rowsPerStrip), at = (y % rowsPerStrip) * rowBytes;
    if (packed === 1) return read(file, offsets[plane * stripsPerPlane + s] + at, rowBytes);
    return (await strip(plane, s)).subarray(at, at + rowBytes);
  }

  const scale = Math.max(1, Math.max(width, height) / LONG_SIDE);
  const w = Math.max(1, Math.round(width / scale)), h = Math.max(1, Math.round(height / scale));
  const spots = (n, i, full) => { // where picture pixel i looks in the full image
    const from = Math.floor((i * full) / n), to = Math.max(from + 1, Math.floor(((i + 1) * full) / n));
    const take = Math.min(SAMPLES, to - from);
    return Array.from({ length: take }, (_, j) => from + Math.floor(((j + 0.5) * (to - from)) / take));
  };
  const columns = Array.from({ length: w }, (_, x) => spots(w, x, width));
  const high = bytes === 2 && le ? 1 : 0; // the byte that matters in a 16-bit value
  const pixels = new Uint8ClampedArray(w * h * 4);
  const sums = new Float64Array(w * inks);
  for (let y = 0; y < h; y++) {
    sums.fill(0);
    const ys = spots(h, y, height);
    for (const from of ys) {
      const planes = split ? await Promise.all(Array.from({ length: inks }, (_, i) => row(i, from))) : [await row(0, from)];
      for (let x = 0; x < w; x++) for (const cx of columns[x]) for (let i = 0; i < inks; i++) {
        sums[x * inks + i] += split ? planes[i][cx * bytes + high] : planes[0][(cx * perPixel + i) * bytes + high];
      }
    }
    for (let x = 0; x < w; x++) {
      const n = ys.length * columns[x].length, v = (i) => sums[x * inks + i] / n, p = (y * w + x) * 4;
      const rgb = kind === 5 ? inkToRgb(v(0) / 255, v(1) / 255, v(2) / 255, v(3) / 255)
        : kind === 2 ? [v(0), v(1), v(2)] : Array(3).fill(kind ? v(0) : 255 - v(0));
      pixels.set([...rgb, 255], p);
    }
  }
  return { w, h, pixels };
}

if (typeof WorkerGlobalScope !== 'undefined') {
  self.onmessage = async ({ data }) => {
    try {
      const { w, h, pixels } = await tiffPixels(data);
      const canvas = new OffscreenCanvas(w, h);
      canvas.getContext('2d').putImageData(new ImageData(pixels, w, h), 0, 0);
      self.postMessage(await canvas.convertToBlob({ type: 'image/jpeg', quality: 0.85 }));
    } catch (e) {
      self.postMessage(null);
      console.warn('No picture made here:', e?.message);
    }
  };
}
