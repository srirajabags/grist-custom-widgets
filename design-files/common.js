// Shared by upload.html and download.html. The viewer's Grist access token goes
// to our proxy, and Grist itself decides what that person may do.
export const PROXY = 'https://custom-widgets-proxy-production.up.railway.app';
const API = `${PROXY}/design-files/`;

// Text only, never innerHTML: file and shop names are typed by people.
export function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === undefined || v === null || v === false) continue;
    if (k.startsWith('on')) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? '' : v);
  }
  node.append(...children.flat().filter((c) => c !== null && c !== undefined && c !== false));
  return node;
}
export const size = (b) => !b ? '' : b < 1048576 ? `${Math.max(1, Math.round(b / 1024))} KB` : `${(b / 1048576).toFixed(1)} MB`;

export async function api(path, body, { headers, method = 'POST', raw } = {}) {
  if (!headers) {
    // Not a read-only token: Grist treats its holder as a viewer, so rules such
    // as "user.Access in [OWNER]" would wrongly refuse them.
    const { token } = await grist.docApi.getAccessToken({ readOnly: false });
    headers = { Authorization: `Bearer ${token}` };
  }
  let res;
  try {
    res = await fetch(API + path, {
      method,
      headers: { ...headers, ...(body ? { 'Content-Type': body.type === 'image/jpeg' ? body.type : 'application/json' } : {}) },
      body: body instanceof Blob ? body : body ? JSON.stringify(body) : undefined,
    });
  } catch {
    throw Object.assign(new Error('Could not connect. Check the internet and try again.'), { offline: true });
  }
  if (raw && res.ok) return res;
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw Object.assign(new Error(data.error || 'Something went wrong. Please try again.'), { status: res.status });
  return data;
}

// Calls onRow({table, rowId}) for the selected row, or onRow(null).
// Reads Grist's messages directly: grist.onRecord says nothing when the linked
// table has no row selected, which left the widget on the row before it.
export function watchRow(onRow) {
  grist.on('message', ({ tableId, rowId }) => {
    if (!tableId) return; // about something else, such as the theme
    onRow(Number.isInteger(rowId) && rowId > 0 ? { table: tableId, rowId } : null);
  });
  grist.ready({ requiredAccess: 'full' });
}
