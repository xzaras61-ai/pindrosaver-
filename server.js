'use strict';
/*
  Pindro server: serves index.html and provides the two endpoints the page calls:
    POST /api/download   { url }  -> JSON with preview info + download link
    GET  /api/file?u=... -> streams the Pinterest media file as a download
  No npm packages needed. Requires Node 18 or newer.
*/
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { Readable, pipeline } = require('stream');

const PORT = process.env.PORT || 3000;
const ROOT = __dirname;
const UA =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36';

// Same rules as the page's own JavaScript.
const PIN_HOST = /^(?:[a-z0-9-]+\.)*(?:pin\.it|pinterest\.(?:com|co\.[a-z]{2}|com\.[a-z]{2}|[a-z]{2}))$/i;
const MEDIA_HOST = /(^|\.)pinimg\.com$/i;

const VIEWS = new Set([
  'privacy-policy', 'terms-of-use', 'about-us', 'contact-us', 'disclaimer', 'dmca',
  'download-pinterest-video-iphone', 'download-pinterest-video-android', 'download-pinterest-video-pc',
  'pinterest-download-not-working', 'download-pinterest-images', 'copy-pinterest-link',
  'where-pinterest-downloads-go', 'pinterest-video-image-downloader', 'why-use-pindro'
]);

// The messages people see under the Download button.
const MSG = {
  badLink: 'Paste a valid Pinterest link first (pinterest.com or pin.it).',
  notPin: "This link doesn't point to a Pinterest pin. Copy the pin's link and try again.",
  private: 'This pin is private or no longer available.',
  upstream: 'Pinterest did not respond. Please try again in a moment.',
  noMedia: 'This pin has no downloadable video or image.',
  noVideo: 'Could not get this video. Please try again.',
  rate: 'Too many downloads. Please wait a minute and try again.',
  file: 'Could not download this file. Please try again.'
};

class PinError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

/* ---------- small helpers ---------- */
const log = (...a) => console.log(new Date().toISOString(), ...a);

function json(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff'
  });
  res.end(body);
}

function readBody(req, max = 4096) {
  return new Promise((resolve, reject) => {
    let n = 0;
    const chunks = [];
    req.on('data', d => {
      n += d.length;
      if (n > max) { reject(new Error('too large')); req.destroy(); return; }
      chunks.push(d);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

function clientIp(req) {
  const x = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  return x || req.socket.remoteAddress || 'unknown';
}

function makeLimiter(max) {
  const hits = new Map();
  setInterval(() => {
    const now = Date.now();
    for (const [k, a] of hits) if (!a.length || now - a[a.length - 1] >= 60000) hits.delete(k);
  }, 60000).unref();
  return ip => {
    const now = Date.now();
    const a = (hits.get(ip) || []).filter(t => now - t < 60000);
    if (a.length >= max) { hits.set(ip, a); return true; }
    a.push(now);
    hits.set(ip, a);
    return false;
  };
}
const dlLimited = makeLimiter(30);   // 30 link lookups per minute per visitor (as promised on the page)
const fileLimited = makeLimiter(60); // file downloads per minute per visitor
const checkLimited = makeLimiter(8);  // pin checks per minute per visitor

const decodeEntities = s =>
  String(s).replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&#39;|&#x27;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>');

const clip = (s, n) => {
  s = String(s || '').replace(/\s+/g, ' ').trim();
  return s.length > n ? s.slice(0, n - 1).trimEnd() + '\u2026' : s;
};

function mediaHostOk(u) {
  try {
    const x = new URL(u);
    return x.protocol === 'https:' && !x.username && !x.password && (!x.port || x.port === '443') && MEDIA_HOST.test(x.hostname);
  } catch (e) { return false; }
}

// Fetch that follows redirects by hand and only ever visits allowed hosts.
async function fetchFollow(url, opts, hostOk, hops = 5) {
  let cur = url;
  for (let i = 0; i <= hops; i++) {
    const u = new URL(cur);
    if (u.protocol === 'http:') u.protocol = 'https:';
    if (u.protocol !== 'https:' || u.username || u.password || (u.port && u.port !== '443') || !hostOk(u.hostname)) {
      throw new Error('host not allowed');
    }
    const res = await fetch(u.toString(), { ...opts, redirect: 'manual' });
    const loc = res.headers.get('location');
    if (res.status >= 300 && res.status < 400 && loc) {
      if (res.body) res.body.cancel().catch(() => {});
      cur = new URL(loc, u).toString();
      continue;
    }
    return res;
  }
  throw new Error('too many redirects');
}

/* ---------- finding the pin ---------- */
function cleanLink(raw) {
  let t = String(raw || '').slice(0, 2048);
  const m = t.match(/https?:\/\/[^\s]+/i) || t.match(/(?:[\w-]+\.)+[a-z]{2,}\/[^\s]*/i);
  if (!m) return '';
  const u = m[0].replace(/[)\]}>.,;!?'"]+$/, '');
  const f = /^https?:\/\//i.test(u) ? u : 'https://' + u;
  try {
    const x = new URL(f);
    if (x.username || x.password || !PIN_HOST.test(x.hostname)) return '';
    return x.toString();
  } catch (e) { return ''; }
}

function pinIdFrom(u) {
  const m = u.pathname.match(/\/pin\/(?:[^/]*?--)?(\d{5,})/);
  return m ? m[1] : null;
}

async function resolvePinId(link) {
  let cur = link;
  for (let i = 0; i < 6; i++) {
    const u = new URL(cur);
    if (u.protocol === 'http:') u.protocol = 'https:';
    if (!PIN_HOST.test(u.hostname) || u.username || u.password) return null;
    const direct = pinIdFrom(u);
    if (direct) return direct;
    const res = await fetch(u.toString(), {
      headers: { 'user-agent': UA, 'accept-language': 'en-US,en;q=0.9' },
      redirect: 'manual',
      signal: AbortSignal.timeout(8000)
    });
    const loc = res.headers.get('location');
    if (res.status >= 300 && res.status < 400 && loc) {
      if (res.body) res.body.cancel().catch(() => {});
      cur = new URL(loc, u).toString();
      continue;
    }
    if (!res.ok) { if (res.body) res.body.cancel().catch(() => {}); return null; }
    const html = (await res.text()).slice(0, 600000);
    const m = html.match(/pinterest\.[a-z.]+\/pin\/(?:[^/"'?\s]*?--)?(\d{5,})/i);
    return m ? m[1] : null;
  }
  return null;
}

/* ---------- reading pin data ---------- */
function walk(root, fn, budget = 300000) {
  const q = [root];
  for (let i = 0; i < q.length && i < budget; i++) {
    const o = q[i];
    if (!o || typeof o !== 'object') continue;
    if (!Array.isArray(o)) fn(o);
    for (const k in o) { const v = o[k]; if (v && typeof v === 'object') q.push(v); }
  }
}

function findPinNode(root, id) {
  let found = null;
  const q = [root];
  for (let i = 0; i < q.length && i < 300000 && !found; i++) {
    const o = q[i];
    if (!o || typeof o !== 'object') continue;
    if (!Array.isArray(o) && String(o.id) === id && (o.images || o.videos || o.story_pin_data || o.carousel_data)) { found = o; break; }
    for (const k in o) { const v = o[k]; if (v && typeof v === 'object') q.push(v); }
  }
  return found;
}

// Pinterest stores each file under a path like ab/cd/ef/<32 hex characters>.
// A video and its cover picture share that key, which lets us match them.
const KEY_RE = /([0-9a-f]{2}\/[0-9a-f]{2}\/[0-9a-f]{2}\/[0-9a-f]{32})/i;
const keyOf = u => { const m = String(u || '').match(KEY_RE); return m ? m[1].toLowerCase() : ''; };
const isVideoThumb = u => /\/videos\/thumbnails\//i.test(String(u || ''));
const isMp4 = u => /\.mp4(\?|#|$)/i.test(String(u || ''));
const isHls = u => /\.m3u8/i.test(String(u || ''));
const qualityOfUrl = u => { const m = String(u || '').match(/\/(\d{3,4})p\//); return m ? +m[1] : 0; };

// Highest quality first. 1080p is tried first and only used if the file really exists.
const QUALITIES = ['1080p', '720p'];
function derivedFromHls(u) {
  const base = String(u).replace(/\.m3u8.*$/i, '.mp4');
  if (!/\/hls\//.test(base)) return mediaHostOk(base) ? [base] : [];
  return QUALITIES.map(q => base.replace(/\/hls\//, '/' + q + '/')).filter(mediaHostOk);
}
function derivedFromKey(key) {
  return key ? QUALITIES.map(q => 'https://v1.pinimg.com/videos/mc/' + q + '/' + key + '.mp4') : [];
}

function videoScore(c) {
  let a = (+c.w || 0) * (+c.h || 0);
  if (!a) {
    const p = qualityOfUrl(c.url) || (String(c.key || '').match(/(\d{3,4})P/i) || [])[1] || 0;
    a = p * p * 16 / 9;
  }
  return a;
}

function pickVideo(lists) {
  const cands = [];
  for (const vl of lists) {
    for (const key of Object.keys(vl)) {
      const v = vl[key];
      if (!v || typeof v.url !== 'string' || !mediaHostOk(v.url)) continue;
      cands.push({ key, url: v.url, w: +v.width || 0, h: +v.height || 0, dur: +v.duration || 0, thumb: v.thumbnail || '' });
    }
  }
  const byBest = (a, b) => videoScore(b) - videoScore(a);
  const direct = cands.filter(c => isMp4(c.url)).sort(byBest)[0] || null;
  const hls = cands.filter(c => isHls(c.url)).sort(byBest)[0] || null;
  return { direct, hls };
}

function pickImage(images) {
  if (!images || typeof images !== 'object') return '';
  if (images.orig && images.orig.url) return images.orig.url;
  let best = null;
  for (const k of Object.keys(images)) {
    const v = images[k];
    if (v && typeof v.url === 'string' && (!best || (+v.width || 0) > (+best.width || 0))) best = v;
  }
  return best ? best.url : '';
}

function pickThumb(images) {
  if (!images || typeof images !== 'object') return '';
  for (const k of ['736x', '564x', '474x', 'orig']) if (images[k] && images[k].url) return images[k].url;
  return pickImage(images);
}

const firstStr = (...a) => { for (const s of a) if (typeof s === 'string' && s.trim()) return s; return ''; };

const emptyInfo = () => ({
  isVideo: false, title: '', descLine: '', creator: '', duration: 0, thumb: '', imageUrl: '',
  videoUrl: '', derivedList: [], fromNode: false
});

function mergeInfo(a, b) {
  if (!a) return b;
  if (!b) return a;
  return {
    isVideo: a.isVideo || b.isVideo,
    title: a.title || b.title,
    descLine: a.descLine || b.descLine,
    creator: a.creator || b.creator,
    duration: a.duration || b.duration,
    thumb: a.thumb || b.thumb,
    imageUrl: a.imageUrl || b.imageUrl,
    videoUrl: a.videoUrl || b.videoUrl,
    derivedList: a.derivedList.length ? a.derivedList : b.derivedList,
    fromNode: a.fromNode || b.fromNode
  };
}

// The pin's own title, wherever the pin keeps it. Never the description, the creator or a page name.
function titleOf(node) {
  const meta = node && node.story_pin_data && node.story_pin_data.metadata;
  const t = firstStr(node.title, node.grid_title, node.closeup_unified_title, node.seo_title, meta && meta.pin_title);
  return String(t || '').replace(/\s*[|\u2013-]\s*Pinterest\s*$/i, '').trim();
}

// First line of the pin's own description (used only when the pin has no title at all).
function descLineOf(node) {
  const d = typeof (node && node.description) === 'string' ? node.description : '';
  const line = d.split(/\r?\n/).map(s => s.trim()).find(Boolean) || '';
  return clip(line, 300);
}

function extractFromNode(node) {
  const lists = [];
  walk(node, o => { if (o.video_list && typeof o.video_list === 'object' && !Array.isArray(o.video_list)) lists.push(o.video_list); });
  const { direct, hls } = pickVideo(lists);

  let image = pickImage(node.images);
  let thumb = pickThumb(node.images);
  if (!image) {
    walk(node, o => {
      if (!image && o.images && typeof o.images === 'object' && !Array.isArray(o.images)) {
        const c = pickImage(o.images);
        if (c) { image = c; thumb = pickThumb(o.images); }
      }
    });
  }

  const who = node.pinner || node.origin_pinner || node.native_creator || {};
  const title = titleOf(node);
  let dur = (direct || hls || {}).dur || 0;
  if (!dur && node.story_pin_data && node.story_pin_data.total_video_duration) dur = +node.story_pin_data.total_video_duration || 0;

  const info = emptyInfo();
  info.fromNode = true;
  info.isVideo = !!(direct || hls || node.videos || node.is_video || node.story_pin_data || isVideoThumb(image) || isVideoThumb(thumb));
  info.title = clip(title, 300);
  info.descLine = descLineOf(node);
  info.creator = clip(who.full_name || who.username || '', 80);
  info.duration = dur > 1000 ? Math.round(dur / 1000) : Math.round(dur);
  info.thumb = thumb || (direct && direct.thumb) || '';
  info.imageUrl = image;
  info.videoUrl = direct ? direct.url : '';
  if (!direct && hls) info.derivedList = derivedFromHls(hls.url);
  if (info.isVideo && !info.videoUrl && !info.derivedList.length) {
    const k = keyOf(isVideoThumb(image) ? image : (isVideoThumb(thumb) ? thumb : ''));
    info.derivedList = derivedFromKey(k);
  }
  return info;
}

function metaContent(html, prop) {
  const a = new RegExp('<meta[^>]+(?:property|name)=["\']' + prop + '["\'][^>]*content=["\']([^"\']*)["\']', 'i');
  const b = new RegExp('<meta[^>]+content=["\']([^"\']*)["\'][^>]+(?:property|name)=["\']' + prop + '["\']', 'i');
  const m = html.match(a) || html.match(b);
  return m ? decodeEntities(m[1]) : '';
}

function videoUrlsIn(text) {
  const out = [];
  const re = /https:\/\/[a-z0-9.-]*pinimg\.com\/videos\/[^"'\s<>\\)]+?\.(?:mp4|m3u8)/gi;
  let m;
  while ((m = re.exec(text))) out.push(m[0]);
  return out;
}

function extractFromHtml(html, id) {
  let info = emptyInfo();
  const flat = html.replace(/\\u002F/gi, '/').replace(/\\\//g, '/').replace(/&amp;/g, '&');

  // 1) JSON blocks inside the page (including the video structured data)
  const re = /<script[^>]*>([\s\S]*?)<\/script>/gi;
  let m;
  while ((m = re.exec(html))) {
    const body = m[1].trim();
    if ((body[0] !== '{' && body[0] !== '[') || body.length > 4000000) continue;
    let j;
    try { j = JSON.parse(body); } catch (e) { continue; }
    const node = findPinNode(j, id);
    if (node) info = mergeInfo(info, extractFromNode(node));
    walk(j, o => {
      if (!o['@type'] || !/VideoObject/i.test(String(o['@type']))) return;
      const u = o.contentUrl || o.embedUrl;
      if (typeof u !== 'string') return;
      if (isMp4(u) && mediaHostOk(u) && !info.videoUrl) { info.videoUrl = u; info.isVideo = true; }
      else if (isHls(u) && mediaHostOk(u) && !info.derivedList.length) { info.derivedList = derivedFromHls(u); info.isVideo = true; }
    }, 50000);
  }

  // 2) meta tags
  for (const p of ['og:video:secure_url', 'og:video:url', 'og:video', 'twitter:player:stream']) {
    const v = metaContent(html, p);
    if (!v) continue;
    info.isVideo = true;
    if (isMp4(v) && mediaHostOk(v) && !info.videoUrl) info.videoUrl = v;
    else if (isHls(v) && mediaHostOk(v) && !info.derivedList.length) info.derivedList = derivedFromHls(v);
  }
  if (/video/i.test(metaContent(html, 'og:type'))) info.isVideo = true;
  if (/player/i.test(metaContent(html, 'twitter:card'))) info.isVideo = true;
  const og = metaContent(html, 'og:image');
  if (!info.imageUrl) info.imageUrl = og;
  if (!info.thumb) info.thumb = og;
  if (isVideoThumb(og) || isVideoThumb(info.imageUrl)) info.isVideo = true;

  // 3) a video file that shares its storage key with this pin's cover picture
  const key = keyOf(info.imageUrl) || keyOf(og);
  if (!info.videoUrl && key) {
    const urls = videoUrlsIn(flat).filter(u => keyOf(u) === key && mediaHostOk(u));
    const mp4 = urls.filter(isMp4).sort((a, b) => qualityOfUrl(b) - qualityOfUrl(a))[0];
    if (mp4) { info.videoUrl = mp4; info.isVideo = true; }
    else {
      const h = urls.find(isHls);
      if (h) { info.derivedList = derivedFromHls(h); info.isVideo = true; }
    }
  }
  if (info.isVideo && !info.videoUrl && !info.derivedList.length && key && (isVideoThumb(info.imageUrl) || isVideoThumb(og))) {
    info.derivedList = derivedFromKey(key);
  }
  return info;
}

/* ---------- talking to Pinterest ---------- */
// Returns { state: 'ok' | 'notfound' | 'error' | 'empty', node? }
async function apiPin(id, fieldSet) {
  const data = JSON.stringify({ options: { id, field_set_key: fieldSet, noCache: true, fetch_visual_search_objects: false }, context: {} });
  const url =
    'https://www.pinterest.com/resource/PinResource/get/?source_url=' + encodeURIComponent('/pin/' + id + '/') +
    '&data=' + encodeURIComponent(data) + '&_=' + Date.now();
  const res = await fetch(url, {
    headers: {
      'user-agent': UA,
      'accept': 'application/json, text/javascript, */*, q=0.01',
      'accept-language': 'en-US,en;q=0.9',
      'x-requested-with': 'XMLHttpRequest',
      'x-pinterest-appstate': 'active',
      'referer': 'https://www.pinterest.com/'
    },
    signal: AbortSignal.timeout(8000)
  });
  if (res.status === 404 || res.status === 410) { if (res.body) res.body.cancel().catch(() => {}); return { state: 'notfound' }; }
  if (!res.ok) { if (res.body) res.body.cancel().catch(() => {}); return { state: 'error' }; }
  let j;
  try { j = await res.json(); } catch (e) { return { state: 'error' }; }
  const rr = j && j.resource_response;
  const d = rr && rr.data;
  if (d && typeof d === 'object' && !Array.isArray(d) && Object.keys(d).length > 2) return { state: 'ok', node: d };
  const code = rr && (rr.http_status || (rr.error && rr.error.http_status));
  const text = rr && rr.error ? JSON.stringify(rr.error) : '';
  if (code === 404 || code === 410 || /not.?found/i.test(text)) return { state: 'notfound' };
  return { state: 'empty' };
}

// The public widget data that Pinterest uses for embedded pins.
async function pidgetPin(id) {
  const res = await fetch('https://widgets.pinterest.com/v3/pidgets/pins/info/?pin_ids=' + encodeURIComponent(id), {
    headers: { 'user-agent': UA, 'accept': 'application/json', 'accept-language': 'en-US,en;q=0.9' },
    signal: AbortSignal.timeout(7000)
  });
  if (res.status === 404 || res.status === 410) { if (res.body) res.body.cancel().catch(() => {}); return { state: 'notfound' }; }
  if (!res.ok) { if (res.body) res.body.cancel().catch(() => {}); return { state: 'error' }; }
  let j;
  try { j = await res.json(); } catch (e) { return { state: 'error' }; }
  const d = j && Array.isArray(j.data) ? j.data[0] : null;
  if (d && typeof d === 'object') return { state: 'ok', node: d };
  return { state: 'empty' };
}

// Returns { state: 'ok' | 'notfound' | 'error', html? }
async function htmlPin(id) {
  const res = await fetch('https://www.pinterest.com/pin/' + id + '/', {
    headers: {
      'user-agent': UA,
      'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
      'accept-language': 'en-US,en;q=0.9'
    },
    redirect: 'follow',
    signal: AbortSignal.timeout(9000)
  });
  if (res.status === 404 || res.status === 410) { if (res.body) res.body.cancel().catch(() => {}); return { state: 'notfound' }; }
  if (!res.ok) { if (res.body) res.body.cancel().catch(() => {}); return { state: 'error' }; }
  return { state: 'ok', html: (await res.text()).slice(0, 3000000) };
}

// A quick check that a guessed or upgraded URL really exists and is the right kind of file.
async function exists(u, kind) {
  try {
    const r = await fetch(u, {
      headers: { 'user-agent': UA, range: 'bytes=0-0', referer: 'https://www.pinterest.com/' },
      signal: AbortSignal.timeout(6000)
    });
    if (r.body) r.body.cancel().catch(() => {});
    const ct = r.headers.get('content-type') || '';
    const typeOk = kind === 'video' ? /^video\/|octet-stream/i.test(ct) : /^image\/|octet-stream/i.test(ct);
    return (r.status === 200 || r.status === 206) && typeOk;
  } catch (e) { return false; }
}

const cache = new Map(); // pin id -> { t, data }
const CACHE_MS = 10 * 60 * 1000;

function fileLink(mediaUrl, id) {
  let ext = (mediaUrl.match(/\.([a-z0-9]{2,4})(?:[?#]|$)/i) || [])[1] || 'bin';
  ext = ext.toLowerCase();
  return '/api/file?u=' + encodeURIComponent(mediaUrl) + '&n=' + encodeURIComponent('pindro-' + id + '.' + ext);
}

// Look for the biggest original picture. Pinterest keeps it in /originals/.
async function bestImage(url) {
  if (/\/originals\//.test(url)) return url;
  const base = url.replace(/\/\d+x\d*\//, '/originals/');
  if (base === url) return url;
  const stem = base.replace(/\.[a-z0-9]{2,4}$/i, '');
  const tries = [base, stem + '.png', stem + '.gif'];
  const list = [...new Set(tries)].filter(mediaHostOk);
  const oks = await Promise.all(list.map(u => exists(u, 'image')));
  const i = oks.indexOf(true);
  return i >= 0 ? list[i] : url;
}

async function getPin(id) {
  const hit = cache.get(id);
  if (hit && Date.now() - hit.t < CACHE_MS) return hit.data;

  const seen = { ok: 0, notfound: 0, error: 0 };
  let info = null;
  const note = r => { seen[r.state === 'ok' ? 'ok' : r.state === 'notfound' ? 'notfound' : 'error']++; };

  const t0 = Date.now();
  // The small widget request goes out together with the first data request.
  const pWidget = pidgetPin(id).catch(e => { log('widget failed:', e.message); return { state: 'error' }; });
  // The big pin page is only fetched if the quick requests did not give us a video.
  let pPage = null;
  const getPage = () => pPage || (pPage = htmlPin(id).catch(e => { log('page failed:', e.message); return { state: 'error' }; }));

  for (const fieldSet of ['auth_web_main_pin', 'unauth_react_main_pin']) {
    let r;
    try { r = await apiPin(id, fieldSet); } catch (e) { log('api failed:', e.message); r = { state: 'error' }; }
    note(r);
    if (r.state === 'ok') {
      info = mergeInfo(info, extractFromNode(r.node));
      if (info.videoUrl) break;
    } else if (r.state === 'notfound') break;
  }

  if (!info || !info.videoUrl) {
    const w = await pWidget;
    note(w.state === 'notfound' ? { state: 'error' } : w); // the widget saying "not found" is not proof that the pin is private
    if (w.state === 'ok') info = mergeInfo(info, extractFromNode(w.node));
  }

  if (!info || !info.videoUrl) {
    const h = await getPage();
    note(h);
    if (h.state === 'ok') info = mergeInfo(info, extractFromHtml(h.html, id));
  }

  if (!info) {
    if (seen.notfound > 0) throw new PinError(404, MSG.private);
    throw new PinError(502, MSG.upstream);
  }

  // Find a real video file. Never fall back to the cover picture for a video.
  let videoUrl = info.videoUrl;
  if (!videoUrl) {
    const oks = await Promise.all(info.derivedList.map(u => exists(u, 'video')));
    const i = oks.indexOf(true);
    if (i >= 0) videoUrl = info.derivedList[i];
  }

  if (!info.title) {
    const w = await pWidget;
    if (w.state === 'ok') { const wi = extractFromNode(w.node); if (wi.title) info.title = wi.title; if (!info.descLine) info.descLine = wi.descLine; }
  }
  if (!info.title && info.descLine) info.title = info.descLine;

  let data;
  if (videoUrl && mediaHostOk(videoUrl)) {
    const dl = fileLink(videoUrl, id);
    data = {
      type: 'video',
      title: info.title,
      creator: info.creator,
      duration: info.duration,
      thumb: mediaHostOk(info.thumb) ? info.thumb : '',
      preview: videoUrl,
      variants: [{ tier: 'HD', download: dl }],
      download: dl
    };
  } else if (info.isVideo) {
    throw new PinError(502, MSG.noVideo);
  } else if (info.imageUrl && mediaHostOk(info.imageUrl)) {
    const image = await bestImage(info.imageUrl);
    const dl = fileLink(image, id);
    data = {
      type: 'image',
      title: info.title,
      creator: info.creator,
      duration: 0,
      thumb: mediaHostOk(info.thumb) ? info.thumb : image,
      preview: '',
      variants: [{ tier: 'HD', download: dl }],
      download: dl
    };
  } else if (info.fromNode) {
    throw new PinError(404, MSG.noMedia);
  } else if (seen.notfound > 0) {
    throw new PinError(404, MSG.private);
  } else {
    throw new PinError(502, MSG.upstream);
  }

  cache.set(id, { t: Date.now(), data });
  if (cache.size > 300) cache.delete(cache.keys().next().value);
  log('pin ' + data.type + ' found in ' + (Date.now() - t0) + 'ms');
  return data;
}

/* ---------- checking tool (shows what Pinterest sends back for a pin) ---------- */
function describeNode(node) {
  if (!node || typeof node !== 'object') return null;
  const lists = [];
  walk(node, o => {
    if (o.video_list && typeof o.video_list === 'object' && !Array.isArray(o.video_list)) {
      lists.push(Object.keys(o.video_list).map(k => { const v = o.video_list[k] || {}; return { k, w: v.width, h: v.height, url: v.url }; }));
    }
  });
  return {
    keys: Object.keys(node).slice(0, 70),
    is_video: node.is_video,
    videos_is: node.videos === null ? 'null' : typeof node.videos,
    story_pin_data: !!node.story_pin_data,
    carousel_data: !!node.carousel_data,
    images: node.images ? Object.keys(node.images).map(k => ({ k, url: node.images[k] && node.images[k].url })).slice(0, 8) : null,
    video_lists: lists.slice(0, 3),
    title: clip(firstStr(node.title, node.grid_title, node.seo_title, node.description), 80)
  };
}

async function rawGet(url, headers) {
  const o = {};
  try {
    const r = await fetch(url, { headers, redirect: 'follow', signal: AbortSignal.timeout(9000) });
    o.status = r.status;
    o.text = (await r.text()).slice(0, 3000000);
  } catch (e) { o.error = String((e && e.message) || e); }
  return o;
}

async function checkPin(id) {
  const out = { pin_id: id, node_version: process.version, sources: {} };
  const apiHeaders = {
    'user-agent': UA, 'accept': 'application/json, text/javascript, */*, q=0.01', 'accept-language': 'en-US,en;q=0.9',
    'x-requested-with': 'XMLHttpRequest', 'x-pinterest-appstate': 'active', 'referer': 'https://www.pinterest.com/'
  };
  for (const fieldSet of ['auth_web_main_pin', 'unauth_react_main_pin']) {
    const data = JSON.stringify({ options: { id, field_set_key: fieldSet, noCache: true, fetch_visual_search_objects: false }, context: {} });
    const url = 'https://www.pinterest.com/resource/PinResource/get/?source_url=' + encodeURIComponent('/pin/' + id + '/') + '&data=' + encodeURIComponent(data) + '&_=' + Date.now();
    const r = await rawGet(url, apiHeaders);
    const s = { status: r.status, error: r.error };
    try { const j = JSON.parse(r.text); const rr = j.resource_response || {}; s.http_status = rr.http_status; s.has_data = !!rr.data; s.node = describeNode(rr.data); if (!rr.data) s.error_info = clip(JSON.stringify(rr.error || rr.message || ''), 200); }
    catch (e) { if (r.text) s.not_json = clip(r.text, 120); }
    out.sources['api_' + fieldSet] = s;
  }
  {
    const r = await rawGet('https://widgets.pinterest.com/v3/pidgets/pins/info/?pin_ids=' + encodeURIComponent(id), { 'user-agent': UA, 'accept': 'application/json' });
    const s = { status: r.status, error: r.error };
    try { const j = JSON.parse(r.text); s.api_status = j.status; s.node = describeNode(Array.isArray(j.data) ? j.data[0] : null); }
    catch (e) { if (r.text) s.not_json = clip(r.text, 120); }
    out.sources.widget = s;
  }
  {
    const r = await rawGet('https://www.pinterest.com/pin/' + id + '/', { 'user-agent': UA, 'accept': 'text/html,application/xhtml+xml', 'accept-language': 'en-US,en;q=0.9' });
    const s = { status: r.status, error: r.error };
    if (r.text) {
      const html = r.text;
      const flat = html.replace(/\\u002F/gi, '/').replace(/\\\//g, '/').replace(/&amp;/g, '&');
      s.length = html.length;
      s.og_image = metaContent(html, 'og:image');
      s.og_video = metaContent(html, 'og:video') || metaContent(html, 'og:video:url');
      s.og_type = metaContent(html, 'og:type');
      s.twitter_card = metaContent(html, 'twitter:card');
      s.twitter_player_stream = metaContent(html, 'twitter:player:stream');
      s.has_pws_json = /__PWS_/.test(html);
      s.ld_json_blocks = (html.match(/application\/ld\+json/g) || []).length;
      s.video_urls_in_page = [...new Set(videoUrlsIn(flat))].slice(0, 6);
      let found = null;
      const re = /<script[^>]*>([\s\S]*?)<\/script>/gi; let m;
      while ((m = re.exec(html)) && !found) {
        const body = m[1].trim();
        if ((body[0] !== '{' && body[0] !== '[') || body.length > 4000000) continue;
        try { found = findPinNode(JSON.parse(body), id); } catch (e) { /* next */ }
      }
      s.pin_node_in_page = describeNode(found);
      s.looks_like_login_wall = /log in|sign up/i.test(html.slice(0, 20000)) && !found;
    }
    out.sources.page = s;
  }
  return out;
}

/* ---------- routes ---------- */
async function handleDownload(req, res) {
  if (dlLimited(clientIp(req))) return json(res, 429, { error: MSG.rate });

  let body;
  try { body = JSON.parse(await readBody(req)); } catch (e) { return json(res, 400, { error: 'Invalid request.' }); }

  const link = cleanLink(body && body.url);
  if (!link) return json(res, 400, { error: MSG.badLink });

  let id = null;
  try { id = await resolvePinId(link); } catch (e) { log('resolve failed:', e.message); return json(res, 502, { error: MSG.upstream }); }
  if (!id) return json(res, 400, { error: MSG.notPin });

  try {
    json(res, 200, await getPin(id));
  } catch (e) {
    if (e instanceof PinError) return json(res, e.status, { error: e.message });
    log('getPin failed:', e && e.message);
    json(res, 502, { error: MSG.upstream });
  }
}

async function handleFile(req, res, url) {
  if (fileLimited(clientIp(req))) return json(res, 429, { error: MSG.rate });

  const u = url.searchParams.get('u') || '';
  if (u.length > 4000 || !mediaHostOk(u)) return json(res, 400, { error: 'Invalid file link.' });

  let name = String(url.searchParams.get('n') || 'pindro-file').replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 80);
  if (!name || name[0] === '.') name = 'pindro-file';

  const headers = { 'user-agent': UA, referer: 'https://www.pinterest.com/', accept: '*/*' };
  const range = req.headers.range;
  if (range && /^bytes=\d*-\d*$/.test(range)) headers.range = range;

  const ac = new AbortController();
  res.on('close', () => ac.abort());
  const timer = setTimeout(() => ac.abort(), 15000); // limit for getting the first response only

  let up;
  try {
    up = await fetchFollow(u, { headers, signal: ac.signal }, h => MEDIA_HOST.test(h));
  } catch (e) {
    clearTimeout(timer);
    return json(res, 502, { error: MSG.file });
  }
  clearTimeout(timer);

  const ct = up.headers.get('content-type') || 'application/octet-stream';
  const wantsVideo = /\.mp4$/i.test(name);
  const typeOk = wantsVideo ? /^video\/|octet-stream/i.test(ct) : /^(video|image)\/|octet-stream/i.test(ct);
  if ((up.status !== 200 && up.status !== 206) || !typeOk) {
    if (up.body) up.body.cancel().catch(() => {});
    return json(res, 502, { error: MSG.file });
  }

  const h = {
    'Content-Type': ct,
    'Content-Disposition': 'attachment; filename="' + name + '"',
    'Accept-Ranges': 'bytes',
    'Cache-Control': 'private, no-store',
    'X-Content-Type-Options': 'nosniff'
  };
  const cl = up.headers.get('content-length');
  const cr = up.headers.get('content-range');
  if (cl && !up.headers.get('content-encoding')) h['Content-Length'] = cl;
  if (cr) h['Content-Range'] = cr;
  res.writeHead(up.status, h);
  pipeline(Readable.fromWeb(up.body), res, () => {});
}

/* ---------- static files ---------- */
const INDEX_PATH = path.join(ROOT, 'index.html');
let BASE_HTML = '';
let PAGES = {};            // page name -> { path, title, desc }
let SITE_MODIFIED = '';    // date of the last change of index.html (for the sitemap)
const pageCache = new Map(); // origin|page -> { raw, gz }

const escAttr = s => String(s).replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const stripTags = s => String(s).replace(/<[^>]+>/g, '').replace(/&amp;/g, '&').replace(/&#39;/g, "'").replace(/&quot;/g, '"').replace(/\s+/g, ' ').trim();

function loadIndex() {
  BASE_HTML = fs.readFileSync(INDEX_PATH, 'utf8');
  SITE_MODIFIED = fs.statSync(INDEX_PATH).mtime.toISOString().slice(0, 10);
  pageCache.clear();

  // The home page uses the title and description written in the page head.
  const homeTitle = stripTags((BASE_HTML.match(/<title>([\s\S]*?)<\/title>/) || [, 'Pindro'])[1]);
  const homeDesc = stripTags(((BASE_HTML.match(/<meta name="description" content="([^"]*)">/) || [, ''])[1]));
  // The other pages use the same descriptions that the page itself uses.
  let DESC = {};
  const dm = BASE_HTML.match(/const DESC=(\{[\s\S]*?\});/);
  if (dm) { try { DESC = new Function('return ' + dm[1])(); } catch (e) { DESC = {}; } }

  PAGES = { home: { path: '/', title: homeTitle, desc: homeDesc } };
  for (const name of VIEWS) {
    const k = BASE_HTML.indexOf('id="v-' + name + '"');
    let h1 = '';
    if (k > 0) { const m = BASE_HTML.slice(k, k + 4000).match(/<h1[^>]*>([\s\S]*?)<\/h1>/); if (m) h1 = stripTags(m[1]); }
    PAGES[name] = { path: '/' + name, title: (h1 || name) + ' \u2013 Pindro', desc: DESC[name] || homeDesc };
  }
}

function originOf(req) {
  const proto = String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim().toLowerCase() === 'https' ? 'https' : (req.socket.encrypted ? 'https' : 'http');
  let host = String(req.headers['x-forwarded-host'] || req.headers.host || '').split(',')[0].trim().toLowerCase();
  if (!/^[a-z0-9.-]+(:\d{1,5})?$/.test(host)) host = 'localhost';
  return proto + '://' + host;
}

function buildPage(name, origin) {
  const meta = PAGES[name] || PAGES.home;
  const url = origin + meta.path;
  const title = escAttr(meta.title), desc = escAttr(meta.desc);
  const sub = (re, val) => { html = html.replace(re, () => val); };
  let html = BASE_HTML;
  sub(/<title>[\s\S]*?<\/title>/, '<title>' + title.replace(/&quot;/g, '"') + '</title>');
  sub(/<meta name="description" content="[^"]*">/, '<meta name="description" content="' + desc + '">');
  sub(/<link rel="canonical" href="[^"]*">/, '<link rel="canonical" href="' + escAttr(url) + '">');
  sub(/<meta property="og:url" content="[^"]*">/, '<meta property="og:url" content="' + escAttr(url) + '">');
  sub(/<meta property="og:title" content="[^"]*">/, '<meta property="og:title" content="' + title + '">');
  sub(/<meta property="og:description" content="[^"]*">/, '<meta property="og:description" content="' + desc + '">');
  sub(/<meta name="twitter:title" content="[^"]*">/, '<meta name="twitter:title" content="' + title + '">');
  sub(/<meta name="twitter:description" content="[^"]*">/, '<meta name="twitter:description" content="' + desc + '">');
  sub(/<meta name="twitter:card" content="summary">/, '<meta name="twitter:card" content="summary_large_image">');
  const img = escAttr(origin + '/og-image.png');
  sub(/<\/head>/, '<meta property="og:image" content="' + img + '">\n<meta property="og:image:width" content="1200">\n<meta property="og:image:height" content="630">\n<meta property="og:image:alt" content="Pindro: Pinterest videos and images downloader">\n<meta name="twitter:image" content="' + img + '">\n</head>');
  return html;
}

function sendIndex(req, res, name) {
  const origin = originOf(req);
  const key = origin + '|' + name;
  let page = pageCache.get(key);
  if (!page) {
    const raw = Buffer.from(buildPage(name, origin), 'utf8');
    page = { raw, gz: zlib.gzipSync(raw, { level: 9 }) };
    pageCache.set(key, page);
    if (pageCache.size > 200) pageCache.delete(pageCache.keys().next().value);
  }
  const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  const body = gz ? page.gz : page.raw;
  const h = {
    'Content-Type': 'text/html; charset=utf-8',
    'Content-Length': body.length,
    'Cache-Control': 'no-cache',
    'Vary': 'Accept-Encoding',
    'X-Content-Type-Options': 'nosniff'
  };
  if (gz) h['Content-Encoding'] = 'gzip';
  res.writeHead(200, h);
  res.end(req.method === 'HEAD' ? undefined : body);
}

function sendText(req, res, type, body, cacheCtl) {
  const buf = Buffer.from(body, 'utf8');
  res.writeHead(200, { 'Content-Type': type, 'Content-Length': buf.length, 'Cache-Control': cacheCtl || 'public, max-age=3600', 'X-Content-Type-Options': 'nosniff' });
  res.end(req.method === 'HEAD' ? undefined : buf);
}

function sitemapXml(origin) {
  const urls = Object.keys(PAGES).map(name => '<url><loc>' + escAttr(origin + PAGES[name].path) + '</loc><lastmod>' + SITE_MODIFIED + '</lastmod></url>');
  return '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' + urls.join('\n') + '\n</urlset>\n';
}

function sendStatic(req, res, file, type, cacheCtl) {
  fs.readFile(path.join(ROOT, file), (err, buf) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': type, 'Content-Length': buf.length, 'Cache-Control': cacheCtl, 'X-Content-Type-Options': 'nosniff' });
    res.end(req.method === 'HEAD' ? undefined : buf);
  });
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://localhost');
    const p = url.pathname.replace(/\/+$/, '') || '/';

    if (req.method === 'POST' && p === '/api/download') return await handleDownload(req, res);
    if (req.method === 'GET' && p === '/api/file') return await handleFile(req, res, url);
    if (req.method === 'GET' && p === '/api/check' && process.env.PINDRO_DEBUG === '1') {
      if (checkLimited(clientIp(req))) return json(res, 429, { error: MSG.rate });
      const raw = String(url.searchParams.get('u') || '').slice(0, 2048).trim();
      let id = /^\d{5,}$/.test(raw) ? raw : null;
      if (!id) { const link = cleanLink(raw); if (link) { try { id = await resolvePinId(link); } catch (e) { id = null; } } }
      if (!id) return json(res, 400, { error: MSG.badLink });
      const body = JSON.stringify(await checkPin(id));
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex' });
      return res.end(body);
    }

    if (req.method === 'GET' || req.method === 'HEAD') {
      if (p === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
      if (p === '/') return sendIndex(req, res, 'home');
      if (VIEWS.has(p.slice(1))) return sendIndex(req, res, p.slice(1));
      if (p === '/favicon.png') return sendStatic(req, res, 'favicon.png', 'image/png', 'public, max-age=86400');
      if (p === '/robots.txt') return sendText(req, res, 'text/plain; charset=utf-8', 'User-agent: *\nAllow: /\nDisallow: /api/\n\nSitemap: ' + originOf(req) + '/sitemap.xml\n');
      if (p === '/sitemap.xml') return sendText(req, res, 'application/xml; charset=utf-8', sitemapXml(originOf(req)));
      if (p === '/ads.txt') {
        // After AdSense approval, put your own ads.txt file next to server.js. It is served here as it is.
        let body = '# ads.txt: add the Google AdSense line here after your account is approved.\n';
        try { body = fs.readFileSync(path.join(ROOT, 'ads.txt'), 'utf8'); } catch (e) { /* no file yet */ }
        return sendText(req, res, 'text/plain; charset=utf-8', body, 'public, max-age=600');
      }
      if (p === '/og-image.png') return sendStatic(req, res, 'og-image.png', 'image/png', 'public, max-age=86400');
    }
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Not found');
  } catch (e) {
    log('server error:', e && e.message);
    if (!res.headersSent) json(res, 500, { error: 'Something went wrong. Please try again.' });
    else res.destroy();
  }
});

server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;

process.on('unhandledRejection', e => log('unhandledRejection:', e && e.message));

module.exports = { server, loadIndex, extractFromNode, extractFromHtml, derivedFromHls, cleanLink, pinIdFrom, findPinNode, MSG };

if (require.main === module) {
  loadIndex();
  server.listen(PORT, '0.0.0.0', () => log('Pindro running on port ' + PORT));
}
