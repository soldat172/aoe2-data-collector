// scripts/_lib/r2.mjs
//
// Minimal Cloudflare R2 client for the Node scripts: signed GET / PUT /
// DELETE / LIST over R2's S3 API. Same hand-rolled SigV4 as
// netlify/functions/relic-history-update.mjs and build_search_index.mjs —
// this repo deliberately has no AWS SDK dependency.
//
// Credentials: R2_ENDPOINT, R2_BUCKET, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY
// from the environment (GitHub Actions), else from the repo's
// .r2-credentials file (local runs). R2's region is always "auto".
//
// Objects stored gzip-compressed carry `Content-Encoding: gzip`. Node's
// fetch decompresses those transparently on GET, so callers always get the
// plain body back, whichever way an object happens to be stored.

import { readFileSync, existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');

function loadCreds() {
  const env = { ...process.env };
  const file = path.join(REPO_ROOT, '.r2-credentials');
  if ((!env.R2_ENDPOINT || !env.R2_ACCESS_KEY_ID) && existsSync(file)) {
    for (const line of readFileSync(file, 'utf8').split(/\r?\n/)) {
      const m = line.match(/^\s*([A-Z0-9_]+)\s*=\s*(.*?)\s*$/);
      if (m && !env[m[1]]) env[m[1]] = m[2];
    }
  }
  if (!env.R2_ENDPOINT && env.R2_ACCOUNT_ID) env.R2_ENDPOINT = `https://${env.R2_ACCOUNT_ID}.r2.cloudflarestorage.com`;
  for (const k of ['R2_ENDPOINT', 'R2_BUCKET', 'R2_ACCESS_KEY_ID', 'R2_SECRET_ACCESS_KEY']) {
    if (!env[k]) throw new Error(`${k} is not set (environment or .r2-credentials)`);
  }
  return env;
}
const C = loadCreds();

const enc = new TextEncoder();
async function sha256Hex(data) {
  const d = await crypto.subtle.digest('SHA-256', typeof data === 'string' ? enc.encode(data) : data);
  return [...new Uint8Array(d)].map(b => b.toString(16).padStart(2, '0')).join('');
}
async function hmac(key, msg) {
  const k = await crypto.subtle.importKey('raw', key, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  return new Uint8Array(await crypto.subtle.sign('HMAC', k, typeof msg === 'string' ? enc.encode(msg) : msg));
}
const uriEnc = s => encodeURIComponent(s).replace(/[!'()*]/g, c => '%' + c.charCodeAt(0).toString(16).toUpperCase());

async function signed(method, key, { body = '', headers = {}, query = {} } = {}) {
  const host = new URL(C.R2_ENDPOINT).host;
  const amzDate = new Date().toISOString().replace(/[:-]|\.\d{3}/g, '');
  const dateStamp = amzDate.slice(0, 8);
  const canonicalUri = `/${C.R2_BUCKET}/${key.split('/').map(uriEnc).join('/')}`;
  const qs = Object.keys(query).sort().map(k => `${uriEnc(k)}=${uriEnc(String(query[k]))}`).join('&');
  const payloadHash = await sha256Hex(body);
  const hdrs = { ...Object.fromEntries(Object.entries(headers).map(([k, v]) => [k.toLowerCase(), String(v)])), host, 'x-amz-content-sha256': payloadHash, 'x-amz-date': amzDate };
  const names = Object.keys(hdrs).sort();
  const canonicalRequest = `${method}\n${canonicalUri}\n${qs}\n${names.map(n => `${n}:${hdrs[n]}\n`).join('')}\n${names.join(';')}\n${payloadHash}`;
  const scope = `${dateStamp}/auto/s3/aws4_request`;
  const toSign = `AWS4-HMAC-SHA256\n${amzDate}\n${scope}\n${await sha256Hex(canonicalRequest)}`;
  let k = await hmac(enc.encode('AWS4' + C.R2_SECRET_ACCESS_KEY), dateStamp);
  for (const p of ['auto', 's3', 'aws4_request']) k = await hmac(k, p);
  const sig = [...await hmac(k, toSign)].map(b => b.toString(16).padStart(2, '0')).join('');
  const { host: _h, ...send } = hdrs;
  send.authorization = `AWS4-HMAC-SHA256 Credential=${C.R2_ACCESS_KEY_ID}/${scope}, SignedHeaders=${names.join(';')}, Signature=${sig}`;
  return fetch(`${C.R2_ENDPOINT}${canonicalUri}${qs ? '?' + qs : ''}`, { method, headers: send, body: method === 'GET' || method === 'HEAD' ? undefined : body });
}

// R2 answers the odd request with HTTP 500 "InternalError … Please try
// again", sometimes for several seconds in a row: on 2026-12-10 two runs died
// on one after the old 4 tries (~7 s of waiting). 6 tries waits 1+2+4+8+16 =
// 31 s, which is cheap next to a run that has to start over.
const R2_TRIES = 6;
async function withRetry(fn, what) {
  for (let attempt = 1; ; attempt++) {
    let why;
    try {
      const r = await fn();
      if (r.ok || r.status === 404 || (r.status < 500 && r.status !== 429)) return r;
      if (attempt >= R2_TRIES) return r;
      why = `HTTP ${r.status}`;
    } catch (e) {
      if (attempt >= R2_TRIES) throw new Error(`${what}: ${e.message}`);
      why = e.message;
    }
    const wait = 500 * 2 ** attempt;
    console.error(`  ! R2 ${what}: ${why} — retry ${attempt}/${R2_TRIES - 1} in ${wait / 1000}s`);
    await new Promise(res => setTimeout(res, wait));
  }
}

/** GET → { status, body (Buffer, already decompressed), encoding } ; body null on 404. */
export async function r2Get(key) {
  const r = await withRetry(() => signed('GET', key), `GET ${key}`);
  if (r.status === 404) return { status: 404, body: null, encoding: null };
  if (!r.ok) throw new Error(`R2 GET ${key}: HTTP ${r.status}`);
  return { status: 200, body: Buffer.from(await r.arrayBuffer()), encoding: r.headers.get('content-encoding') };
}

/** PUT a body with the given headers (Content-Type, Content-Encoding, Cache-Control…). */
export async function r2Put(key, body, headers = {}) {
  const r = await withRetry(() => signed('PUT', key, { body, headers }), `PUT ${key}`);
  if (!r.ok) throw new Error(`R2 PUT ${key}: HTTP ${r.status} ${(await r.text()).slice(0, 200)}`);
}

export async function r2Delete(key) {
  const r = await withRetry(() => signed('DELETE', key), `DELETE ${key}`);
  if (!r.ok && r.status !== 404) throw new Error(`R2 DELETE ${key}: HTTP ${r.status}`);
}

/** Async iterator over {key, size} for every object under a prefix. */
export async function* r2List(prefix) {
  let token;
  do {
    const query = { 'list-type': '2', prefix, 'max-keys': '1000', ...(token ? { 'continuation-token': token } : {}) };
    const r = await withRetry(() => signed('GET', '', { query }), `LIST ${prefix}`);
    if (!r.ok) throw new Error(`R2 LIST ${prefix}: HTTP ${r.status}`);
    const xml = await r.text();
    for (const m of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
      yield { key: m[1].match(/<Key>([\s\S]*?)<\/Key>/)[1].replace(/&amp;/g, '&'), size: +m[1].match(/<Size>(\d+)<\/Size>/)[1] };
    }
    token = /<IsTruncated>true<\/IsTruncated>/.test(xml) ? xml.match(/<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/)[1] : null;
  } while (token);
}

/** Run `fn` over items with at most `n` in flight. */
export async function pool(items, n, fn) {
  let i = 0;
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => {
    while (i < items.length) { const idx = i++; await fn(items[idx], idx); }
  }));
}
