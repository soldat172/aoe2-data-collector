// Keeps the live-games Cloudflare Worker supplied with a Relic Game API session.
//
// Most runs do NOTHING but one GET to the Worker: a Steam login only happens when
// the Worker's data has gone stale (its session expired), and never more often
// than MIN_LOGIN_GAP_MIN, and never within LOGIN_FAIL_BACKOFF_H of a failed
// login — to keep the (secondary) Steam account well clear of anything that
// looks like abuse. Nothing secret is ever printed.
//
// Env: STEAM_REFRESH_TOKEN, LIVE_WORKER_URL, LIVE_PUSH_SECRET
import SteamUser from 'steam-user';

const APP_ID = 813780; // AoE2:DE
const BASE = 'https://aoe-api.worldsedgelink.com';
const UA = 'aoe2-rater-live/1.0';
const STALE_MIN = 7;            // Worker polls every 2 min; 7 = several missed polls
const MIN_LOGIN_GAP_MIN = 30;   // never log in more often than this
const LOGIN_FAIL_BACKOFF_H = 6; // after a failed Steam login, wait this long

const { STEAM_REFRESH_TOKEN: token, LIVE_WORKER_URL: worker, LIVE_PUSH_SECRET: secret } = process.env;
if (!token || !worker || !secret) { console.log('Missing secrets; nothing to do.'); process.exit(0); }
const W = worker.replace(/\/+$/, '');
const now = Date.now();
const min = (ms) => ((now - ms) / 60000).toFixed(1);

const status = await (await fetch(`${W}/status`, { signal: AbortSignal.timeout(20000) })).json();
console.log(`live data age ${status.updatedAt ? min(status.updatedAt) + ' min' : 'none'}, session age ${status.sessionAt ? min(status.sessionAt) + ' min' : 'none'}`);
if (status.loginFailAt && now - status.loginFailAt < LOGIN_FAIL_BACKOFF_H * 3600e3) { console.log('Backing off after a failed login.'); process.exit(0); }
if (status.updatedAt && now - status.updatedAt < STALE_MIN * 60e3) { console.log('Healthy; no login needed.'); process.exit(0); }
if (status.sessionAt && now - status.sessionAt < MIN_LOGIN_GAP_MIN * 60e3) { console.log('Logged in recently; waiting.'); process.exit(0); }

async function post(path, body) {
  const r = await fetch(`${W}${path}`, {
    method: 'POST', signal: AbortSignal.timeout(20000),
    headers: { Authorization: `Bearer ${secret}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(body || {}),
  });
  if (!r.ok) throw new Error(`worker ${path} HTTP ${r.status}`);
}

async function buildVersion() {
  try {
    const xml = await (await fetch(`https://store.steampowered.com/feeds/news/app/${APP_ID}/`, { signal: AbortSignal.timeout(20000) })).text();
    const m = xml.match(/update[^0-9<]{0,3}([0-9]{4,6})/i);
    return m ? +m[1] : 0;
  } catch { return 0; }
}

async function steamTicket() {
  const client = new SteamUser({ dataDirectory: null, autoRelogin: false });
  try {
    await new Promise((res, rej) => {
      const t = setTimeout(() => rej(new Error('Steam login timed out')), 60000);
      client.once('loggedOn', () => { clearTimeout(t); res(); });
      client.once('error', (e) => { clearTimeout(t); rej(new Error(`Steam: ${e.eresult ?? ''} ${e.message}`)); });
      client.logOn({ refreshToken: token });
    });
    const steamId = client.steamID.getSteamID64();
    const t = await client.createEncryptedAppTicket(APP_ID, Buffer.from('RLINK'));
    return { steamId, auth: encodeURIComponent(t.encryptedAppTicket.toString('base64')) };
  } finally {
    client.logOff();
  }
}

try {
  console.log('Session stale; logging in once.');
  const { steamId, auth } = await steamTicket();
  const r = await fetch(`${BASE}/game/login/platformlogin?accountType=STEAM&activeMatchId=-1&alias=viewer&appID=${APP_ID}&auth=${auth}&callNum=0&clientLibVersion=190&country=US&installationType=windows&language=en&macAddress=DE-AD-D0-0D-00-00&majorVersion=4.0.0&minorVersion=0&platformUserID=${steamId}&timeoutOverride=0&title=age2`, { method: 'POST', headers: { 'User-Agent': UA }, signal: AbortSignal.timeout(30000) });
  const login = await r.json();
  if (r.status !== 200 || login[0] !== 0 || !login[1]) throw new Error(`platformlogin HTTP ${r.status} result ${login?.[0]}`);
  await post('/session', { sessionID: login[1], build: await buildVersion() });
  console.log('New session pushed to the Worker.');
} catch (e) {
  console.log('Login failed:', e.message);
  try { await post('/login-failed'); } catch {}
  process.exit(1);
}
process.exit(0);
