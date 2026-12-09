// scripts/family_watch.mjs
//
// Steam Family Sharing watch, run from GitHub Actions (free and unlimited in a
// public repo) instead of the Cloudflare Worker (50 requests per minute-run).
// Same logic: lib/family-core.mjs is the Worker's core.js. See that file for
// how a borrower is found: Steam's IsPlayingSharedGame names the lender only
// while the borrower is in AoE2, and answers even for private profiles, so we
// ask it about ranked players whose last Relic game ended within 90 minutes.
//
// One run steps through the whole ranked roster (roster.bin, ~84K accounts,
// written by the site's daily crawl) in windows of 1,200, probing each
// window's recently active players, then saves state. R2 writes per run: 1
// (state.json) plus family/links.json when a new pair appears.
//
// Steam allows 100,000 calls/day per key and throttles bursts (HTTP 420), so
// probes are paced to ~4/s and capped per run and per UTC day.
//
// Needs STEAM_API_KEY and the R2_* variables. Never prints the key.
//   node scripts/family_watch.mjs [--dry-run] [--minutes N]

import { createHash } from 'node:crypto';
import { r2Get, r2Put } from './_lib/r2.mjs';
import { runOnce, parseRoster, REC } from '../lib/family-core.mjs';

const RELIC = 'https://aoe-api.worldsedgelink.com';
const args = process.argv.slice(2);
const DRY = args.includes('--dry-run');
const mi = args.indexOf('--minutes');
const MINUTES = mi >= 0 ? parseFloat(args[mi + 1]) : (parseFloat(process.env.FAMILY_MINUTES) || 20);
// The live-games Worker starts this every 30 min (GitHub's own cron ran it
// about twice a day), so 48 runs share the daily cap: 48 x 1,700 = 81,600.
const RUN_PROBES = parseInt(process.env.FAMILY_RUN_PROBES, 10) || 1700;
const DAY_CALLS = parseInt(process.env.FAMILY_DAY_CALLS, 10) || 85000; // under Steam's 100K, leaving room for the Worker/other tools
const PER_SEC = 4;
const ITER_BUDGET = 160;
const WINDOW = 1200;

const key = (process.env.STEAM_API_KEY || '').trim();
if (!/^[A-Fa-f0-9]{32}$/.test(key)) { console.error('STEAM_API_KEY is not set (or not a 32-character key).'); process.exit(1); }
const prefix = 'family-' + createHash('sha256').update('family:' + key).digest('hex').slice(0, 32); // same formula as the Worker
const sleep = ms => new Promise(r => setTimeout(r, ms));
const t0 = Date.now();
const today = new Date().toISOString().slice(0, 10);

const rosterRes = await r2Get(`${prefix}/roster.bin`);
if (!rosterRes.body) { console.log('No roster.bin yet (the daily crawl writes it). Nothing to do.'); process.exit(0); }
const rosterText = rosterRes.body.toString('latin1');
const rosterCount = Math.floor(rosterText.length / REC);
// Who is in a game right now, from the live-games Worker's index (2026-12-09):
// Steam names a borrower's lender only while AoE2 is running, and these
// accounts certainly have it open — the best possible probes, and they
// include brand-new accounts that aren't in roster.bin yet. Probed before the
// roster windows. A game that started <= SURE_S ago means AoE2 is surely
// running, so "no lender" then means the account owns the game (kept a week).
const LIVE = process.env.LIVE_WORKER_URL || 'https://live-games.aoe2-rater.workers.dev';
const SURE_S = 15 * 60;
const RESOLVE_CALLS = 30;                  // Relic look-ups (100 each) for in-game accounts not in roster.bin
const stateRes = await r2Get(`${prefix}/state.json`);
const state = stateRes.body ? JSON.parse(stateRes.body) : { seen: {}, pairs: {}, links: null };
state.seen ||= {}; state.pairs ||= {};
if (state.steamDay?.d !== today) state.steamDay = { d: today, n: 0 };
console.log(`Roster ${rosterCount}, ${Object.keys(state.pairs).length} pairs known, ${state.steamDay.n} Steam calls so far today${DRY ? ' (dry run)' : ''}`);

async function getJson(url) {
  for (let a = 0; a < 3; a++) {
    try {
      const r = await fetch(url, { signal: AbortSignal.timeout(20000) });
      if (r.ok) return await r.json();
      if (r.status === 429 || r.status === 420) { await sleep(5000 * (a + 1)); continue; }
      return null;
    } catch { await sleep(500 * 2 ** a); }
  }
  return null;
}
let steamCalls = 0;
const d = {
  steam: async (path, params) => {
    steamCalls++; state.steamDay.n++;
    return getJson(`https://api.steampowered.com/${path}?` + new URLSearchParams({ key, ...params }));
  },
  lobbyPlayers: async () => {
    const j = await getJson(`${RELIC}/community/advertisement/findAdvertisements?title=age2`);
    return (j?.avatars || []).map(a => [a.profile_id, /^\/steam\/(\d+)$/.exec(a.name || '')?.[1]]).filter(x => x[1]);
  },
  rosterCount,
  loadWindow: async (start, count) => {
    const rows = [];
    for (const [off, n] of start + count <= rosterCount ? [[start, count]] : [[start, rosterCount - start], [0, start + count - rosterCount]]) {
      if (n > 0) rows.push(...parseRoster(rosterText.slice(off * REC, (off + n) * REC)));
    }
    return rows;
  },
  relicRecent: async pids => {
    const j = await getJson(`${RELIC}/community/leaderboard/GetPersonalStat?title=age2&profile_ids=${encodeURIComponent(JSON.stringify(pids))}`);
    const who = {}, lm = {};
    for (const g of j?.statGroups || []) for (const x of g.members || []) who[g.id] = x.profile_id;
    for (const s of j?.leaderboardStats || []) {
      if (s.leaderboard_id !== 3 && s.leaderboard_id !== 4) continue;
      const p = who[s.statgroup_id]; if (p) lm[p] = Math.max(lm[p] || 0, s.lastmatchdate || 0);
    }
    return lm;
  },
  relicByNames: async sids => {
    const j = await getJson(`${RELIC}/community/leaderboard/GetPersonalStat?title=age2&profile_names=${encodeURIComponent(JSON.stringify(sids.map(s => '/steam/' + s)))}`);
    const m = {};
    for (const g of j?.statGroups || []) for (const x of g.members || []) {
      const sid = /^\/steam\/(\d+)$/.exec(x.name || '')?.[1];
      if (sid) m[sid] = { pid: x.profile_id, alias: x.alias };
    }
    return m;
  },
  relicStats: async pids => {
    const j = await getJson(`${RELIC}/community/leaderboard/GetPersonalStat?title=age2&profile_ids=${encodeURIComponent(JSON.stringify(pids))}`);
    const alias = {};
    for (const g of j?.statGroups || []) for (const x of g.members || []) alias[g.id] = { pid: x.profile_id, a: x.alias };
    const m = {};
    for (const s of j?.leaderboardStats || []) {
      const who = alias[s.statgroup_id]; if (!who) continue;
      const a = m[who.pid] ||= { a: who.a };
      if (s.leaderboard_id !== 3 && s.leaderboard_id !== 4) continue;
      const n = s.leaderboard_id - 2;
      if (s.rating > 0) { a['r' + n] = s.rating; a['p' + n] = s.highestrating; a['n' + n] = s.wins + s.losses; }
      a.t = Math.max(a.t || 0, s.lastmatchdate || 0);
    }
    return m;
  },
};

async function loadInGame() {
  const j = await getJson(`${LIVE}/ingame`);
  if (!Array.isArray(j?.players)) { console.log('Live in-game list unavailable; roster only.'); return []; }
  const sidOf = new Map(parseRoster(rosterText));
  const nowS = Date.now() / 1000;
  const rows = [], missing = [];
  for (const [pid, start] of j.players) {
    const e = state.seen[pid];
    if (e && e[1] !== 0) continue;                     // known borrower or known owner: nothing to ask
    const sid = sidOf.get(pid);
    if (sid) rows.push([pid, sid, start]); else missing.push([pid, start]);
  }
  // Accounts not in roster.bin (new to ranked, or not ranked at all): their Steam id via Relic.
  const startOf = new Map(missing);
  for (let i = 0, n = 0; i < missing.length && n < RESOLVE_CALLS; i += 100, n++) {
    const ids = missing.slice(i, i + 100).map(x => x[0]);
    const r = await getJson(`${RELIC}/community/leaderboard/GetPersonalStat?title=age2&profile_ids=${encodeURIComponent(JSON.stringify(ids))}`);
    for (const g of r?.statGroups || []) for (const x of g.members || []) {
      const sid = /^\/steam\/(\d+)$/.exec(x.name || '')?.[1];
      if (sid && startOf.has(x.profile_id)) rows.push([x.profile_id, sid, startOf.get(x.profile_id)]);
    }
  }
  rows.sort((a, b) => b[2] - a[2]);                    // newest game first: most likely still playing
  const out = rows.map(([pid, sid, start]) => {
    const age = Math.max(0, nowS - start), sure = age <= SURE_S;
    return [pid, sid, sure ? 0.1 + age / SURE_S / 10 : 0.5 + age / 36000, sure];
  });
  console.log(`In a game now: ${j.players.length} players, ${out.length} to ask (${out.filter(x => x[3]).length} in a game under ${SURE_S / 60} min old, ${missing.length} needed a Steam-id look-up)`);
  return out;
}
const inGame = await loadInGame();
const relicLobby = d.lobbyPlayers;
d.lobbyPlayers = async () => [...(await relicLobby()).map(([pid, sid]) => [pid, sid, 0, true]), ...inGame];

const passIters = Math.ceil(rosterCount / WINDOW);
let idx = Number.isInteger(state.cursor) ? state.cursor : Math.floor(Math.random() * passIters);
let iters = 0, probed = 0, found = 0, latestLinks = null, pairsChanged = false;
while (iters < passIters && Date.now() - t0 < MINUTES * 60000 && probed < RUN_PROBES && state.steamDay.n < DAY_CALLS) {
  const it0 = Date.now();
  const out = await runOnce({ ...d, now: Date.now(), windowIndex: idx, budget: ITER_BUDGET, state });
  idx = (idx + 1) % passIters; iters++;
  probed += out.probed; found += out.found;
  if (out.pairsChanged) pairsChanged = true;
  if (out.links) latestLinks = out.links;
  const wait = out.probed / PER_SEC * 1000 - (Date.now() - it0); // stay at ~4 Steam calls/s
  if (wait > 0) await sleep(wait);
  if (iters % 10 === 0) console.log(`  ${iters}/${passIters} windows, ${probed} probes, ${found} lenders found (${((Date.now() - t0) / 1000).toFixed(0)}s)`);
}
state.cursor = idx;
console.log(`Done: ${iters}/${passIters} windows, ${probed} probes, ${found} lender sightings, ${Object.keys(state.pairs).length} pairs, ${state.steamDay.n} Steam calls today, ${((Date.now() - t0) / 1000).toFixed(0)}s${pairsChanged ? ' (pairs changed)' : ''}`);
if (!DRY) {
  await r2Put(`${prefix}/state.json`, JSON.stringify(state), { 'Content-Type': 'application/json' });
  if (latestLinks) { await r2Put('family/links.json', JSON.stringify(latestLinks), { 'Content-Type': 'application/json', 'Cache-Control': 'public, max-age=300' }); console.log('Published family/links.json'); }
}
