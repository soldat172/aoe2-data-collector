// scripts/collect_matches.mjs
//
// Daily match collection (added 2026-11-12, replacing aoestats.io, which
// went dark in Feb 2026). Runs in leaderboard_crawl.yml right after the two
// ladder crawls, and reads their crawl-out/leaderboard-{3,4}.json files.
//
// Goal: every ranked game played since the last run, for EVERY player.
//
// 1. Who played, and how much: the crawl gives each player's wins + losses
//    on ladder 3 (1v1) and 4 (team). civstats/state/totals.json keeps the
//    totals from the last time each player's games were safely collected,
//    so today minus that is exactly how many ranked RM games are owed
//    (`need`). A player with no saved total (first run, new to the ladder,
//    a ladder reset) is "unknown" and is pulled if their last game (`lm`)
//    was in the last ACTIVE_WINDOW_H hours.
// 2. Pulls recent matches from Relic, BATCH players per request. Relic
//    returns the last 10 matches per matchtype PER PLAYER (verified
//    2026-11-12: 40 players -> exactly 400 RM 1v1 matches), so batching
//    loses nothing. Every match lists all its players, so a player whose
//    owed games have all arrived through opponents/teammates is COVERED and
//    never requested — a 4v4 seen once covers eight people. Players go
//    most-games-owed first, so if the safety-net time budget is ever hit,
//    those left are the least likely to overflow Relic's window by tomorrow.
// 3. Civ stats: every ranked RM 1v1 / team match is stored once (deduped by
//    match id, with its map as `mp` since 2026-12-08 — per-map stats go in the
//    summary's `maps`) in civstats/days/{YYYY-MM-DD}.json by its UTC start day, then
//    civstats/summary.json is rebuilt from the last 30 days. The page's Civ
//    Stats tab reads only summary.json.
// 4. History top-up: merges each player's new ranked games — from every match
//    they appear in, not only their own pull — into profiles/{pid}.json (same
//    rows as relic-history-update.mjs, via _lib/history-rows.mjs). To stay
//    inside R2's 1M free writes/month it only writes when it has to: a player
//    with WRITE_MIN_NEW+ unsaved games, unsaved games older than
//    WRITE_MAX_AGE_H, or no archive yet; at most MAX_HISTORY_WRITES per run.
//    Read-merge-write, never shrinks (CLAUDE.md rule 7).
// 5. Saves the totals for next time. A player whose games weren't all
//    collected AND saved (not reached, write deferred or over the cap, a
//    failure) keeps their old entry, so the next run still owes them those
//    games and pulls them again.
//
// Usage:
//   node scripts/collect_matches.mjs                 full run (R2 writes)
//   node scripts/collect_matches.mjs --dry-run       no writes; prints counts
//   node scripts/collect_matches.mjs --limit 200     at most 200 players requested
//   node scripts/collect_matches.mjs --no-history    civ stats only (totals not saved)

import { readFileSync, writeFileSync, existsSync, statSync } from 'node:fs';
import { gzipSync } from 'node:zlib';
import path from 'node:path';
import { r2Get, r2Put, r2Delete, r2List, pool } from './_lib/r2.mjs';
import { rowFor, matchDetail, namesFrom, mergeRows, encodeArchive, ARCHIVE_HEADERS, MATCHTYPE_TO_LB, compactMatch, rowFromCompact } from '../lib/history-rows.mjs';
import { mapFromOptions, mapIdFromOptions } from '../lib/match-map.mjs';

const RELIC_BASE = 'https://aoe-api.worldsedgelink.com';
const ACTIVE_WINDOW_H = 26;      // for players with no saved total
const BATCH = 40;                // players per getRecentMatchHistory call
// Relic is slow (~10 MB, ~16 s per 40-player call: every matchtype comes
// back, no server-side filter) but serves parallel requests: measured
// 2026-11-13 at 20 players/request, 6 at once = 7.5 players/s, 12 = 17/s
// with no errors, 20 = 25/s with 8 of 20 refused. 10 stays below where it
// started refusing; refusals back off (relicBatch).
const RELIC_CONCURRENCY = parseInt(process.env.COLLECT_CONCURRENCY, 10) || 10;
// A safety net, not the plan — covering everyone should finish well inside
// it. Sized with the crawl (~8 min) under the job's 75-min timeout. Override
// with COLLECT_BUDGET_MIN.
const TIME_BUDGET_MS = (parseFloat(process.env.COLLECT_BUDGET_MIN) || 40) * 60000;
const ARCHIVE_CONCURRENCY = 32;
const KEEP_DAYS = 35;            // day files older than this are deleted
const SUMMARY_DAYS = [7, 30];
const MAX_MATCH_AGE_DAYS = 7;    // a straggler older than this isn't filed into a day file
// Write budget (R2 free tier: 1M Class A writes/month; the rest of the site
// uses ~10–15K/day, the search index ~9.2K of it). The limit is MONTHLY, so
// history writes are budgeted by the month (2026-12-09, user's call): each run
// writes everything due, as long as this month's history writes stay under
// HISTORY_WRITES_PER_MONTH minus RESERVE_PER_DAY for every day still to come
// (so a backlog clears at once, but the month's last days are never starved).
//
// Pending store (2026-12-09): every ranked game seen but not yet in the
// player's archive is kept in PENDING_KEY (compact matches + per-player match
// ids) until it is written, so the write rule no longer has to beat Relic's
// 10-per-type window: a player is saved once WRITE_MIN_NEW games are waiting,
// the oldest has waited WRITE_MAX_AGE_H, or they have no archive yet — and
// someone over the daily cap just waits, losing nothing. The same file keeps
// each player's newest saved start time (`s`), so a run only reads the
// archives it writes (plus each player's first time), not ~90K a run.
const WRITE_MIN_NEW = 10;
const WRITE_MAX_AGE_H = 120;
const HISTORY_WRITES_PER_MONTH = parseInt(process.env.COLLECT_WRITES_PER_MONTH, 10) || 550000;
const RESERVE_PER_DAY = parseInt(process.env.COLLECT_RESERVE_PER_DAY, 10) || 10000;
const FIRST_READS_PER_RUN = parseInt(process.env.COLLECT_FIRST_READS, 10) || 40000; // players never read before (one-time per player)
const PENDING_KEY = 'civstats/state/pending.json';
const RM_TYPES = { 6: '1v1', 7: 'team', 8: 'team', 9: 'team' };
const TYPE_LADDER = { 6: 3, 7: 4, 8: 4, 9: 4 }; // which crawl total a ranked RM match counts toward
const STATE_KEY = 'civstats/state/totals.json';
// ELO bands by the match's average pre-game rating. Coarse on purpose: the
// 30-day sample per civ per band has to stay meaningful. Product choice
// 2026-11-17 (was 800/1400/1800/2100). Day files keep every player's pre-game rating, so a change
// here re-cuts the whole window on the next run — nothing is lost.
const BANDS = [['lt800', 0, 800], ['800', 800, 1200], ['1200', 1200, 1600], ['1600', 1600, 2000], ['2000', 2000, 1e9]];

const args = process.argv.slice(2);
const DRY = args.includes('--dry-run');
const NO_HISTORY = args.includes('--no-history');
const limIdx = args.indexOf('--limit');
const LIMIT = limIdx >= 0 ? parseInt(args[limIdx + 1], 10) : Infinity;

const sleep = ms => new Promise(r => setTimeout(r, ms));
const nowS = Math.floor(Date.now() / 1000);
const dayOf = t => new Date(t * 1000).toISOString().slice(0, 10);
const gz = obj => gzipSync(JSON.stringify(obj), { level: 9 });
const JSON_GZ = (maxAge) => ({ 'Content-Type': 'application/json', 'Content-Encoding': 'gzip', 'Cache-Control': `public, max-age=${maxAge}` });
const t0 = Date.now();

// ── 1. Who owes games ────────────────────────────────────────────────────
// crawl: pid -> { t: {3: wins+losses, 4: …}, lm }
const crawl = new Map();
let crawlAt = Infinity; // when the totals were read (unix s): games finished after this count tomorrow
for (const id of [3, 4]) {
  const f = path.join('crawl-out', `leaderboard-${id}.json`);
  if (!existsSync(f)) { console.error(`${f} missing — skipping that ladder`); continue; }
  const rows = JSON.parse(readFileSync(f, 'utf8'));
  crawlAt = Math.min(crawlAt, Math.floor(statSync(f).mtimeMs / 1000)); // fallback when rows carry no fetchedAt
  let withW = 0;
  for (const r of rows) {
    if (typeof r.w !== 'number' || typeof r.l !== 'number') continue;
    withW++;
    const e = crawl.get(r.profile_id) || { t: { 3: null, 4: null }, lm: 0 };
    e.t[id] = r.w + r.l;
    e.lm = Math.max(e.lm, r.lm || 0);
    crawl.set(r.profile_id, e);
    if (r.fetchedAt) crawlAt = Math.min(crawlAt, Math.floor(r.fetchedAt / 1000));
  }
  if (!withW) console.error(`${f} has no wins/losses (w/l) — was it written by an older crawl_leaderboard.mjs?`);
}
if (!crawl.size) { console.error('No crawl data — nothing to collect.'); process.exit(1); }
if (!Number.isFinite(crawlAt)) crawlAt = nowS;

// COLLECT_STATE_FILE (testing): read/write the totals from a local file
// instead of R2 — written even on --dry-run, so runs can be chained.
const STATE_FILE = process.env.COLLECT_STATE_FILE;
// COLLECT_STEPS_FILE (testing): also write civstats/steps.json to this local path.
const STEPS_FILE = process.env.COLLECT_STEPS_FILE;
const stateRaw = STATE_FILE ? { body: existsSync(STATE_FILE) ? readFileSync(STATE_FILE) : null } : await r2Get(STATE_KEY);
const prev = stateRaw.body ? (JSON.parse(stateRaw.body).p || {}) : {}; // pid -> [total3|null, total4|null, since]
const unknownSince = nowS - ACTIVE_WINDOW_H * 3600;
// targets: pid -> { need: {3,4} | null (unknown), since (unix s) }
const targets = new Map();
let unknownN = 0, quietN = 0;
for (const [pid, e] of crawl) {
  const p = prev[pid];
  const owed = lad => (e.t[lad] == null || p[lad === 3 ? 0 : 1] == null) ? 0 : e.t[lad] - p[lad === 3 ? 0 : 1];
  // A ladder with no saved total but one now (first games there) can't be diffed: unknown.
  const newLadder = p && [3, 4].some(lad => e.t[lad] != null && p[lad === 3 ? 0 : 1] == null);
  if (p && !newLadder && owed(3) >= 0 && owed(4) >= 0) {
    if (owed(3) + owed(4) === 0) { quietN++; continue; }
    targets.set(pid, { need: { 3: owed(3), 4: owed(4) }, since: p[2] });
  } else if ((p && !newLadder) || crawlAt - e.lm <= ACTIVE_WINDOW_H * 3600) { // negative = ladder reset: treat as unknown
    targets.set(pid, { need: null, since: unknownSince });
    unknownN++;
  }
}
const risk = t => t.need ? Math.max(t.need[3], t.need[4]) : 10; // unknown: pull early
const order = [...targets.keys()].sort((a, b) => risk(targets.get(b)) - risk(targets.get(a)));
const owedGames = [...targets.values()].reduce((s, t) => s + (t.need ? t.need[3] + t.need[4] : 0), 0);
console.log(`${crawl.size} ranked players in the crawl; ${targets.size} owe games (${unknownN} with no saved total), ${quietN} didn't play${DRY ? ' (dry run)' : ''}`);
if (owedGames) console.log(`  ${owedGames} player-games owed by players with a saved total`);

// ── 2. Pull matches, skipping players already covered ────────────────────
async function relicBatch(ids) {
  const url = `${RELIC_BASE}/community/leaderboard/getRecentMatchHistory?title=age2&profile_ids=${encodeURIComponent(JSON.stringify(ids))}`;
  for (let attempt = 1; ; attempt++) {
    try {
      const r = await fetch(url, { headers: { Accept: 'application/json' } });
      if (r.ok) return await r.json();
      if (attempt >= 5 || (r.status < 500 && r.status !== 429)) throw new Error(`HTTP ${r.status}`);
    } catch (e) {
      if (attempt >= 5) throw e;
    }
    await sleep(2000 * 2 ** attempt); // a refusal means Relic is busy: back off hard
  }
}

const matchesById = new Map();   // civ stats, deduped
const rowsByPid = new Map();     // pid -> Map(match id -> start t), every ranked match the player appears in
const compactById = new Map();   // match id -> compactMatch (history rows are rebuilt from these)
const seen = new Map();          // target pid -> {3: Set, 4: Set} of ranked RM match ids finished after `since`
const pulled = new Set();
const seenIds = new Set();
function absorb(m, names) {
  if (seenIds.has(m.id)) return;
  seenIds.add(m.id);
  const mem = m.matchhistorymember || [];
  if (MATCHTYPE_TO_LB[m.matchtype_id] != null) {
    let detail = null; // the match's card details, built once and shared by every member's row
    for (const x of mem) {
      const pid = x.profile_id;
      if (!NO_HISTORY && crawl.has(pid) && x.newrating != null) {
        detail ||= matchDetail(m, names);
        if (!compactById.has(m.id)) compactById.set(m.id, compactMatch(m, names, detail));
        const rows = rowsByPid.get(pid) || new Map();
        rows.set(String(m.id), m.startgametime);
        rowsByPid.set(pid, rows);
      }
      const tgt = targets.get(pid), lad = TYPE_LADDER[m.matchtype_id];
      if (tgt && lad && (m.completiontime || 0) > tgt.since) {
        const s = seen.get(pid) || { 3: new Set(), 4: new Set() };
        s[lad].add(m.id);
        seen.set(pid, s);
      }
    }
  }
  // Civ stats: ranked RM with a winner, started in the last week.
  const mode = RM_TYPES[m.matchtype_id];
  if (!mode || !m.startgametime || nowS - m.startgametime > MAX_MATCH_AGE_DAYS * 86400) return;
  if (!mem.some(x => x.outcome === 1)) return; // unscored/abandoned
  // Map (since 2026-12-08): `mp` is the name decoded from the match's own
  // options blob — the only source map stats count. Relic's `mapname` is
  // wrong for over half of matches, so it is never used as the map. Until
  // 2026-12-09 ~10% didn't decode: id 11026 is Arabian Desert (a newer map,
  // now in MAP_STRINGS; its games' Relic mapname said Arabia, Cliffbound…).
  // Id 0 is only seen on 2020-2023 games. What still doesn't decode keeps the
  // raw `mapname` as `mn` and stays out of map stats.
  // (2026-12-09) The ranked pool rotates weekly, so a patch can bring a map
  // whose id isn't in MAP_STRINGS yet: such games also keep the raw id as
  // `mi`, and the summary counts them per id (`unknownMaps`) so the gap shows.
  const mp = mapFromOptions(m.options);
  const mi = mp ? null : mapIdFromOptions(m.options);
  const mn = !mp && typeof m.mapname === 'string' ? m.mapname.slice(0, 40) : null;
  matchesById.set(m.id, {
    t: m.startgametime, mt: m.matchtype_id,
    p: mem.map(x => [x.civilization_id, x.teamid, x.outcome === 1 ? 1 : 0, x.oldrating ?? null]),
    ...(mp ? { mp } : mn ? { mn } : {}),
    ...(mi ? { mi } : {}),
  });
}
// Covered = every owed game already seen. Unknown players can't be: only
// their own pull says how many games they played.
function covered(pid) {
  const t = targets.get(pid), s = seen.get(pid);
  return !!(t.need && s && s[3].size >= t.need[3] && s[4].size >= t.need[4]);
}

let cursor = 0, calls = 0, relicFailed = 0, requested = 0, outOfTime = false;
function nextBatch() {
  const ids = [];
  while (cursor < order.length && ids.length < BATCH && requested < LIMIT) {
    const pid = order[cursor++];
    if (covered(pid)) continue; // decided at dispatch time, so earlier batches' matches count
    ids.push(pid);
    requested++;
  }
  return ids;
}
await Promise.all(Array.from({ length: RELIC_CONCURRENCY }, async () => {
  for (;;) {
    if (Date.now() - t0 > TIME_BUDGET_MS) { outOfTime = true; return; }
    const ids = nextBatch();
    if (!ids.length) return;
    calls++;
    let data;
    try { data = await relicBatch(ids); }
    catch (e) { relicFailed++; console.error(`  batch failed: ${e.message}`); continue; }
    for (const pid of ids) pulled.add(pid);
    const names = namesFrom(data);
    for (const m of data?.matchHistoryStats || []) absorb(m, names);
    if (calls % 50 === 0) console.log(`  relic ${calls} calls, ${cursor}/${order.length} players handled (${((Date.now() - t0) / 1000).toFixed(0)}s)`);
  }
}));
// A player counts as collected if their own history was pulled, or every
// owed game arrived through someone else's.
const collected = new Set(order.filter(pid => pulled.has(pid) || covered(pid)));
const coveredN = collected.size - pulled.size;
console.log(`Relic: ${calls - relicFailed}/${calls} calls ok in ${((Date.now() - t0) / 60000).toFixed(1)} min; ${pulled.size} players pulled, ${coveredN} covered by others' games, ${order.length - collected.size} not collected${outOfTime ? ` (${TIME_BUDGET_MS / 60000}-min safety budget hit)` : ''}; ${matchesById.size} ranked RM matches in the last ${MAX_MATCH_AGE_DAYS} days`);
if (order.length && (!calls || relicFailed > calls * 0.2)) { console.error('Over 20% of Relic calls failed — not writing anything.'); process.exit(1); }

// ── 3a. Day files ─────────────────────────────────────────────────────────
const byDay = new Map();
for (const [id, m] of matchesById) {
  const d = dayOf(m.t);
  if (!byDay.has(d)) byDay.set(d, {});
  byDay.get(d)[id] = m;
}
const dayKey = d => `civstats/days/${d}.json`;
const dayFiles = new Map(); // day -> merged matches (for the summary)
for (const [d, fresh] of [...byDay].sort()) {
  const prev = await r2Get(dayKey(d));
  const merged = { ...(prev.body ? JSON.parse(prev.body).matches : {}), ...fresh };
  dayFiles.set(d, merged);
  const added = Object.keys(merged).length - (prev.body ? Object.keys(JSON.parse(prev.body).matches).length : 0);
  console.log(`  ${d}: ${Object.keys(merged).length} matches (+${added})`);
  if (!DRY) await r2Put(dayKey(d), gz({ v: 1, day: d, matches: merged }), JSON_GZ(3600));
}

// ── 3b. Summary over the last 30 days ────────────────────────────────────
const existingDays = [];
for await (const o of r2List('civstats/days/')) {
  const d = o.key.match(/(\d{4}-\d{2}-\d{2})\.json$/)?.[1];
  if (d) existingDays.push(d);
}
const allDays = [...new Set([...existingDays, ...dayFiles.keys()])].sort();
const today = dayOf(nowS);
const ageDays = d => Math.round((Date.parse(today) - Date.parse(d)) / 86400000);
for (const d of allDays) {
  if (ageDays(d) <= Math.max(...SUMMARY_DAYS) && !dayFiles.has(d)) {
    const r = await r2Get(dayKey(d));
    if (r.body) dayFiles.set(d, JSON.parse(r.body).matches);
  }
}

function emptyWindow() {
  const civs = () => ({}); // civ id -> [picks, wins, nonMirrorGames, nonMirrorWins]
  const w = { matches: { '1v1': 0, team: 0 }, picks: { '1v1': 0, team: 0 } };
  for (const mode of ['1v1', 'team']) { w[mode] = { all: civs() }; for (const [b] of BANDS) w[mode][b] = civs(); }
  w.vs = {}; // 1v1 matchups, all bands: "civ:opp" -> [games, wins]
  w.bandMatches = { '1v1': {}, team: {} };
  // Map stats (since 2026-12-08), all bands: per mode, map name ->
  // { g: games, c: { civ: [picks, wins, nonMirrorGames, nonMirrorWins] } }.
  // mapMatches counts the games with a known map, so a window that started
  // before maps were stored can say how much of it they cover.
  w.maps = { '1v1': {}, team: {} };
  w.mapMatches = { '1v1': 0, team: 0 };
  // Games whose map id decoded but isn't in MAP_STRINGS: id -> games, plus
  // Relic's (unreliable) mapname seen most for it, as a hint for the table.
  w.unknownMaps = { '1v1': {}, team: {} };
  return w;
}
function addPick(tbl, civ, win, mirror) {
  const e = tbl[civ] || (tbl[civ] = [0, 0, 0, 0]);
  e[0]++; e[1] += win;
  if (!mirror) { e[2]++; e[3] += win; }
}
function addMatch(w, m, day) {
  const mode = RM_TYPES[m.mt];
  const ratings = m.p.map(x => x[3]).filter(r => typeof r === 'number' && r > 0);
  const avg = ratings.length ? ratings.reduce((a, b) => a + b, 0) / ratings.length : null;
  const band = avg == null ? null : BANDS.find(([, lo, hi]) => avg >= lo && avg < hi)?.[0];
  w.matches[mode]++;
  if (band) w.bandMatches[mode][band] = (w.bandMatches[mode][band] || 0) + 1;
  // A 1v1 mirror (both players on one civ) is a guaranteed 50%: counted for
  // play rate, left out of win rate. Team games keep every slot.
  const mirror = mode === '1v1' && m.p.length === 2 && m.p[0][0] === m.p[1][0];
  for (const [civ, , win] of m.p) {
    w.picks[mode]++;
    addPick(w[mode].all, civ, win, mirror);
    if (band) addPick(w[mode][band], civ, win, mirror);
  }
  if (m.mp) {
    w.mapMatches[mode]++;
    const e = w.maps[mode][m.mp] || (w.maps[mode][m.mp] = { g: 0, c: {} });
    e.g++;
    // First/last UTC day the map was played in this window: maps rotate in
    // and out of the ranked pool, so the page can tell which are current.
    if (day) { if (!e.first || day < e.first) e.first = day; if (!e.last || day > e.last) e.last = day; }
    for (const [civ, , win] of m.p) addPick(e.c, civ, win, mirror);
  }
  else if (m.mi) {
    const u = w.unknownMaps[mode][m.mi] || (w.unknownMaps[mode][m.mi] = { g: 0, mn: {} });
    u.g++;
    if (m.mn) u.mn[m.mn] = (u.mn[m.mn] || 0) + 1;
  }
  if (mode === '1v1' && m.p.length === 2 && !mirror) {
    for (const [a, b] of [[m.p[0], m.p[1]], [m.p[1], m.p[0]]]) {
      const k = `${a[0]}:${b[0]}`;
      const e = w.vs[k] || (w.vs[k] = [0, 0]);
      e[0]++; e[1] += a[2];
    }
  }
}
// Per-STEP tables (2026-12-08) for civstats/steps.json: the same civ and 1v1
// matchup counts cut by the match's average pre-game rating in STEP-wide
// slices, so the page can sum any range a visitor types (rounded to STEP)
// and show matchups for an ELO band. Kept out of summary.json (~300KB gz for
// 30 days) so the Civilization Stats tab's first paint doesn't wait on it.
const STEP = 100;
function emptySteps() { return { '1v1': {}, team: {}, vs: {} }; }
function addMatchSteps(s, m) {
  const mode = RM_TYPES[m.mt];
  const ratings = m.p.map(x => x[3]).filter(r => typeof r === 'number' && r > 0);
  if (!ratings.length) return;
  const i = Math.floor(ratings.reduce((a, b) => a + b, 0) / ratings.length / STEP);
  const t = s[mode][i] || (s[mode][i] = { n: 0, c: {} });
  t.n++;
  const mirror = mode === '1v1' && m.p.length === 2 && m.p[0][0] === m.p[1][0];
  for (const [civ, , win] of m.p) addPick(t.c, civ, win, mirror);
  if (mode === '1v1' && m.p.length === 2 && !mirror) {
    const v = s.vs[i] || (s.vs[i] = {});
    for (const [a, b] of [[m.p[0], m.p[1]], [m.p[1], m.p[0]]]) {
      const k = `${a[0]}:${b[0]}`;
      const e = v[k] || (v[k] = [0, 0]);
      e[0]++; e[1] += a[2];
    }
  }
}
// Today's file is still filling up (the crawl runs mid-day UTC), so windows
// end at yesterday: "last 7 days" means seven complete days.
const windows = {}, stepWindows = {};
for (const n of SUMMARY_DAYS) {
  const w = emptyWindow(), s = emptySteps();
  const used = [];
  for (const [d, ms] of dayFiles) {
    const a = ageDays(d);
    if (a < 1 || a > n) continue;
    used.push(d);
    for (const m of Object.values(ms)) { addMatch(w, m, d); addMatchSteps(s, m); }
  }
  used.sort();
  // Keep only the top Relic mapname per unknown id.
  for (const mode of ['1v1', 'team']) for (const u of Object.values(w.unknownMaps[mode])) {
    u.mn = Object.entries(u.mn).sort((a, b) => b[1] - a[1])[0]?.[0] || null;
  }
  windows[`${n}d`] = { from: used[0] || null, to: used.at(-1) || null, days: used.length, ...w };
  stepWindows[`${n}d`] = { from: used[0] || null, to: used.at(-1) || null, days: used.length, ...s };
}
const summary = { v: 1, generatedAt: Date.now(), bands: BANDS.map(([k, lo, hi]) => ({ k, lo, hi: hi >= 1e9 ? null : hi })), windows };
console.log(`Summary: 7d ${windows['7d'].matches['1v1']} 1v1 + ${windows['7d'].matches.team} team matches over ${windows['7d'].days} days; 30d ${windows['30d'].matches['1v1']} + ${windows['30d'].matches.team} over ${windows['30d'].days} days`);
{ const k = [...matchesById.values()].filter(m => m.mp).length;
  console.log(`Maps: ${k}/${matchesById.size} of this run's matches have a decoded map; 30d window: ${windows['30d'].mapMatches['1v1']} 1v1 + ${windows['30d'].mapMatches.team} team with a map, ${Object.keys(windows['30d'].maps['1v1']).length} 1v1 maps`);
  for (const mode of ['1v1', 'team']) {
    const u = Object.entries(windows['7d'].unknownMaps[mode]);
    if (u.length) console.log(`::warning::${mode}: ${u.reduce((a, [, x]) => a + x.g, 0)} games in 7d on map ids missing from MAP_STRINGS: ${u.map(([id, x]) => `${id} (${x.g}, Relic says ${x.mn})`).join(', ')} -- add them to lib/match-map.mjs`);
  } }
if (!DRY) await r2Put('civstats/summary.json', gz(summary), JSON_GZ(1800));
// Same generatedAt as the summary, so the page can tell the two belong together.
const steps = { v: 1, generatedAt: summary.generatedAt, step: STEP, windows: stepWindows };
if (STEPS_FILE) writeFileSync(STEPS_FILE, JSON.stringify(steps));
if (!DRY) await r2Put('civstats/steps.json', gz(steps), JSON_GZ(1800));

// Old day files
if (!DRY) for (const d of existingDays) if (ageDays(d) > KEEP_DAYS) { await r2Delete(dayKey(d)); console.log(`  removed old ${d}`); }

// ── 4. History top-up ─────────────────────────────────────────────────────
// pending.json: {v, m: {matchId: compact}, w: {pid: [matchId…]} (games seen,
// not yet in the archive), s: {pid: newest saved start t | 0 = no archive},
// b: {d: day, n: history writes that UTC day}}.
let historySaved = true; // false: the pending store couldn't be saved, so totals mustn't advance
const notSafe = new Set(); // players whose games this run could not be put in the store
if (!NO_HISTORY) {
  const PEND_FILE = process.env.COLLECT_PENDING_FILE; // testing: local file instead of R2
  const pr = PEND_FILE ? { body: existsSync(PEND_FILE) ? readFileSync(PEND_FILE) : null } : await r2Get(PENDING_KEY);
  const P = pr.body ? JSON.parse(pr.body) : { v: 1, m: {}, w: {}, s: {}, b: null };
  P.m ||= {}; P.w ||= {}; P.s ||= {};
  const today = dayOf(nowS);
  const month = today.slice(0, 7);
  if (P.mo?.m !== month) P.mo = { m: month, n: P.b?.d?.startsWith(month) ? P.b.n : 0 }; // first run: count today's writes so far
  delete P.b;
  let read = 0, firstReads = 0, wrote = 0, failed = 0, rowsAdded = 0, waiting = 0, overCap = 0, added = 0;

  // a) Players never read before: learn what their archive holds (once each),
  //    BEFORE storing anything for them — otherwise every recent game they
  //    already have would go into the store. Over the cap (or a failed read):
  //    nothing stored, and they stay owed (notSafe) so next run pulls them again.
  const have = new Map(); // pid -> Set of match ids in the archive (this run's first reads only)
  const unknown = [...rowsByPid.keys()].filter(pid => P.s[pid] == null);
  await pool(unknown.slice(0, FIRST_READS_PER_RUN), ARCHIVE_CONCURRENCY, async pid => {
    try {
      const cur = await r2Get(`profiles/${pid}.json`);
      read++; firstReads++;
      if (!cur.body) { P.s[pid] = 0; have.set(pid, new Set()); return; }
      const parsed = JSON.parse(cur.body);
      if (!parsed || !Array.isArray(parsed.matches)) { failed++; return; }
      have.set(pid, new Set(parsed.matches.map(r => String(r.g))));
      P.s[pid] = parsed.matches.reduce((a, r) => Math.max(a, r.t || 0), 0);
    } catch (e) { failed++; if (failed <= 5) console.error(`  history ${pid}: ${e.message}`); }
  });

  // b) This run's games go into the store, minus what's known saved.
  for (const [pid, games] of rowsByPid) {
    const saved = P.s[pid];
    if (saved == null) { notSafe.add(pid); continue; } // not read yet: owed again next run
    const h = have.get(pid);
    const w = new Set(P.w[pid] || []);
    for (const [id, t] of games) {
      if (h ? h.has(id) : (saved > 0 && t <= saved)) continue; // already in the archive
      if (w.has(id)) continue;
      w.add(id); added++;
      if (!P.m[id]) P.m[id] = compactById.get(Number(id));
    }
    if (w.size) P.w[pid] = [...w];
  }

  // c) Who is due, most at risk first: no archive, then oldest waiting game.
  const due = [];
  for (const [pid, ids] of Object.entries(P.w)) {
    if (P.s[pid] == null) { waiting++; continue; } // not read yet (first-read cap): next run
    const oldest = Math.min(...ids.map(id => P.m[id]?.t || nowS));
    const ageH = (nowS - oldest) / 3600;
    if (P.s[pid] === 0 || ids.length >= WRITE_MIN_NEW || ageH >= WRITE_MAX_AGE_H) due.push({ pid, noArchive: P.s[pid] === 0, ageH, n: ids.length });
    else waiting++;
  }
  due.sort((a, b) => (b.noArchive - a.noArchive) || (b.ageH - a.ageH));
  // This run may write what's left of the month's budget, minus a reserve for
  // each later day of the month.
  const d0 = new Date(nowS * 1000);
  const daysLeft = new Date(Date.UTC(d0.getUTCFullYear(), d0.getUTCMonth() + 1, 0)).getUTCDate() - d0.getUTCDate();
  const allowance = Math.max(0, HISTORY_WRITES_PER_MONTH - P.mo.n - RESERVE_PER_DAY * daysLeft);
  if (!DRY || PEND_FILE) P.lastRunAt = nowS;
  overCap = Math.max(0, due.length - allowance);

  // d) Write: read-merge-write, never shrinks (rule 7).
  await pool(due.slice(0, allowance), ARCHIVE_CONCURRENCY, async ({ pid }) => {
    try {
      const cur = await r2Get(`profiles/${pid}.json`);
      read++;
      const parsed = cur.body ? JSON.parse(cur.body) : { matches: [] };
      if (!parsed || !Array.isArray(parsed.matches)) { failed++; return; }
      const existing = parsed.matches;
      const rows = P.w[pid].map(id => P.m[id] && rowFromCompact(P.m[id], id, +pid)).filter(Boolean);
      const merged = mergeRows(existing, rows);
      if (merged.length < existing.length) { failed++; return; }
      if (!DRY) await r2Put(`profiles/${pid}.json`, encodeArchive(+pid, merged), ARCHIVE_HEADERS);
      wrote++; P.mo.n++; rowsAdded += merged.length - existing.length;
      P.s[pid] = merged.reduce((a, r) => Math.max(a, r.t || 0), 0);
      delete P.w[pid];
    } catch (e) { failed++; if (failed <= 5) console.error(`  history ${pid}: ${e.message}`); }
  });

  // e) Keep only matches someone still waits for; save the store.
  const keep = new Set();
  for (const ids of Object.values(P.w)) for (const id of ids) keep.add(String(id));
  for (const id of Object.keys(P.m)) if (!keep.has(id)) delete P.m[id];
  const waitGames = [...keep].length;
  console.log(`History: ${added} new games into the store (${notSafe.size} players not read yet, owed again); ${read} archives read (${firstReads} first-time), ${wrote} ${DRY ? 'would be written' : 'written'} (+${rowsAdded} games, ${P.mo.n}/${HISTORY_WRITES_PER_MONTH} this month), ${overCap} due but over budget (run allowance ${allowance}), ${waiting} waiting for more games; store holds ${Object.keys(P.w).length} players / ${waitGames} games; ${failed} failed`);
  const body = gz(P);
  console.log(`  pending store ${(body.length / 1048576).toFixed(1)} MB gz`);
  if (PEND_FILE) writeFileSync(PEND_FILE, JSON.stringify(P));
  else if (!DRY) {
    try { await r2Put(PENDING_KEY, body, JSON_GZ(0)); }
    catch (e) { historySaved = false; console.error(`Pending store not saved (${e.message}) — totals left as they were.`); }
  }
}
// ── 5. Totals for next run ────────────────────────────────────────────────
// Advance a player only once their games are collected AND saved. Anyone
// else keeps their old entry, so the next run owes them the same games plus
// new ones. A player with no old entry whose games are pending gets one
// that still owes what was found, so they aren't forgotten.
if (NO_HISTORY) console.log('Totals not saved (--no-history: games were not written to archives).');
else if (!historySaved) console.log('Totals not saved: the pending store failed, so games seen this run must be owed again.');
else {
  const next = {};
  let advanced = 0, held = 0;
  for (const [pid, e] of crawl) {
    const t = targets.get(pid), p = prev[pid];
    // Collected = every owed game is in the archive or the pending store, so it's safe.
    const done = !t || (collected.has(pid) && !notSafe.has(pid));
    // A ladder missing from today's crawl (its step failed) keeps yesterday's total.
    if (done) { next[pid] = [e.t[3] ?? p?.[0] ?? null, e.t[4] ?? p?.[1] ?? null, crawlAt]; if (t) advanced++; continue; }
    held++;
    if (p && t.need) { next[pid] = p; continue; }
    // Unknown player (no entry, or a ladder reset): owe what we saw, from the window start.
    const s = seen.get(pid);
    const back = lad => e.t[lad] == null ? null : Math.max(0, e.t[lad] - (s ? s[lad].size : 0));
    if (collected.has(pid)) next[pid] = [back(3), back(4), t.since];
  }
  // Not in today's crawl at all (a ladder's crawl failed): keep them as they were.
  for (const k in prev) if (!(k in next)) next[k] = prev[k];
  console.log(`Totals: ${advanced} players advanced, ${held} still owed next run`);
  if (STATE_FILE) writeFileSync(STATE_FILE, JSON.stringify({ v: 1, at: crawlAt, p: next }));
  else if (!DRY) await r2Put(STATE_KEY, gz({ v: 1, at: crawlAt, p: next }), JSON_GZ(0));
}
console.log(`Done in ${((Date.now() - t0) / 1000).toFixed(0)}s.`);
