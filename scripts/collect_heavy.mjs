// scripts/collect_heavy.mjs
//
// Heavy-player match pass. The daily collection (in the site's private repo)
// pulls everyone once a day, but Relic only returns each player's last 10
// matches per match type, so a player who plays more than 10 ranked games
// of one type between two pulls loses the overflow for good. This pass
// re-pulls just those players several times a day.
//
// Who: civstats/state/heavy.json on R2 = {v, at, p:{pid: unix s last seen
// heavy}}, written by the daily collection (anyone who played 6+ ranked RM
// games of one type in a day, kept 7 days). Override with HEAVY_PIDS=1,2,3.
//
// What: getRecentMatchHistory, 40 players per call. For each rostered player
// it merges the new rows into profiles/{pid}.json (read-merge-write, never
// shrinks; same row shape as the site, via lib/history-rows.mjs) and files
// every ranked RM match with a winner into civstats/days/{day}.json (merged
// by match id, so the daily run can't double count).
//
// R2 write budget (free tier: 1M/month, the site already uses ~740K): a
// player's archive is written only when it has HEAVY_WRITE_MIN+ unsaved games
// or unsaved games older than HEAVY_WRITE_AGE_H, at most MAX_WRITES per run.
// Games left unwritten stay in Relic's window and are tried again next run.
//
//   node scripts/collect_heavy.mjs [--dry-run] [--limit N]

import { gzipSync } from 'node:zlib';
import { r2Get, r2Put, pool } from './_lib/r2.mjs';
import { rowFor, matchDetail, namesFrom, mergeRows, encodeArchive, ARCHIVE_HEADERS, MATCHTYPE_TO_LB } from '../lib/history-rows.mjs';

const RELIC_BASE = 'https://aoe-api.worldsedgelink.com';
const BATCH = 40;
const CONCURRENCY = parseInt(process.env.HEAVY_CONCURRENCY, 10) || 6;
const HEAVY_WRITE_MIN = parseInt(process.env.HEAVY_WRITE_MIN, 10) || 4;
const HEAVY_WRITE_AGE_H = 10;
const MAX_WRITES = parseInt(process.env.HEAVY_MAX_WRITES, 10) || 2500;
const ROSTER_MAX_AGE_D = 7;
const MAX_MATCH_AGE_DAYS = 7;
const RM_TYPES = { 6: '1v1', 7: 'team', 8: 'team', 9: 'team' };
const ROSTER_KEY = 'civstats/state/heavy.json';

const args = process.argv.slice(2);
const DRY = args.includes('--dry-run');
const limIdx = args.indexOf('--limit');
const LIMIT = limIdx >= 0 ? parseInt(args[limIdx + 1], 10) : Infinity;
const sleep = ms => new Promise(r => setTimeout(r, ms));
const nowS = Math.floor(Date.now() / 1000);
const dayOf = t => new Date(t * 1000).toISOString().slice(0, 10);
const t0 = Date.now();

// ── Roster ───────────────────────────────────────────────────────────────
let roster;
if (process.env.HEAVY_PIDS) {
  roster = process.env.HEAVY_PIDS.split(',').map(s => +s.trim()).filter(n => Number.isInteger(n) && n > 0);
} else {
  const r = await r2Get(ROSTER_KEY);
  if (!r.body) { console.log('No heavy-player roster yet (the daily collection writes it). Nothing to do.'); process.exit(0); }
  const p = JSON.parse(r.body).p || {};
  roster = Object.entries(p).filter(([pid, t]) => /^\d{1,12}$/.test(pid) && nowS - t <= ROSTER_MAX_AGE_D * 86400)
    .sort((a, b) => b[1] - a[1]).map(([pid]) => +pid);
}
roster = roster.slice(0, LIMIT);
const rosterSet = new Set(roster);
console.log(`${roster.length} heavy players${DRY ? ' (dry run)' : ''}`);
if (!roster.length) process.exit(0);

// ── Pull ─────────────────────────────────────────────────────────────────
async function relicBatch(ids) {
  const url = `${RELIC_BASE}/community/leaderboard/getRecentMatchHistory?title=age2&profile_ids=${encodeURIComponent(JSON.stringify(ids))}`;
  for (let attempt = 1; ; attempt++) {
    try {
      const r = await fetch(url, { headers: { Accept: 'application/json' }, signal: AbortSignal.timeout(90000) });
      if (r.ok) return await r.json();
      if (attempt >= 5 || (r.status < 500 && r.status !== 429)) throw new Error(`HTTP ${r.status}`);
    } catch (e) { if (attempt >= 5) throw e; }
    await sleep(2000 * 2 ** attempt);
  }
}
const batches = [];
for (let i = 0; i < roster.length; i += BATCH) batches.push(roster.slice(i, i + BATCH));

const rowsByPid = new Map();    // pid -> Map(g -> row)
const matchesById = new Map();  // for civ stats
const seenIds = new Set();
let failed = 0, calls = 0;
function absorb(m, names) {
  if (seenIds.has(m.id)) return;
  seenIds.add(m.id);
  const mem = m.matchhistorymember || [];
  if (MATCHTYPE_TO_LB[m.matchtype_id] != null) {
    let detail = null;
    for (const x of mem) {
      if (!rosterSet.has(x.profile_id)) continue; // only the players this pass owns
      const row = rowFor(m, x.profile_id, names, detail || (detail = matchDetail(m, names)));
      if (!row) continue;
      const rows = rowsByPid.get(x.profile_id) || new Map();
      rows.set(String(row.g), row);
      rowsByPid.set(x.profile_id, rows);
    }
  }
  const mode = RM_TYPES[m.matchtype_id];
  if (!mode || !m.startgametime || nowS - m.startgametime > MAX_MATCH_AGE_DAYS * 86400) return;
  if (!mem.some(x => x.outcome === 1)) return;
  matchesById.set(m.id, { t: m.startgametime, mt: m.matchtype_id, p: mem.map(x => [x.civilization_id, x.teamid, x.outcome === 1 ? 1 : 0, x.oldrating ?? null]) });
}
await pool(batches, CONCURRENCY, async ids => {
  calls++;
  try {
    const data = await relicBatch(ids);
    const names = namesFrom(data);
    for (const m of data?.matchHistoryStats || []) absorb(m, names);
  } catch (e) { failed++; console.error(`  batch failed: ${e.message}`); }
});
console.log(`Relic: ${calls - failed}/${calls} calls ok in ${((Date.now() - t0) / 1000).toFixed(0)}s; ${rowsByPid.size} players with ranked games, ${matchesById.size} RM matches`);
if (failed > calls * 0.2) { console.error('Over 20% of Relic calls failed: writing nothing.'); process.exit(1); }

// ── Day files (merged by match id) ───────────────────────────────────────
const byDay = new Map();
for (const [id, m] of matchesById) { const d = dayOf(m.t); (byDay.get(d) || byDay.set(d, {}).get(d))[id] = m; }
const gz = obj => gzipSync(JSON.stringify(obj), { level: 9 });
for (const [d, fresh] of [...byDay].sort()) {
  const key = `civstats/days/${d}.json`;
  const prev = await r2Get(key);
  const old = prev.body ? JSON.parse(prev.body).matches : {};
  const merged = { ...old, ...fresh };
  const added = Object.keys(merged).length - Object.keys(old).length;
  console.log(`  ${d}: ${Object.keys(merged).length} matches (+${added})`);
  if (added > 0 && !DRY) await r2Put(key, gz({ v: 1, day: d, matches: merged }), { 'Content-Type': 'application/json', 'Content-Encoding': 'gzip', 'Cache-Control': 'public, max-age=3600' });
}

// ── Archives ─────────────────────────────────────────────────────────────
let read = 0, wrote = 0, rowsAdded = 0, deferred = 0, upToDate = 0, errs = 0;
const due = [];
await pool([...rowsByPid], 24, async ([pid, rows]) => {
  try {
    const cur = await r2Get(`profiles/${pid}.json`); read++;
    let existing = [];
    if (cur.body) {
      const parsed = JSON.parse(cur.body);
      if (!parsed || !Array.isArray(parsed.matches)) { errs++; return; } // never overwrite what we can't read
      existing = parsed.matches;
    }
    const have = new Set(existing.map(r => String(r.g)));
    const fresh = [...rows.values()].filter(r => !have.has(String(r.g)));
    if (!fresh.length) { upToDate++; return; }
    const oldestH = (nowS - Math.min(...fresh.map(r => r.t))) / 3600;
    if (cur.body && fresh.length < HEAVY_WRITE_MIN && oldestH < HEAVY_WRITE_AGE_H) { deferred++; return; }
    due.push({ pid, n: fresh.length });
  } catch (e) { errs++; if (errs <= 5) console.error(`  ${pid}: ${e.message}`); }
});
due.sort((a, b) => b.n - a.n);
const over = Math.max(0, due.length - MAX_WRITES);
await pool(due.slice(0, MAX_WRITES), 24, async ({ pid }) => {
  try {
    const cur = await r2Get(`profiles/${pid}.json`); // re-read right before writing
    const parsed = cur.body ? JSON.parse(cur.body) : { matches: [] };
    if (!parsed || !Array.isArray(parsed.matches)) { errs++; return; }
    const merged = mergeRows(parsed.matches, [...rowsByPid.get(pid).values()]);
    if (merged.length < parsed.matches.length) { errs++; return; }
    if (merged.length === parsed.matches.length) { upToDate++; return; }
    if (!DRY) await r2Put(`profiles/${pid}.json`, encodeArchive(pid, merged), ARCHIVE_HEADERS);
    wrote++; rowsAdded += merged.length - parsed.matches.length;
  } catch (e) { errs++; if (errs <= 5) console.error(`  ${pid}: ${e.message}`); }
});
console.log(`Archives: ${read} read, ${wrote} ${DRY ? 'would be written' : 'written'} (+${rowsAdded} games), ${deferred} deferred, ${over} over the cap, ${upToDate} up to date, ${errs} errors. Done in ${((Date.now() - t0) / 1000).toFixed(0)}s.`);
