// netlify/functions/_lib/history-rows.mjs
//
// The R2 history archive's row format, shared by every writer so the shape
// can't drift: the site's relic-history-update function (profile views and
// the Update button) and the daily collect_matches script (the daily crawl).
// Netlify's bundler inlines this into each function; `_lib` is not deployed
// as a function of its own.
//
// Archive object: profiles/{pid}.json = {profile_id, matches:[row…]}, stored
// gzip-compressed (Content-Encoding: gzip) since 2026-11-12.
// Row: {t, lb, c, oc, o, r, pr, d, g} — t=start (unix s), lb=leaderboard_id,
// c=your civ id, oc=opponent civ ids, o=1 win/0 loss, r=rating after,
// pr=rating before (added 2026-11-13; older rows lack it), d=duration in REAL
// seconds, g=match id (the merge/dedupe key).
// Older rows from aoestats.io have a string `g` and IN-GAME `d` — readers
// handle that (rhGameSec in the page); writers here never produce it.
//
// Full card details, `x` (added 2026-11-17): {m: map name, p: [[profile_id,
// teamid, civ, rating before|null, rating after|null, outcome 1/0, name|null],
// …every player in the match]}. Kept only on each player's newest
// DETAIL_KEEP games per type (1v1 = lb 3/13, team = lb 4/14); older rows are
// cut back to the plain row on the next write (trimDetail). Rows written
// before that date never had it. Names are as they were at the time.

import { gzipSync } from 'node:zlib';
import { matchMap } from './match-map.mjs';

export const DETAIL_KEEP = 150;
const DETAIL_TYPE = { 3: '1v1', 13: '1v1', 4: 'team', 14: 'team' };

// profile_id -> alias from a getRecentMatchHistory response's `profiles`.
export function namesFrom(data) {
  const out = new Map();
  for (const p of data?.profiles || []) if (p && p.profile_id != null) out.set(p.profile_id, p.alias || null);
  return out;
}

// matchtype_id -> leaderboard_id, from relic-api.md's confirmed table.
// Ranked only: 6 = RM 1v1, 7/8/9 = RM team 2v2/3v3/4v4, 26-29 = Empire Wars.
// Anything else (custom lobbies, quick play, unranked) is never archived.
export const MATCHTYPE_TO_LB = { 6: 3, 7: 4, 8: 4, 9: 4, 26: 13, 27: 14, 28: 14, 29: 14 };

// The archive row for one member of one match, or null if the match isn't a
// ranked type or that member has no rating change recorded.
// The match's `x` details. Identical for every member, so a caller handling
// many members of one match (collect_matches) builds it once and passes it.
export function matchDetail(m, names) {
  return {
    m: matchMap(m).name,
    p: (m.matchhistorymember || []).map(mem => [
      mem.profile_id, mem.teamid, mem.civilization_id,
      Number.isFinite(mem.oldrating) ? mem.oldrating : null,
      Number.isFinite(mem.newrating) ? mem.newrating : null,
      mem.outcome === 1 ? 1 : 0,
      (names && names.get(mem.profile_id)) || null,
    ]),
  };
}

export function rowFor(m, pid, names, detail) {
  const lb = MATCHTYPE_TO_LB[m.matchtype_id];
  if (lb == null) return null;
  const members = m.matchhistorymember || [];
  const me = members.find(mem => mem.profile_id === pid);
  if (!me || me.newrating == null) return null;
  const startT = m.startgametime, endT = m.completiontime;
  return {
    t: startT,
    lb,
    c: me.civilization_id,
    oc: members.filter(mem => mem.profile_id !== pid && mem.teamid !== me.teamid).map(mem => mem.civilization_id),
    o: me.outcome === 1 ? 1 : 0,
    r: me.newrating,
    ...(Number.isFinite(me.oldrating) ? { pr: me.oldrating } : {}),
    d: (startT && endT) ? (endT - startT) : null,
    g: m.id,
    x: detail || matchDetail(m, names),
  };
}

// Rows for one player from a getRecentMatchHistory response (which may hold
// several players' matches when queried in a batch).
export function extractLiveHistory(data, pid) {
  const out = [];
  const names = namesFrom(data);
  for (const m of data?.matchHistoryStats || []) {
    const row = rowFor(m, pid, names);
    if (row) out.push(row);
  }
  return out;
}

// Never drops an existing row; a live row with the same id replaces it
// (keeping the saved details if the live row somehow has none). Details
// beyond each type's newest DETAIL_KEEP games are trimmed.
export function mergeRows(existingMatches, liveRows) {
  const byId = new Map();
  for (const row of existingMatches || []) byId.set(String(row.g ?? `${row.t}:${row.lb}:${row.r}`), row);
  for (const row of liveRows) {
    const k = String(row.g), prev = byId.get(k);
    byId.set(k, (!row.x && prev && prev.x) ? { ...row, x: prev.x } : row);
  }
  return trimDetail([...byId.values()].sort((a, b) => (a.t || 0) - (b.t || 0)));
}

// Rows sorted oldest first; returns them with `x` only on each type's newest
// DETAIL_KEEP. Never drops a row.
export function trimDetail(rows) {
  const seen = { '1v1': 0, team: 0 };
  const out = rows.slice();
  for (let i = out.length - 1; i >= 0; i--) {
    const row = out[i];
    if (!row || !row.x) continue;
    const type = DETAIL_TYPE[row.lb];
    if (type && ++seen[type] <= DETAIL_KEEP) continue;
    const { x, ...plain } = row;
    out[i] = plain;
  }
  return out;
}

export const ARCHIVE_HEADERS = { 'Content-Type': 'application/json', 'Content-Encoding': 'gzip' };
export function encodeArchive(pid, matches) {
  return gzipSync(JSON.stringify({ profile_id: pid, matches }), { level: 9 });
}

// ── Pending store (collector only, 2026-12-09) ────────────────────────────
// A ranked match reduced to what rowFor + matchDetail read, so a player's
// row can be rebuilt later without Relic: {t, e (completion), mt, m (map
// name), p: [[pid, team, civ, old|null, new|null, outcome, name|null], …]}.
// collect_matches keeps every not-yet-saved game in civstats/state/pending.json
// this way, so a player over the write cap loses nothing to Relic's
// 10-per-type window while waiting.
export function compactMatch(m, names, detail) {
  const x = detail || matchDetail(m, names);
  return { t: m.startgametime, e: m.completiontime || null, mt: m.matchtype_id, m: x.m, p: x.p };
}
export function rowFromCompact(cm, id, pid) {
  const lb = MATCHTYPE_TO_LB[cm.mt];
  if (lb == null) return null;
  const me = cm.p.find(x => x[0] === pid);
  if (!me || me[4] == null) return null;
  return {
    t: cm.t, lb, c: me[2],
    oc: cm.p.filter(x => x[0] !== pid && x[1] !== me[1]).map(x => x[2]),
    o: me[5] === 1 ? 1 : 0,
    r: me[4],
    ...(Number.isFinite(me[3]) ? { pr: me[3] } : {}),
    d: (cm.t && cm.e) ? (cm.e - cm.t) : null,
    g: Number(id),
    x: { m: cm.m, p: cm.p },
  };
}
