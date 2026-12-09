// COPY of worker/family-watch/src/core.js from the private site repo, with one change: runOnce accepts d.windowIndex.
// Keep the two in step if the logic changes.
// Family Sharing watch — pure logic (no Cloudflare APIs), unit-testable with mocks.
//
// Steam only names a lender while the borrower is IN the game, and it answers
// IsPlayingSharedGame for any account — even ones whose game list is private
// (tested 2026-12-04: 4 of 109 lobby players were on a borrowed copy, all
// private). So every minute we pick the accounts most likely to be playing
// AoE2 right now and ask Steam about each:
//   1. players in Relic's live lobby list (certain to be in the game)
//   2. ranked players whose last Relic game ended in the past 90 minutes, newest
//      first (measured: 4% of probes find a lender; "online on Steam" was 1.2%
//      and random accounts 0.08%) — this is the source for RANKED play, since
//      the lobby list only holds open custom lobbies
// The roster window rotates over the ranked roster (roster.bin: fixed-width records, so the Worker reads one small byte range).
//
// Free-plan Workers allow 50 external subrequests per run: 1 lobby list,
// 12 Relic calls (100 players each), the rest probes, 4 held back for publishing.
export const AOE2 = '813780';
export const REC = 26;                    // roster.bin record: pid (9, space-padded) + steamid64 (17)
export const WINDOW = 1200;               // roster accounts looked at per run (12 Relic calls)
export const BUDGET = 48;
const RESERVE = 4;
const RECENT_S = 90 * 60;                 // played a ranked game this recently = has AoE2 open
const TTL_OWN = 2 * 3600;                 // "no lender" is also what Steam says when the game isn't running, so ask again after 2h
const TTL_BORROW = 20 * 3600;             // a known borrower after 20h (also when a sighting is re-saved)
// "No lender" asked while the account is surely in AoE2 (in a game that
// started minutes ago, or in a lobby) means it owns the game: a borrowed
// account always plays on the lender's copy. Ask again only after a week.
const TTL_SURE = 7 * 24 * 3600;
const ttlOf = e => (e[1] === 1 ? TTL_BORROW : e[1] === 2 ? TTL_SURE : TTL_OWN);
const STALE_LINKS = 20 * 3600;            // ratings in links.json are refreshed at most this often

/** Same formula as scripts/steamshare/_steam.mjs privatePrefix(). */
export async function privatePrefix(key) {
  const d = await crypto.subtle.digest('SHA-256', new TextEncoder().encode('family:' + key));
  return 'family-' + [...new Uint8Array(d)].map(b => b.toString(16).padStart(2, '0')).join('').slice(0, 32);
}

export function parseRoster(text) {
  const out = [];
  for (let i = 0; i + REC <= text.length; i += REC) out.push([+text.slice(i, i + 9), text.slice(i + 9, i + REC)]);
  return out;
}

async function inChunks(items, n, fn) {
  for (let i = 0; i < items.length; i += n) await Promise.all(items.slice(i, i + n).map(fn));
}

/**
 * d = { now, budget, steam(path,params), lobbyPlayers() → [[pid,sid]],
 *       relicRecent(pids) → {pid: lastRankedGameUnixS},
 *       rosterCount, loadWindow(start,count) → [[pid,sid]],
 *       relicByNames(sids) → {sid:{pid,alias}}, relicStats(pids) → {pid:{a,r1,…}},
 *       state: {seen, pairs, links} }
 * Mutates d.state. Returns { calls, probed, found, pairsChanged, links|null }.
 */
export async function runOnce(d) {
  const st = d.state;
  const sec = Math.floor(d.now / 1000);
  let calls = 0;
  for (const [pid, e] of Object.entries(st.seen)) if (sec - e[0] > ttlOf(e)) delete st.seen[pid];

  const cand = [], have = new Set();
  const push = (pid, sid, pr, sure) => {
    if (!pid || !sid || have.has(pid)) return;
    const e = st.seen[pid];
    if (e && sec - e[0] < ttlOf(e) && !(sure && e[1] === 0)) return; // an unsure "no" is re-asked once AoE2 is surely open
    have.add(pid); cand.push({ pid, sid: String(sid), pr, sure: !!sure });
  };

  // lobbyPlayers: [pid, sid, pr?, sure?] — players certainly in AoE2 right now
  // (open lobbies; with the live-games feed, everyone in a game that just started).
  try { for (const [pid, sid, pr, sure] of await d.lobbyPlayers()) push(pid, sid, pr ?? 0, sure ?? true); } catch { /* lobby list is a bonus */ }
  calls++;

  if (d.rosterCount > 0) {
    const start = (((d.windowIndex ?? Math.floor(d.now / 60000)) * WINDOW) % d.rosterCount + d.rosterCount) % d.rosterCount; // windowIndex: lets a long-running caller step through the roster faster than once a minute
    const rows = await d.loadWindow(start, WINDOW);
    const sidOf = new Map(rows.map(r => [r[0], r[1]]));
    const batches = [];
    for (let i = 0; i < rows.length; i += 100) batches.push(rows.slice(i, i + 100).map(r => r[0]));
    await inChunks(batches, 4, async ids => {
      calls++;
      const lm = await d.relicRecent(ids);                       // { pid: unix s of the last ranked game }
      for (const [pid, t] of Object.entries(lm || {})) {
        const age = sec - t;
        if (age >= 0 && age <= RECENT_S) push(+pid, sidOf.get(+pid), 1 + age / RECENT_S);   // newest first
      }
    });
  }

  cand.sort((a, b) => a.pr - b.pr);
  const room = Math.max(0, (d.budget ?? BUDGET) - calls - RESERVE);
  const todo = cand.slice(0, room);
  let found = 0, pairsChanged = false;
  calls += todo.length;
  await inChunks(todo, 6, async c => {
    const j = await d.steam('IPlayerService/IsPlayingSharedGame/v1/', { steamid: c.sid, appid_playing: AOE2 });
    const l = j?.response?.lender_steamid;
    if (l === undefined) return;                                   // Steam failed: leave unchecked
    if (l === '0' || l === 0) { st.seen[c.pid] = [sec, c.sure ? 2 : 0]; return; }
    st.seen[c.pid] = [sec, 1];
    found++;
    const k = c.pid + ':' + l, e = st.pairs[k];
    if (!e) { st.pairs[k] = { b: c.pid, bs: c.sid, l: String(l), f: sec, t: sec, n: 1 }; pairsChanged = true; }
    else if (sec - e.t > TTL_BORROW) { e.t = sec; e.n++; pairsChanged = true; }
  });

  // Publish: resolve new lenders to AoE2 profiles, attach ratings, return links.json.
  let links = null;
  const stale = !st.links || sec - (st.links.at || 0) > STALE_LINKS;
  const unresolved = Object.values(st.pairs).filter(p => p.lp === undefined);
  if ((pairsChanged || stale) && Object.keys(st.pairs).length && calls < (d.budget ?? BUDGET)) {
    for (let i = 0; i < unresolved.length && calls < (d.budget ?? BUDGET); i += 50) {
      calls++;
      const m = await d.relicByNames([...new Set(unresolved.slice(i, i + 50).map(p => p.l))]);
      for (const p of unresolved.slice(i, i + 50)) { const r = m[p.l]; p.lp = r?.pid || 0; if (r?.alias) p.la = r.alias; }
    }
    const ok = Object.values(st.pairs).filter(p => p.lp && p.lp !== p.b);
    const ids = [...new Set(ok.flatMap(p => [p.b, p.lp]))];
    const prev = st.links?.acc || {};
    const acc = {};
    for (const id of ids) acc[id] = prev[id] || { a: null };
    for (let i = 0; i < ids.length && calls < (d.budget ?? BUDGET); i += 100) {
      calls++;
      const m = await d.relicStats(ids.slice(i, i + 100));
      for (const [id, v] of Object.entries(m)) acc[id] = { ...acc[id], ...v };
    }
    for (const p of ok) if (p.la && !acc[p.lp]?.a) acc[p.lp] = { ...acc[p.lp], a: p.la };
    const day = s => new Date(s * 1000).toISOString().slice(0, 10);
    const merged = new Map();
    for (const p of ok) {
      const k = p.b + ':' + p.lp, g = merged.get(k);
      if (!g) merged.set(k, { src: 'family', borrower: p.b, lender: p.lp, seen: day(p.t), first: day(p.f), ids: [p.b, p.lp] });
      else { if (day(p.t) > g.seen) g.seen = day(p.t); if (day(p.f) < g.first) g.first = day(p.f); }
    }
    links = { built: day(sec), groups: [...merged.values()], acc };
    st.links = { at: sec, acc };
  }
  return { calls, probed: todo.length, candidates: cand.length, found, pairsChanged, links };
}
