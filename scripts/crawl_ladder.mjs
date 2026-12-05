// scripts/crawl_ladder.mjs
//
// Pages through a whole ranked ladder on Relic and writes crawl-out/leaderboard-{id}.json
// (profile, rating, wins, losses, last match time) for collect_matches.mjs.
// Crawl only: no database writes. (The site's own daily crawl does the
// Firebase / search-index work.)
//
//   node scripts/crawl_ladder.mjs 3     # 1v1 Random Map
//   node scripts/crawl_ladder.mjs 4     # Team Random Map
import { mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';

const RELIC_BASE = 'https://aoe-api.worldsedgelink.com';
const PAGE_SIZE = 200;       // Relic's hard cap
const DELAY_MS = 250;
const COVERAGE_MIN = 0.95;   // less than this of Relic's own rankTotal = a bad crawl, nothing written
const LB = parseInt(process.argv[2], 10);
if (![3, 4].includes(LB)) { console.error('usage: crawl_ladder.mjs <3|4>'); process.exit(2); }
const sleep = ms => new Promise(r => setTimeout(r, ms));

async function page(start) {
  const url = `${RELIC_BASE}/community/leaderboard/getLeaderboard2?title=age2&leaderboard_id=${LB}&start=${start}&count=${PAGE_SIZE}&sortBy=1`;
  for (let a = 1; ; a++) {
    try {
      const r = await fetch(url, { headers: { Accept: 'application/json' }, signal: AbortSignal.timeout(60000) });
      if (r.ok) return await r.json();
      if (a >= 4 || (r.status < 500 && r.status !== 429)) throw new Error(`HTTP ${r.status}`);
    } catch (e) { if (a >= 4) throw e; }
    await sleep(DELAY_MS * 8 * a);
  }
}

const rows = [];
let total = null;
for (let start = 1; ; start += PAGE_SIZE) {
  const data = await page(start);
  if (typeof data?.rankTotal === 'number' && data.rankTotal > 0) total = data.rankTotal;
  const who = new Map();
  for (const g of data.statGroups || []) if (g.members?.[0]) who.set(g.id, g.members[0]);
  let n = 0;
  for (const s of data.leaderboardStats || []) {
    if (s.leaderboard_id !== LB) continue;
    const m = who.get(s.statgroup_id); if (!m) continue;
    n++;
    rows.push({ profile_id: m.profile_id, rating: s.rating, rank: s.rank, leaderboard_id: LB, fetchedAt: Date.now(), w: s.wins, l: s.losses, lm: s.lastmatchdate });
  }
  if (n < PAGE_SIZE) break;     // short page = end of the ladder
  await sleep(DELAY_MS);
}
console.log(`Ladder ${LB}: ${rows.length} players${total ? ` of ${total}` : ''}`);
if (!total || rows.length < total * COVERAGE_MIN) { console.error('Crawl incomplete: not writing this ladder.'); process.exit(1); }
mkdirSync('crawl-out', { recursive: true });
writeFileSync(path.join('crawl-out', `leaderboard-${LB}.json`), JSON.stringify(rows));
