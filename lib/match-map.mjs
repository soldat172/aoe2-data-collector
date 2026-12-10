// netlify/functions/_lib/match-map.mjs
//
// A Relic match's map name, shared by relic-matches.mjs (the live match
// list) and _lib/history-rows.mjs (the R2 archive's saved cards), so a game
// shows the same map name whether it comes from Relic or from the archive.
// Netlify's bundler inlines this into each function.

import { inflateSync } from 'node:zlib';

// The authoritative map for a match is NOT `mapname` — that field is stale
// lobby state from the host and is wrong for ~55% of real matches (confirmed
// 2026-08-07 by decoding all 76 stored matches for profile 305008: 42 had a
// `mapname` that contradicted the map actually played; every player in the
// same match gets the same wrong value, so it's stored wrong on the match
// record itself). The real map lives inside the `options` blob: base64 →
// zlib inflate → quoted base64 → binary list of length-prefixed "key:value"
// strings, where key "10" is the game's localization string id for the map
// name. This is how aoe2companion/aoe2insights display the correct map.
// Table extracted from the game's own
// resources/en/strings/key-value/key-value-strings-utf8.txt (ids 10875-11025,
// the RMS map-name block). New ranked maps ship new ids — extend as needed;
// unknown ids fall back to prettifyMapName(mapname).
const MAP_STRINGS = {
  10875: 'Arabia', 10876: 'Archipelago', 10877: 'Baltic', 10878: 'Black Forest',
  10879: 'Coastal', 10880: 'Continental', 10881: 'Crater Lake', 10882: 'Fortress',
  10883: 'Gold Rush', 10884: 'Highland', 10885: 'Islands', 10886: 'Mediterranean',
  10887: 'Migration', 10888: 'Rivers', 10889: 'Team Islands', 10890: 'Full Random',
  10891: 'Scandinavia', 10892: 'Mongolia', 10893: 'Salt Marsh', 10894: 'Yucatan',
  10895: 'Arena', 10896: 'King of the Hill', 10897: 'Oasis', 10898: 'Ghost Lake',
  10901: 'Nomad', 10902: 'Blind Random', 10914: 'Acropolis', 10915: 'Budapest',
  10916: 'Cenotes', 10917: 'City of Lakes', 10918: 'Golden Pit', 10919: 'Hideout',
  10920: 'Hill Fort', 10921: 'Lombardia', 10922: 'Steppe', 10923: 'Valley',
  10924: 'MegaRandom', 10925: 'Hamburger', 10926: 'CtR Random', 10927: 'CtR Monsoon',
  10928: 'CtR Pyramid Descent', 10929: 'CtR Spiral', 10930: 'Golden Swamp',
  10931: 'Four Lakes', 10932: 'Land Nomad', 10933: 'BR Battle On Ice',
  10934: 'BR El Dorado', 10935: 'BR Fall of Axum', 10936: 'BR Fall of Rome',
  10937: 'BR Majapahit Empire', 10938: 'Amazon Tunnel', 10939: 'Coastal Forest',
  10940: 'African Clearing', 10941: 'Atacama', 10942: 'Seize The Mountain',
  10943: 'Crater', 10944: 'Crossroads', 10945: 'Michi', 10946: 'Team Moats',
  10947: 'Volcanic Island', 10948: 'Acclivity', 10949: 'Eruption',
  10950: 'Frigid Lake', 10951: 'Greenland', 10952: 'Lowland', 10953: 'Marketplace',
  10954: 'Meadow', 10955: 'Mountain Range', 10956: 'Northern Isles',
  10957: 'Ring Fortress', 10958: 'Runestones', 10959: 'Aftermath',
  10960: 'Enclosed', 10961: 'Haboob', 10962: 'Kawasan', 10963: 'Land Madness',
  10964: 'Sacred Springs', 10965: 'Wade', 10966: 'Morass', 10967: 'Shoals',
  10968: 'Cliffbound', 10969: 'Isthmus', 10970: 'Dunesprings',
  10971: 'Golden Stream', 10972: 'Mountain Dunes', 10973: 'River Divide',
  10974: 'Sandrift', 10975: 'Shrubland', 10976: 'The Passage',
  10977: 'Hollow Woodlands', 10978: 'Karsts', 10979: 'Glade',
  10980: 'Fortified Clearing', 10981: 'QS Arabia', 10982: 'QS Fortified Clearing',
  10983: 'QS Glade', 10984: 'QS Nomad', 10985: 'Canals', 10986: 'Capricious',
  10987: 'Dingos', 10988: 'Graveyards', 10989: 'Metropolis', 10990: 'Moats',
  10991: 'Paradise Island', 10992: 'Pilgrims', 10993: 'Prairie', 10994: 'Seasons',
  10995: 'Sherwood Forest', 10997: 'Shipwreck', 10998: 'Team Glaciers',
  11000: 'Stranded', 11005: 'QS Runestones', 11006: 'QS Arena',
  11007: 'QS Black Forest', 11008: 'Great Wall', 11009: 'Sardis',
  11010: 'Aquarena', 11011: 'Forest Breach', 11012: 'Border Dispute',
  11013: 'Graupel', 11014: 'Chaos Pit', 11015: 'Mired', 11016: 'Murkwood',
  11017: 'Crownwood', 11018: 'Dorothea Quarry', 11019: 'Glacis',
  11020: 'Hengehold', 11021: 'Loch Ness', 11022: 'Rampart', 11023: 'Stonefront',
  11024: 'Thames', 11025: 'Vulpine', 11026: 'Arabian Desert', // 11026: added 2026-12-09 (was ~10% of ranked games, undecoded)
  // Second block (ids 301000+): DE-era special/real-world maps, same source
  // file. Socotra / Alpine Lakes / Water Nomad etc. live here, not in the
  // 10875-11025 range.
  301000: 'Alliance', 301001: 'Citadel', 301002: 'Clearing', 301003: 'Coastal',
  301004: 'Continental', 301005: 'Dark Forest', 301006: 'Desert Ridge',
  301007: 'Gold Mountain', 301008: 'Highland', 301009: 'Hill Country',
  301010: 'Inland', 301011: 'Inside Out', 301012: 'Land Nomad',
  301013: 'Large Islands', 301014: 'Mediterranean', 301015: 'MegaRandom',
  301016: 'Muddy Waters', 301017: 'Narrows', 301018: 'Nomad', 301019: 'Oasis',
  301020: 'Ocean Channel', 301021: 'Ocean Ring', 301022: 'Plateaus',
  301023: 'River Crossing', 301024: 'Rivers', 301025: 'Sahara',
  301026: 'Small Islands', 301027: 'Twin Settlements', 301100: 'Kilimanjaro',
  301101: 'Mountain Pass', 301102: 'Nile Delta', 301103: 'Serengeti',
  301104: 'Socotra', 301105: 'Amazon', 301106: 'China', 301107: 'Horn of Africa',
  301108: 'India', 301109: 'Madagascar', 301110: 'West Africa',
  301111: 'Bohemia', 301112: 'Earth', 301113: 'Canyons',
  301114: 'Enemy Archipelago', 301115: 'Enemy Islands', 301116: 'Far Out',
  301117: 'Front Line', 301118: 'Inner Circle', 301119: 'Motherland',
  301120: 'Open Plains', 301121: 'Ring of Water', 301122: 'Snakepit',
  301123: 'The Eye', 301124: 'Australia', 301125: 'Indochina',
  301126: 'Indonesia', 301127: 'Strait of Malacca', 301128: 'Philippines',
  301129: 'Bog Islands', 301130: 'Mangrove Jungle', 301131: 'Pacific Islands',
  301132: 'Sandbank', 301133: 'Water Nomad', 301134: 'Jungle Islands',
  301135: 'Holy Line', 301136: 'Border Stones', 301137: 'Yin Yang',
  301138: 'Jungle Lanes', 301139: 'Alpine Lakes', 301141: 'Bogland',
  301142: 'Mountain Ridge', 301143: 'Ravines', 301144: 'Wolf Hill',
  301145: 'Antarctica', 301146: 'Aral Sea', 301147: 'Black Sea',
  301148: 'Caucasus', 301149: 'Siberia', 301150: 'Swirling River',
  301151: 'Twin Forests', 301152: 'Journey South', 301153: 'Snake Forest',
  301154: 'Sprawling Streams',
};

// Decode a match's `options` blob and return the map's string id from key
// "10" (a positive integer), or null when there is none (blob missing/corrupt,
// key absent, or id ≤ 0 — custom-scenario lobbies report -2, one 2021-era
// match reported 0). The id is returned even when MAP_STRINGS doesn't know it,
// so the collector can count games on a map that a patch added (2026-12-09:
// the ranked pool rotates weekly, so a new map must not vanish silently).
export function mapIdFromOptions(optionsB64) {
  try {
    if (!optionsB64) return null;
    // Layer 1: base64 → zlib. Yields a JSON-style quoted base64 string.
    const inner = inflateSync(Buffer.from(optionsB64, 'base64')).toString('utf8');
    // Layer 2: that inner base64 → binary. Format observed live: 1 count
    // byte, then per entry a uint32-LE byte length followed by an ASCII
    // "key:value" string.
    const bin = Buffer.from(inner.replace(/"/g, ''), 'base64');
    let off = 1;
    while (off + 4 <= bin.length) {
      const len = bin.readUInt32LE(off);
      if (len <= 0 || len > 512 || off + 4 + len > bin.length) break;
      off += 4;
      const s = bin.toString('utf8', off, off + len);
      off += len;
      if (s.startsWith('10:')) {
        const id = parseInt(s.slice(3), 10);
        return (Number.isInteger(id) && id > 0) ? id : null;
      }
    }
    return null;
  } catch {
    return null;
  }
}

// The map name for a match, or null when the id is missing or not in
// MAP_STRINGS.
export function mapFromOptions(optionsB64) {
  const id = mapIdFromOptions(optionsB64);
  return id == null ? null : (MAP_STRINGS[id] || null);
}

// "Dunesprings.rms" / "megarandom.rms2" / "Team_Islands.rms" / "FourLakes"
// -> "Dunesprings" / "Megarandom" / "Team Islands" / "Four Lakes".
// Real mapname values are internal RMS filenames, not display names — no
// reliable name lookup exists, so this is a best-effort prettification, not
// a translation table. Three fixes over the original version: (1) strips
// ".rms2"/".rmsN" variants, not just a literal ".rms" suffix — these are
// common (megarandom.rms2, hideout.rms2) and were passing through unstripped;
// (2) splits CamelCase filenames into words (AfricanClearing -> African
// Clearing, FourLakes -> Four Lakes); (3) capitalizes lowercase-only names
// (nomad -> Nomad) instead of leaving them as-is.
export function prettifyMapName(raw) {
  if (!raw) return 'Unknown Map';
  let s = String(raw).replace(/\.rms\d*$/i, '');
  s = s.replace(/_/g, ' ');
  s = s.replace(/([a-z0-9])([A-Z])/g, '$1 $2');
  s = s.trim().replace(/\s+/g, ' ');
  s = s.split(' ').map(w => (w && /^[a-z]/.test(w)) ? w[0].toUpperCase() + w.slice(1) : w).join(' ');
  return s || 'Unknown Map';
}

// {name, custom} for one Relic match, in trust order (see MAP_STRINGS —
// `mapname` is wrong for over half of real matches):
//   1. options key "10" via the string table — authoritative.
//   2. prettified `mapname` — wrong often, but better than nothing.
//   3. "my map" lobbies with no decodable options id (custom scenarios
//      report id -2): "Custom Game". The decode DOES recover the real map
//      for most custom lobbies that ran a standard RMS map.
export function matchMap(m) {
  const decoded = mapFromOptions(m.options);
  const custom = !decoded && /^my map$/i.test(m.mapname || '');
  return { name: decoded || (custom ? 'Custom Game' : prettifyMapName(m.mapname)), custom };
}
