# aoe2-data-collector

Scheduled data jobs for an Age of Empires II ranked-ladder stats site. They live in their own public repo so GitHub Actions minutes are free and unlimited; the site itself is private.

| Job | What it does | Schedule |
|---|---|---|
| `heavy.yml` → `scripts/collect_heavy.mjs` | Re-pulls recent ranked matches for players who play a lot. Relic's API only returns the last 10 matches per type, so once-a-day pulls lose games for heavy players. Merges new games into each player's saved history and the civ-stats day files. | 5×/day |
| `family.yml` → `scripts/family_watch.mjs` | Finds accounts on a borrowed (Steam Family Sharing) copy of the game by asking Steam `IsPlayingSharedGame` about recently active ranked players. Publishes confirmed pairs only. | every 30 min |

Data goes to a Cloudflare R2 bucket. `lib/history-rows.mjs` defines the saved-match row format; it is a copy of the site's file, so change both together.

## Secrets (Settings → Secrets and variables → Actions)

`R2_ACCOUNT_ID`, `R2_BUCKET`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `STEAM_API_KEY`.

Nothing secret is stored in the code. Do not commit credentials.

## Running locally

Put the R2 variables in a `.r2-credentials` file (git-ignored) or the environment, then:

    node scripts/collect_heavy.mjs --dry-run
    HEAVY_PIDS=1234,5678 node scripts/collect_heavy.mjs --dry-run
    node scripts/family_watch.mjs --dry-run --minutes 2
