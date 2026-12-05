# aoe2-data-collector

Scheduled data jobs for an Age of Empires II ranked-ladder stats site. They live in their own public repo so GitHub Actions minutes are free and unlimited; the site itself is private.

| Job | What it does | Schedule |
|---|---|---|
| `collect.yml` → `crawl_ladder.mjs`, `collect_matches.mjs` | Crawls both ranked ladders, pulls every player's new ranked games from Relic, files civ stats and tops up each player's saved match history. Relic only returns a player's last 10 games per type, so the more often this runs the fewer games heavy players lose. | every 3 hours |
| `family.yml` → `scripts/family_watch.mjs` | Finds accounts on a borrowed (Steam Family Sharing) copy of the game by asking Steam `IsPlayingSharedGame` about recently active ranked players. Publishes confirmed pairs only. | every 30 min |

Data goes to a Cloudflare R2 bucket. `lib/history-rows.mjs` defines the saved-match row format; it is a copy of the site's file, so change both together.

## Secrets (Settings → Secrets and variables → Actions)

`R2_ACCOUNT_ID`, `R2_BUCKET`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `STEAM_API_KEY`.

Nothing secret is stored in the code. Do not commit credentials.

## Running locally

Put the R2 variables in a `.r2-credentials` file (git-ignored) or the environment, then:

    node scripts/crawl_ladder.mjs 3 && node scripts/crawl_ladder.mjs 4
    node scripts/collect_matches.mjs --dry-run --limit 200
    node scripts/family_watch.mjs --dry-run --minutes 2
