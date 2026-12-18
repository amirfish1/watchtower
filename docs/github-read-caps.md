# GitHub-backed queue read caps

Why the caps on `gh` reads are shaped the way they are, and what breaks when
a new read path bypasses them. Background: OPS-838/839 (a fleet of pollers
burning ~300 GraphQL points/min), fixed in WATCHTOWER-16.

## The caps only fire on a warm cache

Both guards live in `github_backend._list_issues`:

- the **ETag probe** — a free conditional REST request that turns a repeat
  read into a 304, and
- **`_LIST_FETCH_MIN_INTERVAL_S`** (60s) — a floor on how often a live fetch
  may happen at all.

Both require a populated `_LIST_CACHE` entry. That makes them invisible to
any *new* read path that starts cold: a fresh CLI process has an empty
in-memory cache, so it silently pays a full uncapped `gh issue list` per
state before either guard can engage. This was the actual shape of the
OPS-838 burn — not one hot loop, but many cold one-shot `wt` processes.

The fix is that non-strict reads seed `_LIST_CACHE` from
`~/.watchtower/gh-list-cache.json`, which carries both `etag` and
`fetched_at`. A cold process therefore starts warm enough to revalidate.

`strict=True` deliberately still pays for a live fetch. Its callers — claim,
close verification, `wt gh recheck`, `release_idle_workers` — are the paths
where acting on a stale list corrupts state (double-claiming a ticket, for
instance), so correctness outranks quota there.

## The two constants are coupled

`_LIST_FETCH_MIN_INTERVAL_S` (60s) and `_PERSISTED_LIST_STALE_S` (300s) must
move together. Raising the fetch interval alone ages persisted entries past
the staleness bound: seeded entries are then rejected as stale, soft readers
fall back to live fetches, and the change makes quota use *worse* than
before. Move both or neither.

## The quota guard reads the meter in-band

`_list_issues` has a third guard: under `_GH_GRAPHQL_LOW_THRESHOLD` remaining
GraphQL points it serves cached data rather than fetching. It learns
"remaining" by shelling out to `gh api graphql` right there in the read path,
so anything running that code inherits the machine's live quota.

In tests that made the cache/ETag suites a function of the fleet's hourly
burn: on a rested account they passed, and once the window was spent 11 of
them failed together, all reporting that a fresh read had served the persisted
snapshot (WATCHTOWER-27). `tests/conftest.py` therefore puts an inert `gh` on
PATH that answers the quota probe with a fixed healthy reading; a test that
needs a working `gh` installs its own in front of it.

## Adding a read path

If you add a code path that lists issues, route it through `_list_issues`
rather than calling `gh` directly, and decide explicitly whether it is
strict. A direct `gh issue list` anywhere else re-opens the OPS-838 hole.

## Exact issue reads

The REST issue and comment routes revalidate responses using GitHub's ETags.
Every exact read still contacts GitHub. A successful 304 reuses the specific
response paired with the validator. The cache holds at most 32 responses of
128 KiB each in the current process. A cold process reads from GitHub without
a validator. Comments have their own validator, and collections that fill a
page are fetched in full so changes on later pages always surface. A REST
primary-limit refusal still follows the existing GraphQL fallback.

`~/.watchtower/gh-rest-reads.jsonl` records one sample per observed HTTP
response, including each page of comments. Set `WATCHTOWER_GH_REST_READ_LOG`
to use another path. The current file and one rotated file each hold up to
1 MiB. The samples carry the route (`issue` or `comments`), page, HTTP
status, whether a validator was sent, and available core quota counters.
`primary_cost` is 1 for a core 200 and 0 for an authenticated core 304.
Other responses leave cost unknown. The counters reflect the shared account
window, so their deltas also include other callers. Writes, list polls, and
GraphQL have separate paths. The log contains no URLs, issue identifiers,
validators, auth values, or response content.
