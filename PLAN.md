# Nostr Search Relay (NIP-50+) Architecture & Implementation Plan (Bun + TypeScript, SQLite FTS5)

## Goals
- Implement a Nostr relay that supports NIP-50 search (`filter.search`) and returns results ranked by relevance/quality.
- Extend search in a non-breaking way using query-string extensions (`key:value`) and optional extra filter fields (clients/relays can ignore).
- Single-machine deployment; no cloud dependencies.
- Continuous ingest from the Nostr network, with strong anti-spam/NSFW/malicious filtering.
- Support social-scoped search via `p` filters so clients can search within their network.
- Support flexible sorting (best/new/replies/likes/zaps) and engagement-aware ranking.
- Support proposed NIP-50 improvements:
  - Boolean operators, grouping, phrase matching
  - Query-string filter attributes: `limit/since/until`
  - Advertise capabilities via NIP-11.

## Non-Goals (initial scope)
- Full relay feature parity (broad NIP support beyond the chosen kinds).
- Complex boolean mixing between tag filters and full-text terms beyond "ANDed constraints" (can be added later).
- Cloud-hosted ML moderation (only offline/local methods).

## Supported Event Kinds (initial)
- Durable:
  - `0` (profiles) - store forever
  - `30023` (articles/longform) - store forever
- Hot/TTL:
  - `1` (notes) - TTL baseline 60 days
  - `6` (reposts) - TTL baseline 60 days
  - `7` (reactions) - TTL baseline 60 days
  - `9735` (zap receipts) - TTL baseline 60 days
  - `5` (deletions) - applied immediately; TTL not relevant (can be stored briefly for audit)

## Processes (single machine)
Three Bun services (can later be merged into one process with workers):
1. `ingest`:
   - Connects to upstream relays and streams events.
   - Validates, dedupes, classifies, assigns TTL, writes to DB.
   - Updates engagement aggregates incrementally.
2. `relay`:
   - WebSocket Nostr relay interface.
   - Implements NIP-50 `search` plus extensions and ranking.
   - Serves NIP-11 over HTTP.
3. `janitor`:
   - TTL pruning and lightweight DB maintenance.
   - Deletes in small batches to avoid long locks.

## Storage Strategy

### Databases
Two SQLite databases to isolate churn from durable data:
- `hot.db`: high-write/high-delete content (kinds 1/6/7/9735 + derived tables)
- `cold.db`: durable content (kinds 0/30023)

Reason:
- TTL deletes and VACUUM/optimization are frequent; keeping them out of durable data avoids fragmentation and operational risk.

### SQLite Configuration
- Use WAL mode.
- `synchronous=NORMAL`, reasonable cache size, `busy_timeout`.
- Batched writes with prepared statements.
- Keep transactions short.
- `hot.db`: periodic `PRAGMA optimize`; scheduled `VACUUM` off-peak.

## Core Schema (common shape for both DBs)

### `events`
- `id TEXT PRIMARY KEY`
- `pubkey TEXT NOT NULL`
- `kind INTEGER NOT NULL`
- `created_at INTEGER NOT NULL`
- `content TEXT`
- `sig TEXT`
- `raw_json TEXT` (optional; can be omitted if space-sensitive)
- `expires_at INTEGER NULL` (NULL = forever)
- `deleted_at INTEGER NULL`
- `replace_key TEXT NULL` (for replaceable/parameterized replaceable)
- `flags INTEGER NOT NULL DEFAULT 0` (bitmask: spam/nsfw/malicious/etc)
- `score_base REAL NOT NULL DEFAULT 1.0`
- `indexed_at INTEGER NULL`

Indexes:
- `(kind, created_at)`
- `(pubkey, kind, created_at)`
- `(expires_at)` for janitor

### `event_tags`
- `event_id TEXT NOT NULL`
- `tag TEXT NOT NULL`
- `value TEXT NOT NULL`

Indexes:
- `(tag, value)`
- `(event_id)`

### `events_fts` (FTS5)
- `event_id UNINDEXED`
- `content_norm`
- optional: `title`, `summary`, `lang` (useful for 30023 and future field queries)

### `event_metrics` (primarily `hot.db`)
- `event_id TEXT PRIMARY KEY`
- `replies INTEGER NOT NULL DEFAULT 0`
- `likes INTEGER NOT NULL DEFAULT 0`
- `reposts INTEGER NOT NULL DEFAULT 0`
- `zaps_count INTEGER NOT NULL DEFAULT 0`
- `zaps_msats INTEGER NOT NULL DEFAULT 0`
- `unique_reactors INTEGER NOT NULL DEFAULT 0`
- `updated_at INTEGER NOT NULL`

### `pubkey_state` (primarily `hot.db`)
- `pubkey TEXT PRIMARY KEY`
- `rep REAL NOT NULL DEFAULT 0`
- `labels INTEGER NOT NULL DEFAULT 0` (trusted/banned/etc)
- `rate_state TEXT` (serialized counters/windows)
- `nip05_domain TEXT NULL`
- `banned_until INTEGER NULL`
- `last_seen INTEGER NULL`

## Ingest Pipeline

### 1) Transport & Validation
- Connect to a configurable set of upstream relays.
- Verify:
  - event id format
  - signature validity
  - size limits (content, tag count, JSON size)
  - kind allowlist (initial kinds only)
- Deduplicate by `events.id` primary key.

### 2) Replaceable / Parameterized Replaceable Semantics
- Kind `0`: keep only latest profile per pubkey (update/replace).
- Kind `30023`: parameterized replaceable by `d` tag; keep latest per `(pubkey, d)`.
- Store `replace_key` to implement these efficiently.

### 3) Deletions (Kind 5)
- Mark referenced events as `deleted_at=now`.
- Remove from FTS (either physically delete the FTS row or exclude at query time).

### 4) Safety, Spam, NSFW, Malicious Filtering
Layered approach, starting deterministic and adding local ML later:
- Rate limits (per pubkey, per source relay, per time window).
- Duplicate/near-duplicate heuristics (hashing, repeated templates).
- Link heuristics (domain repetition, tracking params, known spam domains).
- Pubkey reputation (new-key penalty, allow/deny lists, historical behavior).
- NSFW labeling (keyword heuristics initially; optional offline classifier later).

Output:
- `flags` bitmask
- `score_base` multiplier baseline
- decision: indexable vs not indexable (but you may still store minimal metadata)

### 5) TTL Assignment
Defaults:
- Kind `1`: `expires_at = created_at + 60 days`
- Kinds `6/7/9735`: `expires_at = created_at + 60 days`
- Kind `0` and `30023`: `expires_at = NULL` (forever)

Future promotion rules (optional):
- Extend TTL for trusted authors or high engagement.
- Extend TTL for events referenced by durable content (e.g., linked from articles).

### 6) Persist + Index
- Insert into `events` and `event_tags`.
- Insert into `events_fts` only if indexable and not deleted.
- Update `event_metrics` incrementally for target events:
  - replies: events that reference an `e` tag in reply position (NIP-10 semantics as supported)
  - likes: kind `7`
  - reposts: kind `6`
  - zaps: kind `9735` receipts (validate enough to avoid obvious spam)

## Search / Query Surface

### NIP-11 Advertisement
Relay must publish (HTTP):
```json
{
  "supported_nips": [50],
  "nip50_search": {
    "boolean_operators": true,
    "filter_attributes": ["limit", "since", "until"]
  }
}
```

### NIP-50 Behavior
- Accept `REQ` filters with `search: "<query>"`.
- Return events sorted by relevance/quality (not by `created_at`).
- Apply `limit` after ranking.

### Query Expression Extensions (supported)

#### Boolean Operators & Phrases
- Whitespace-separated terms => implicit AND
- Double quotes for phrase matching: `"hello world"`
- `AND`, `OR` operators (uppercase, case-sensitive)
- Parentheses for grouping
- Precedence: `AND` binds tighter than `OR`
- Also support unary `NOT` (additive improvement)

#### Filter Attributes in Query String
- `limit:<number>`
- `since:<unix_ts>`
- `until:<unix_ts>`

Merge rules with subscription filter object:
- `effective_since = max(req.since, query.since)`
- `effective_until = min(req.until, query.until)`
- `effective_limit = min(req.limit, query.limit, serverMaxLimit)`

Defaults:
- `serverMaxLimit = 200`

### Non-breaking Search Extensions (query-string `key:value`)
Continue to support NIP-50-style extensions:
- `include:spam` (disables spam filtering)
- `nsfw:true|false`
- `domain:<domain>`
- `language:<iso639-1>`

Custom (this relay):
- Social scoping:
  - `p:<hexpubkey>` repeatable
  - `scope:authors|mentions|both`
- Sorting:
  - `sort:best|new|replies|likes|zaps`
- (Optional later) ranking knobs:
  - `w_replies:<float>`, `w_likes:<float>`, `w_zaps:<float>`, `time_decay:<float>`

### Social Network Filter Semantics (`p:`)
- `scope:authors`: only events whose `pubkey` is in `p` list
- `scope:mentions`: only events containing `#p` tags that match any `p`
- `scope:both`: union of authors + mentions

Implementation:
- `authors`: `events.pubkey IN (...)`
- `mentions`: `EXISTS (SELECT 1 FROM event_tags WHERE event_id=events.id AND tag='p' AND value IN (...))`

## Query Engine Implementation (SQLite FTS5)

### Parsing Layer
Module: `search-parser`
- Tokenize + parse into an AST:
  - `Term`, `Phrase`, `And`, `Or`, `Not`, parentheses groups
  - implicit AND nodes
- Extract attributes (`limit/since/until`) anywhere in the string.
- Extract extensions (`key:value`) and remove them from the AST.
- On parse failure: fallback to raw plain-text FTS query.

### Compilation Layer
Module: `search-compiler`
- Convert AST into a safe FTS5 `MATCH` query string:
  - uses `AND/OR/NOT`, parentheses, and quoted phrases
- Bind it as a parameter: `WHERE events_fts MATCH ?`

### Planning Layer
Module: `search-planner`
- Apply:
  - effective time bounds (`since/until`)
  - kind filters
  - deletion filter (`deleted_at IS NULL`)
  - spam/nsfw constraints unless disabled by extensions
  - social `p:` constraints
- Choose sort strategy and ranking formula.

### Ranking / Sorting
Default `sort:best` score:
- Base: FTS bm25 relevance
- Multiply by `score_base` and penalties from `flags`
- Add engagement boost from `event_metrics` with diminishing returns
- Apply time decay (unless `sort:new`)

Other sorts:
- `new`: order by `created_at DESC` (still respecting filters)
- `replies|likes|zaps`: metric-first ordering, then relevance/recency tie-breakers

## Relay Server Behavior
- WebSocket Nostr relay:
  - For `REQ` with `search`: run search pipeline, stream ranked `EVENT`s, end with `EOSE`.
  - For non-search filters: implement minimal structured retrieval for supported kinds or document limitations.
- HTTP:
  - NIP-11 endpoint providing `supported_nips`, `nip50_search`, limits, contact, version.

## Janitor / Maintenance
- Runs periodically:
  - Delete expired events from `hot.db` in chunks (e.g. 5k/txn):
    - remove from `events`
    - remove from `event_tags`
    - remove from `events_fts`
    - clean up `event_metrics` as needed (or keep for targets still present)
- Run `PRAGMA optimize` occasionally.
- Run `VACUUM hot.db` on a schedule/off-peak.

## Performance Targets & Tuning Notes
- Tens of thousands of events/day:
  - batch inserts and prepared statements are mandatory
  - avoid per-event synchronous fsync patterns (WAL + NORMAL)
  - keep classification cheap in v1; reserve heavy analysis for a background queue
- Keep query latency stable by:
  - precomputing aggregates (`event_metrics`)
  - keeping the query plan mostly "FTS first, then filter joins"
  - limiting expensive joins (`p:` lists should be capped reasonably)

## Security / Abuse Considerations
- Hard caps on:
  - query length
  - number of boolean operators / AST nodes
  - number of `p:` values accepted
  - maximum effective `limit`
- Rate limit REQ/search per connection/IP.
- Optionally require payment/auth for heavy queries (future).

## Implementation Roadmap (no coding yet)
1. Project skeleton (Bun + TS), config, logging, structured errors.
2. SQLite layer + migrations; create schema for `hot.db` and `cold.db`; PRAGMA bootstrap.
3. Ingest service:
   - upstream relay connections
   - validation + dedupe
   - replaceable/parameterized replaceable support
   - deletions (kind 5)
4. Indexing:
   - FTS normalization pipeline
   - tag extraction + indexes
5. Metrics aggregator:
   - reactions/reposts/zaps/replies -> `event_metrics` updates
6. Search parser/compiler:
   - boolean ops + phrases + parentheses
   - query-string attrs `limit/since/until`
   - extensions extraction (`include:spam`, `nsfw`, `p`, `scope`, `sort`)
   - fallback behavior
7. Search planner + ranking:
   - merge query attrs with REQ filter fields
   - social scoping joins
   - ranking + sorting
8. Relay server:
   - WebSocket REQ handler with NIP-50
   - HTTP NIP-11 response advertising `nip50_search`
9. Janitor:
   - batch TTL deletes
   - maintenance schedule hooks
10. Load testing + profiling:
   - synthetic ingest at expected rates
   - measure query latency under concurrent REQs
   - tune PRAGMAs, indexes, batching, and scoring weights
