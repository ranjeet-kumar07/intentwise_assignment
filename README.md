# Generic Data Ingestion Service

A service that ingests data from arbitrary HTTP APIs and persists it — without being written for
any one source.

Onboarding a new API means writing **one YAML document**, not Java. No recompile, no redeploy.
The service works out how to page through the API, pulls the data, and stores it.

Verified live against five structurally different public APIs: **725 records, zero failures.**

---

## Quick start

### Option A — Docker (one command)

```bash
docker compose up --build
```

Then, in another terminal:

```bash
./scripts/demo.sh
```

### Option B — No Docker

```bash
mvn clean package
java -jar target/generic-ingestion-service-1.0.0.jar --spring.profiles.active=h2
./scripts/demo.sh
```

The `h2` profile runs entirely in memory — no database to install. Postgres is the real target and
what `docker compose` uses; H2 exists so the service can be evaluated with nothing installed.

| | |
|---|---|
| API | http://localhost:8080/api/v1 |
| Swagger UI | http://localhost:8080/swagger-ui.html |
| Health | http://localhost:8080/actuator/health |

Optional credentials — **everything works without them**:

```bash
export GITHUB_TOKEN=ghp_...      # 5000 req/hour instead of 60
export NASA_API_KEY=...          # instead of the shared DEMO_KEY
```

### What the demo does

Ingests from four built-in sources, re-runs one to prove idempotency, registers a **fifth API at
run time by POSTing YAML**, ingests that too, and prints the totals.

---

## The public APIs used

Chosen to be *structurally different*, not merely numerous. Each one exercises a code path the
others do not:

| Source | Auth | Pagination | Why it's here |
|---|---|---|---|
| **Rick & Morty** | none | cursor — next URL inside the body (`info.next`) | Baseline: unauthenticated, body-cursor |
| **PokéAPI** | none | offset/limit windows | Different stop semantics; **no id field**, so it exercises composite natural keys |
| **GitHub** | bearer (optional) | RFC 8288 `Link` header | Pagination in a *header*, real enforced rate limits, incremental via `since` |
| **NASA APOD** | **API key in the query string** | none (root-array body) | Credential in the URL; unpaginated; date-only timestamps; two sinks |
| **USGS earthquakes** | none | none (GeoJSON) | Registered at run time in the demo — the extensibility proof |

---

## Architecture

```
                    ┌──────────────┐
   YAML / JSON ───► │SourceRegistry│ ──► source_definition (JSONB)
   (no code)        └──────┬───────┘
                           │
    POST /ingest ──► IngestionService ──► one run per source, async, cancellable
                           │
                    ┌──────▼────────┐
                    │IngestionEngine│  fetch → extract → write → next page
                    └──────┬────────┘
        ┌──────────────┬───┴────┬─────────────┬──────────────┐
        ▼              ▼        ▼             ▼              ▼
  Authenticator   Paginator  HttpFetcher  RecordExtractor   Sink
   none              none     retry        schema-on-read    jdbc
   api-key           page      backoff      natural key      jsonl
   bearer            offset    rate limit   content hash     ← S3 goes here
   basic             cursor    redaction
   oauth2            link
```

Every column is a `switch` over a config enum plus an interface. Adding a variant means adding one
class, not editing the engine.

### The core idea

`SourceDefinition` is the entire contract. It describes the seed request, the credential scheme,
the pagination strategy, where records live in the response, how to resume, transport limits, and
destinations. Everything else in the service consumes it.

```yaml
name: rickandmorty-characters
request:
  baseUrl: https://rickandmortyapi.com
  path: /api/character
auth:
  type: none
pagination:
  type: cursor            # none | page_number | offset_limit | cursor | link_header
  nextPath: $.info.next
  maxPages: 5
extraction:
  recordsPath: $.results  # JSONPath to the records
  idPath: $.id            # their natural key
  timestampPath: $.created
sinks:
  - type: jdbc
```

---

## Key design decisions

### Schema-on-read: records are stored as received

No per-source table, no mapping layer. Records land in a `JSONB` column with a GIN index.

This is what makes config-only onboarding possible, but it is independently correct for ingestion:
an upstream that adds a field mid-run must not break the pipeline, and **reshaping data before it
has landed lets an upstream schema change destroy data you never got the chance to keep.**
Interpretation is deferred to whoever queries the table — which Postgres makes practical:

```sql
SELECT payload->>'name' FROM ingested_record
WHERE source_name = 'rickandmorty-characters' AND payload @> '{"species":"Human"}';
```

### Identity, and why re-running is safe

Records are keyed on `(source_name, natural_key)` and upserted, so **a repeat run is a no-op.**
Verified live: re-running PokéAPI gave `400 extracted, 0 new, 400 unchanged`.

Identity has two levels:

- **With `idPath`** — the natural key is that value, and a SHA-256 content hash detects updates.
- **Without one** — the natural key *is* the content hash. Byte-identical records still
  de-duplicate, but an *update* becomes indistinguishable from a new record and lands as a second
  row. A deliberate degradation, logged as a warning: many useful endpoints have no stable id, and
  refusing to ingest them would be the worse failure.

Hashing **canonicalises first** — object keys sorted recursively, array order preserved. An
upstream serialising from a hash map may legally reorder its keys between responses; without this,
every record looks modified and every incremental run rewrites the whole table while reporting a
large and entirely fictional change count.

### Handling live APIs

The concerns that only show up against real, external, production APIs:

| Concern | How it's handled |
|---|---|
| **Rate limits** | Client-side token bucket per source, shared across concurrent runs. Waiting for a 429 is too late — the request is spent, some APIs escalate penalties, and on a shared key the cost lands on someone else. |
| **`Retry-After`** | Honoured in both delta-seconds and HTTP-date forms, and it **wins over our own backoff**. GitHub's `X-RateLimit-Reset` is read as a fallback because that API returns it *instead of* `Retry-After`. A hint beyond 5 minutes fails the run rather than parking a thread. |
| **Retries** | Exponential backoff with **full jitter**. Without jitter, clients failing against the same upstream retry in lockstep and re-synchronise into a thundering herd against an API that is already struggling. |
| **Retry safety** | Only idempotent methods are retried. Free today since ingestion is read-only, but replaying a POST that may already have been applied upstream is a correctness bug wearing a resilience costume. |
| **Runaway pagination** | A finite `maxPages` ceiling *and* loop detection on visited URLs. A cursor stuck on its own value would otherwise re-ingest one page until the ceiling, burning the entire quota on a single page of data. |
| **Partial failure** | A run that dies at page 40 of 50 **keeps those 40 pages** and is marked `PARTIAL`. The upsert makes the retry idempotent, so keeping the data costs nothing and saves paying the rate limit twice. `PARTIAL` vs `FAILED` is the operational distinction: data landed and a retry tops it up, versus nothing landed and something is broken. |
| **Non-JSON responses** | An HTML error page served with a 200 fails clearly rather than storing garbage. |
| **Secrets** | Stored as `${env:NAME}` references, resolved only when a request is built. Never in the YAML in git, never in `GET /sources`. Credential values are redacted from logs based on **what the authenticator marked sensitive**, not a guess-list of suspicious names — so an oddly-named key parameter is still masked and `page` stays readable. |
| **Memory** | Pages stream: fetch, extract, write, discard. Buffering the dataset would make memory a function of how much data the upstream happens to hold. |
| **Crash recovery** | Runs left `RUNNING` by a killed process are failed at startup — otherwise the row claims to be in flight forever and blocks the per-source guard. |
| **Backpressure** | Bounded queue, `AbortPolicy`, surfaced as HTTP 429. An unbounded queue against a rate-limited upstream accumulates a backlog that can never drain, and the only symptom is runs starting later and later. |

### Incremental loading

Sources with a timestamp can resume from a watermark, sent as the API's own filter parameter
(`since`, `updated_after`, …).

**The watermark advances only on a clean finish.** Advancing per page recovers faster, but a run
failing at page 40 would have moved it past data it never wrote, and the next run would skip those
records *permanently*. Re-reading pages is cheap; silent data loss is not.

A configurable `overlap` re-reads a little before the watermark on each run, absorbing
non-monotonic upstream timestamps. Deduplication makes the overlap free.

### Extending the destination beyond a database

`Sink` is the seam, shaped so an S3 implementation is *natural* rather than merely possible:

- **Batch-oriented** — object stores charge and rate-limit per request, so a record-at-a-time
  interface would force every implementation to reimplement buffering.
- **`beginRun` / `completeRun` / `abortRun`** — a file-shaped sink needs somewhere to open a
  stream, somewhere to commit it, and critically somewhere to *not* commit a partial object.

`JsonlFileSink` demonstrates this with semantics genuinely unlike the database's: it stages to a
`.partial` file and renames on success — the filesystem's nearest equivalent to the transaction
`JdbcSink` gets for free, and the same trick an S3 writer plays with a temporary key.

Adding S3: implement `Sink`, add one enum constant, add one line to `SinkFactory`. Nothing else
changes.

---

## API

```bash
# List sources, with last run and stored record count
curl localhost:8080/api/v1/sources

# Trigger ingestion — 202 with a run id (paginating a live API takes minutes;
# holding the connection open would let the client's read timeout decide success)
curl -X POST localhost:8080/api/v1/sources/nasa-apod/ingest

# Poll it
curl localhost:8080/api/v1/runs/{runId}

# Register a new API at run time — YAML or JSON
curl -X POST localhost:8080/api/v1/sources \
  -H 'Content-Type: application/yaml' --data-binary @my-source.yaml

# Inspect stored records
curl 'localhost:8080/api/v1/sources/nasa-apod/records?limit=5'

# Everything else
curl localhost:8080/api/v1/stats
curl 'localhost:8080/api/v1/runs?status=FAILED'
curl -X POST localhost:8080/api/v1/runs/{runId}/cancel
curl -X POST localhost:8080/api/v1/sources/{name}/cursor/reset
```

Error codes are chosen so a client can act on the status alone: a bad definition is **400** (the
caller can fix it; 500 would tell them to retry something that fails identically forever), an
upstream failure is **502** (the fix is at the third-party API), and a source already running is
**409** (not rate-limited — colliding with in-flight work).

---

## Tests

```bash
mvn test
```

Unit tests for the fiddly parts — Link-header parsing, URL encoding, canonical hashing, backoff,
rate limiting, pagination stop conditions, extraction — plus **18 end-to-end tests** running the
whole pipeline against a WireMock upstream.

WireMock rather than the live APIs because these must pass offline, deterministically, without
spending a third-party quota — and because it is the only way to exercise the paths that matter
most: a 500 then a 200, a 429 with `Retry-After`, a record that changes between runs. The live side
is covered by `scripts/demo.sh`.

Each test names the failure it prevents rather than restating the code.

---

## Tradeoffs and assumptions

**Deliberately in scope.** OAuth2 client-credentials, even though no demo API needs it — the
commercial APIs behind this exercise (Amazon Advertising, Walmart Marketplace, most ads platforms)
all issue short-lived tokens that way, so omitting it would mean the design only covers the easy
half of the problem.

**Deliberately out of scope, and why:**

- **Only JSON over HTTP.** XML/CSV/SOAP would each need a parallel extraction path. The
  `RecordExtractor` seam is where they'd go.
- **Single-instance concurrency.** The "one run per source" guard is in-process. Multiple replicas
  need a database advisory lock — a small change, but it would be untested here and I'd rather ship
  a documented limit than an unverified feature.
- **`PaginationSpec` is one flat record covering all five strategies.** A sealed hierarchy would be
  more type-safe but would force polymorphic YAML deserialisation on whoever writes these files.
  The validator recovers the safety by rejecting fields a chosen strategy needs.
- **Watermarks are request-parameter based only.** Richer resumption (opaque replication tokens,
  changelog streams) needs source-specific knowledge and belongs behind a plugin, not in config.
- **Records are never deleted.** `last_seen_at` is maintained so upstream deletions are
  *detectable*, but acting on absence needs a full-sync guarantee this service doesn't make — and
  inferring deletion from a partial run would be destructive.

**Assumptions:**

- Response bodies fit in memory *per page* (capped at 64MB). Pages stream, so the dataset need not.
- Zoneless timestamps are UTC. This can be wrong by hours, but using the *server's* zone would make
  the watermark depend on where the service is deployed, and rejecting the value would discard the
  only signal incremental loading has. The `overlap` window is the knob that absorbs the skew.
- The API is trusted not to be hostile. There is no SSRF guard on configured base URLs — a real
  deployment behind an untrusted registration path would need an egress allow-list.

---

## What I'd do with more time

1. **Distributed locking** via a Postgres advisory lock, so the one-run-per-source guarantee
   survives horizontal scaling. The clearest gap today.
2. **An S3 sink.** The seam is built and demonstrated by the JSONL sink; this is mostly SDK wiring.
3. **Per-source schedules** rather than one global cron, plus jitter so twenty sources don't all
   fire at `:00`.
4. **Dead-letter records.** Individual records that fail to write are counted but not captured;
   they should land somewhere inspectable.
5. **Micrometer metrics + a dashboard.** The run table has the data; it should be scrapeable.
6. **Response caching via ETag / If-None-Match**, which several of these APIs support and which
   would cut quota consumption significantly on re-runs.
7. **A pagination "dry run" endpoint** that fetches one page and reports what it found, so a new
   source definition can be validated against the real API before a full run.

---

## How I used AI tools

I built this with Claude Code, using it heavily for implementation and using tests as the check on
its output. I own every line and can explain all of it.

**Where it helped most:** scaffolding the strategy interfaces and their implementations, writing
Flyway migrations for two dialects, and generating the test matrix — particularly enumerating edge
cases I'd have reached more slowly by hand, like `Retry-After` in HTTP-date form or Link headers
containing commas.

### Where it got things wrong

**The one that mattered.** I asked for a strict-by-default extractor: a misspelled `recordsPath`
must fail loudly, because the alternative is a run that reports success having ingested nothing.
The generated code looked right — it caught `PathNotFoundException` and threw an `ExtractionException`
on the first page.

It never fired. The shared JSONPath configuration had `DEFAULT_PATH_LEAF_TO_NULL` enabled, which
resolves a missing path to `null` **instead of throwing**. The strict branch was unreachable. Both
pieces were individually reasonable; together they silently disabled the exact protection I'd asked
for.

I caught it because I wrote the test as an assertion about *behaviour I wanted* rather than about
code that existed — `assertThatThrownBy(...)` on a typo'd path. It failed. Reading the code alone
wouldn't have found it: the `try/catch` looks correct, and the interaction is two files apart.
Fixed on both sides — the option is off, and the extractor null-checks the result too, so it no
longer depends on that configuration staying correct.

**Two more, both found the same way:**

- A `401` reported `httpRequests: 0`. `httpRequests` was only incremented on the success path, so
  any page that failed outright showed no cost — a run burning five attempts against a rate limit
  before dying looked free, exactly when knowing the cost matters most.
- The optional-credential idiom `${env:GITHUB_TOKEN:-}` resolved to an empty string and would have
  sent a literal `Authorization: Bearer ` header, turning "no token configured" into a 401 that
  looks like broken credentials. I found this writing the GitHub definition, not from a test.

**The pattern.** The AI's failures clustered in *interactions between correct-looking pieces*, not
in individual functions. Its code compiles and reads well, which makes review a weak check — the
strict-extraction bug survived my reading of it. What caught all three was writing tests as claims
about intended behaviour and letting them fail. I also pushed back on it repeatedly during the
build: a `FetchResponse` constructor that assigned a field twice, a `URI` rebuild with a
meaningless `resolve` chain, redaction that masked `page=2` along with the API key. Fluent output
is not correct output.
