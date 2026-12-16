# Phoenix Queue

A self-healing job queue that runs real work on real OS threads, classifies real failures,
and tunes its own retry policy from what actually happened.

Nothing in this project is simulated. The jobs are real HTTP requests and real readings from
the machine it runs on. The failures are real operating-system and HTTP errors. The only thing
produced on purpose is the *timing* of a failure, so that a demo is reproducible — and where
that happens it is labelled fault injection, which is a standard testing technique.

---

## Run it

```bash
npm install
npm start          # dashboard on http://localhost:3000
```

Other commands:

```bash
npm test                     # 100 behaviour tests — every claim this README makes
npm run bench -- --sweep     # throughput curve + the contention/correctness test
npm run bench -- 1000        # single run, 1000 jobs
```

Run it **directly** (`npm start`) to read the real machine: inside a container the
process scan sees only the container's own processes and the disk check reads the
container filesystem.

With Docker:

```bash
docker compose up --build    # queue + a separate dependency container
docker compose stop flaky    # kill the dependency -> real ECONNREFUSED, watch it cope
docker compose start flaky   # bring it back -> the retries succeed
```

Turn real browsing into queue work — the proxy runs from startup, so just set your
operating system's HTTP and HTTPS proxy to `127.0.0.1:8080` and turn it off there when
you're done. Every site you visit appears in the Live Browsing panel, and each new host
produces a real availability-check job that a worker thread executes.

No configuration is needed on either kind of network. Each request tries direct first;
if the **connection** fails (not merely the HTTP status), it retries through an upstream
proxy, and whichever route worked is preferred from then on. One unreachable website is
not enough to switch routes — three consecutive direct failures are.

The upstream address is found in order of trustworthiness: `UPSTREAM_PROXY` if set, then
whatever the machine is currently configured to use, then whatever was seen on an earlier
run. That last step matters more than it looks: the moment the browser is pointed at this
proxy, the machine's proxy setting reads `127.0.0.1`, which is *this* proxy — following
it would loop forever, so it is refused, and without a memory there would then be no route
out at all. The address is therefore written to `data/upstream.json` the first time it is
seen, and re-checked every minute so a network change is picked up without a restart.

For an `https` site the proxy sees the **hostname only** — the page itself is encrypted
between the browser and the server, and this deliberately does not decrypt it.

Optional LLM for the report agent (works fine without it). Copy `.env.example` to
`.env` and put a free key in it — the file is read at startup, so it only has to be
written once:

```bash
cp .env.example .env     # then paste a GEMINI_API_KEY into it
npm start
```

The dashboard always states which path wrote each report, `llm` or `template`, so the
system never implies a model ran when it did not. If the key is missing, rate-limited or
unreachable, the deterministic template takes over and the demo carries on.

---

## What it actually does

Applications hand work to the queue and get an answer immediately. Worker threads pick the
work up in the background, run it, and deal with whatever goes wrong.

```
  producer                    PHOENIX QUEUE                        worker threads
 ──────────                 ─────────────────                     ────────────────
 POST /jobs   ──────►   ┌──────────────────────┐   atomic claim   ┌──────────────┐
 scheduler    ──────►   │  shared-memory arena │ ◄──────────────► │  thread 1..N │
                        │  pending / running   │  (compare-and-   │  run handler │
                        │  retry  / dead-letter│   swap, no lock) │              │
                        └──────────┬───────────┘                  └──────┬───────┘
                                   │                                     │ failure
                                   │                                     ▼
                                   │                        ┌────────────────────────┐
                                   │                        │ 1 triage    classify   │
                                   │                        │ 2 remediate decide     │
                                   │                        │ 3 report    explain    │
                                   │                        └───────────┬────────────┘
                                   │                                    │
                                   ▼                                    ▼
                         retry with learned backoff          dashboard / PDF / breaker
```

### The job types are real work

| Job | What it really does | Failures it really produces |
|---|---|---|
| `fetch_url` | HTTP GET, then parses the page title | `ENOTFOUND`, `ETIMEDOUT`, `ECONNRESET`, 4xx, 5xx |
| `check_link` | availability check, in one of two modes | `ECONNREFUSED`, `UND_ERR_SOCKET`, and 4xx/5xx in strict mode |
| `collect_metrics` | real CPU busy %, memory, load, uptime | rare; mostly the success path |
| `disk_check` | real free space via `statfs` / `df` / `wmic` | `ENOENT`, `EACCES` |
| `process_scan` | real process list via `ps` / `tasklist` | `ESRCH`, `EACCES` |
| `alert` | raised *by* a metrics job when a threshold is crossed | `ValidationError` on a bad payload |

`collect_metrics`, `process_scan`, `disk_check` and `check_link` also run on a schedule, which
is what makes this a monitoring pipeline rather than a one-shot queue.

---

## The parts worth explaining

### 1. Real parallelism, and a claim with no lock

The pool is sized to the machine: `max(2, availableParallelism() - 1)`, leaving one core for
the main thread and the HTTP server. Each worker is a real `worker_thread`, so threads run on
different cores at the same instant.

Job state lives in a `SharedArrayBuffer` that every thread can see. Claiming a job is one
instruction:

```js
Atomics.compareExchange(slots, statusIndex, PENDING, PROCESSING)
```

The CPU performs read, compare and write as a single indivisible step. If every thread tries
the same job in the same nanosecond, exactly one sees `PENDING` returned and wins. Nobody takes
a lock, so no thread ever blocks waiting for another — this is lock-free, not mutual exclusion.

Threads are also given several I/O-bound jobs at once, because a thread waiting on a network
reply is doing nothing useful. CPU-bound job types are limited to one per thread, since more
than one per core only causes context switching.

### 1b. "Is it up?" is not the same question as "does it serve a page?"

`check_link` has two modes, and the difference came out of running it against real
browsing traffic.

* **Strict** (a URL someone typed): the page must work, so a 404 is a failure.
* **Reachability** (a check generated from browsing): any HTTP answer at all proves the
  host responded, so only a connection failure counts as down.

The second mode exists because real traffic is not made of homepages. Loading one page
touches API subdomains that legitimately have nothing at their root (`clients4.google.com/`
really is a 404) and sites that refuse `HEAD` from non-browsers (`claude.ai/` returns 403).
Judging those as outages produced a 98% failure rate that said nothing about whether
anything was actually wrong — and the engine's own systemic detection correctly flagged
the handler as the suspect.

### 2. The failure classifier reads real error codes

Every failure carries an identity stamped by the OS or the remote server, and the classifier
reads that rather than searching the message text:

| Evidence | Class | Because |
|---|---|---|
| `ENOTFOUND`, `ETIMEDOUT`, `ECONNREFUSED`, `ECONNRESET`, `EAI_AGAIN` | transient | the network or their server; retrying can work |
| HTTP 5xx, 429, 408 | transient | their side failed or throttled us |
| HTTP 4xx | bad data | *our* request is wrong; retrying repeats the mistake |
| `ValidationError`, `ERR_INVALID_URL` | bad data | the payload itself is invalid |
| `TypeError`, `ReferenceError` with no OS code underneath | systemic | a defect in our own handler |
| `EACCES`, `EPERM`, `ERR_NO_HANDLER` | systemic | permissions or configuration; a human must act |
| anything else | unknown | retried once, then **learned** from the outcome |

One subtlety that matters: Node's `fetch()` reports network failures as
`TypeError: fetch failed` and buries the real cause one or two levels down, sometimes inside an
`AggregateError`. Read only the top-level error and you will wrongly blame your own code, so
the classifier walks the whole cause chain before deciding.

### 3. The retry policy is learned, not hardcoded

For every *error code @ target* the engine keeps a small record. Measured in a real run:

```
ECONNREFUSED@127.0.0.1:45999   done  8   recovered  0   rate 0.00   -> retry 1x  (learned: not recoverable)
HTTP503@127.0.0.1:4029         done 24   recovered 24   rate 1.00   -> retry 4x
```

The rate is computed over **resolved** episodes only — ones that either recovered or
finally gave up. An episode still being retried has no outcome yet. Counting it as a
failure would be a trap: during a burst of simultaneous failures against one target every
episode is briefly unresolved, so the engine would conclude "nothing here ever recovers",
cut the retry budget to one attempt, and make that conclusion true.

Same engine, same moment, two targets, two different policies — derived entirely from what
happened, not from anything written in the code.

Those numbers decide two things:

* **how many attempts** are worth spending — 4 when retrying usually works, 1 when it has never worked
* **how long to wait** — the backoff starts near the recovery time actually observed, not a fixed 2s

An error code with no rule is retried once, the outcome is recorded, and after five samples the
engine commits to a classification for it. The classifier grows its own rules.

Three guards keep this honest rather than naive:

* **A minimum of 5 samples** before any learned value overrides the default, so one unlucky
  event cannot rewrite the policy.
* **A moving average**, so recent outcomes count more than old ones and the policy follows the
  world when it changes.
* **Exploration.** A budget of 1 removes the only way a recovery could ever be observed, so a
  rate of zero would freeze permanently even after the target came back. Every tenth decision
  spends an extra attempt purely to re-test the engine's own conclusion.

One subtlety worth knowing, because getting it wrong breaks the whole thing: `seen` counts
failure *episodes*, not attempts. `recovered` can only increment once per job, so counting every
retry in the denominator would drag the rate towards zero just because a job was retried — and
the engine would "learn" that nothing is recoverable, cut the budget to one attempt, and thereby
remove its own chance of ever observing a recovery. A feedback loop can trap itself.

This is statistics and a feedback loop, not machine learning. There is no model.

### 4. The circuit breaker is scoped to handler defects

If the `disk_check` handler throws, every `disk_check` job is doomed until someone edits the
code. The breaker pauses **only that job type**, so one broken handler cannot starve the healthy
ones, and the rest of the queue keeps running. After a cooldown it allows exactly one probe job
through; if the probe passes, the type resumes on its own and the held jobs drain.

It deliberately does **not** trip on a flaky remote host. A job type is one piece of our code,
but a remote host is one of many targets that code talks to — pausing every link check because
one website is down would be wrong, and the adaptive retry policy already handles that case.
A per-host breaker for remote dependencies is a known gap, listed below.

### 5. Crash recovery has a fast path and a backstop

* **Fast path** — when a worker thread dies, the main thread sees its `exit` event and requeues
  whatever that thread was holding immediately.
* **Backstop** — any job held longer than the visibility timeout (12s) is assumed lost and
  requeued. This covers the case the exit event cannot: the whole process going down.

### 6. Privacy by design

Everything leaving the engine is redacted first: file paths become a hash plus extension, URL
query strings and credentials are stripped, and token- or email-shaped strings are masked.
Finished job records expire after an hour rather than accumulating.

---

## Measured results

From `npm run bench -- --sweep` on a 2-core Linux container, Node 22:

| threads | 1000 jobs in | throughput | claim attempts | contended | duplicates |
|---|---|---|---|---|---|
| 1 | 1019 ms | 981 jobs/s | 1000 | 0 | 0 |
| 2 | 903 ms | 1107 jobs/s | 1113 | 113 | 0 |
| 4 | 896 ms | 1116 jobs/s | 1140 | 134 | 0 |
| 8 | 911 ms | 1098 jobs/s | 1141 | 135 | 0 |
| 16 | 1247 ms | 802 jobs/s | 1146 | 144 | 0 |

**5,540 atomic claim attempts, 526 genuinely contended, 0 duplicate executions.**

Throughput peaks near the core count and then falls, because past that point extra threads only
add context-switching overhead. That is the measured answer to "why not more workers?".

The benchmark runs in *stampede mode*: every thread scans from slot 0 so they all go for the
same job, and a short busy-spin widens the window between reading the status and running the
compare-and-swap. Without that, threads rarely collide and the claim is never actually tested.
Stampede mode is never used in normal operation.

Run it on your own machine; the numbers will differ with your core count.

---

## Honest limitations

These are real and worth stating before anyone asks:

* **Single machine.** Threads share memory in one process. This is genuine parallelism but it is
  not a distributed system — there is no clustering, no replication, no consensus.
* **No per-host circuit breaker.** The breaker is scoped to handler defects; a persistently
  failing remote dependency is handled only by the retry policy.
* **Fixed-size arena.** 20,000 job slots and 512 bytes of payload each, allocated up front.
* **Storage is a JSON file** for the learned policy; job records live in memory. A real
  deployment would use Redis or a database, which is also what would let workers run as separate
  processes or on separate machines.
* **The triage and remediation agents are rule- and statistics-based, not an LLM.** Only the
  report agent can use a model, and the dashboard always states which path wrote the text.
* **No authentication on the dashboard's operator actions** (requeue, kill thread, inject fault).
  The job-submission API supports an `API_KEY`, but the dashboard does not.
* **No backpressure** when producers outrun the workers, and no TLS.
* **Inside a container, `process_scan` sees only the container's own processes**, not the
  host machine's. Run it with `npm start` to read the real machine.
* **The browser proxy does not decrypt HTTPS.** It records the hostname and byte counts
  for encrypted connections and nothing more, which is a deliberate choice, not a gap.
* **The mock dependency is a test double.** It is a real HTTP server returning real status codes
  and really resetting sockets, but it exists so failures are reproducible on demand.

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `PORT` | 3000 | HTTP port |
| `WORKERS` | `cores - 1` | override the thread pool size |
| `IO_CONCURRENCY` | 4 | I/O-bound jobs per thread |
| `VISIBILITY_TIMEOUT_MS` | 12000 | when a held job is assumed lost |
| `BREAKER_THRESHOLD` | 4 | consecutive systemic failures before opening |
| `BREAKER_COOLDOWN_MS` | 30000 | how long the breaker stays open before probing |
| `API_KEY` | — | if set, `POST /api/jobs` requires `x-api-key` |
| `GEMINI_API_KEY` / `GROQ_API_KEY` | — | enables the LLM report agent |
| `PROXY_PORT` | 8080 | port the browser proxy listens on |
| `UPSTREAM_PROXY` | — | chain through another proxy, e.g. a campus one |
| `PROXY` | 1 | `0` disables the browser proxy entirely |
| `STAMPEDE` | 0 | contention test mode (the benchmark sets this itself) |
| `DATA_DIR` | `./data` | where the learned policy is persisted |

## HTTP API

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/jobs` | submit a job: `{ type, payload, idempotencyKey?, priority? }` |
| GET | `/api/stream` | Server-Sent Events feed the dashboard consumes |
| GET | `/api/stats` `/api/jobs` `/api/policy` `/api/audit` `/api/incidents` | read state |
| GET | `/api/report.pdf` | incident report as a PDF |
| POST | `/api/fault` | inject or remove the handler defect |
| POST | `/api/crash-worker` | kill the next thread to claim a job |
| POST | `/api/requeue/:id` | operator action on a dead-lettered job |
| GET/POST | `/api/proxy` | proxy status, and start/stop for scripting |
| POST | `/api/reset` | clear jobs (`?policy=1` also clears what was learned) |
