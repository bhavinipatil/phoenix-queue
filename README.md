# Phoenix — a fault-tolerant code execution platform

[![tests](https://github.com/bhavinipatil/phoenix-queue/actions/workflows/test.yml/badge.svg)](https://github.com/bhavinipatil/phoenix-queue/actions/workflows/test.yml)

Phoenix runs and grades C++, Java and Python programs against hidden test cases — the engine behind
coding contests, lab exams, programming assignments and coding tests. Each submission gets a
verdict: **Accepted, Wrong Answer, Time Limit Exceeded, Runtime Error, Compilation Error**.
Underneath is a **job queue written from scratch** that keeps grading correctly when things break:
a worker thread dies mid-run, the whole server is killed with `kill -9`, a compiler stops working,
or hundreds of submissions arrive in the same second.

## Why a queue

When a contest is about to end, hundreds of students press *Submit* within seconds. Compiling and
running a program takes from a few milliseconds to several seconds, and a machine can only run a few
at once — one per CPU core, or the measured run times stop being fair. So submissions have to **wait
their turn** (LeetCode shows *“In queue…”*), and the queue must guarantee three things:

1. **No submission is judged twice** by two workers at the same time.
2. **No submission is lost**, even if the server crashes halfway through.
3. **A student is never punished for the system’s failure** — a broken compiler or a crashed worker
   must never turn into a wrong verdict.

In production you would build this on an existing broker such as RabbitMQ or BullMQ. This project
builds the queue itself, to show how those guarantees are actually achieved: atomic claiming,
fencing tokens, a write-ahead log, retries learned from outcomes, circuit breakers and backpressure.

## How a submission flows

```mermaid
flowchart LR
  A[Browser / API] -->|POST /api/submissions| B[HTTP server]
  B -->|1. save code to disk, fsync| C[(submissions/)]
  B -->|2. write 'add' to job log| D[(jobs.wal)]
  B -->|3. 202 Accepted| A
  D --> E{{Shared-memory job table}}
  E -->|atomic compare-and-swap| W1[Worker thread 1]
  E -->|atomic compare-and-swap| W2[Worker thread 2]
  E -->|atomic compare-and-swap| W3[Worker thread N]
  W1 -->|compile + run each test with limits| P[Child process]
  W1 -->|verdict + claim token| F[Main thread: fencing, retries, breaker]
  F -->|'done' to job log, verdict to store| C
  F -->|queue background copy check| E
```

1. The code is written to disk (atomically, flushed) **before** a judging job is queued; the job
   carries only the submission id.
2. The job is appended to the **write-ahead log** before the API answers `202 Accepted`.
3. Worker threads — half the logical cores, at least 2 — claim jobs from a table in **shared memory** with a
   single atomic **compare-and-swap**, so exactly one thread can win each job. No lock, no database.
4. The worker compiles the program and runs it on every hidden test in a separate process, with a
   time limit, a memory limit and an output limit. It stops at the first failing test.
5. The main thread accepts the result only if the worker’s **claim token** is still current
   (fencing), stores the verdict, logs `done`, and queues a background **copy check**.

## Self-healing: what goes wrong, and what happens

| What goes wrong | What the judge does by itself |
|---|---|
| The student’s program loops forever | Killed at the time limit; the test is run once more to confirm, then **TLE**. A verdict, never retried as a job. |
| A worker thread crashes while judging | Its submission is requeued **at once** (the thread’s exit is detected) and judged by another thread. If the dead thread’s result arrives late, its outdated claim token makes the main thread **reject** it. |
| The whole server is killed (`kill -9`) | On restart, every unfinished submission comes back from the **write-ahead log**. Nobody resubmits. |
| A temporary system failure (a process cannot start) | **Retried with backoff**; how many retries and how long to wait are **learned** from which failures actually recovered before. |
| The C++ compiler breaks | Classified **systemic**. After 3 in a row the **circuit breaker** pauses C++ judging only — Python and Java keep going. After a cooldown one probe is let through; when it succeeds, C++ resumes on its own. The affected submissions are shown as *system error — not your fault*, never as a wrong verdict. |
| A burst bigger than the queue | **Backpressure**: new submissions get `429` with `Retry-After`, computed from the measured drain rate, instead of the server falling over. It accepts again below a lower mark (hysteresis, so it does not flap). |
| A program prints forever / allocates too much | **Output Limit Exceeded** (killed early) / **Memory Limit Exceeded**. |
| The server itself dies while a program runs | The program would keep running (on Windows nothing stops it) and slow every later submission. On the next start the judge finds its leftover programs — every run lives in a private folder named in its command line — and stops them. Linux/macOS also have a kernel CPU-time limit on every run. |

Every one of these is exercised by the test suite — most of them on purpose, end to end, including a
real `kill -9` of the server in the middle of a contest rush.

## Copy detection

After a verdict, a background job compares the submission with **other people’s** submissions to the
same problem in the same language (resubmitting your own code is not copying):

- Code is **tokenized** — comments and spacing dropped, every identifier replaced by `I` — so renaming
  variables does not hide a copy.
- Five similarity features: **winnowing** fingerprints (the algorithm behind Stanford’s MOSS),
  fingerprint containment (catches a copy hidden inside a longer file), overlap with the real names
  kept, longest common token subsequence, and length ratio.
- A **logistic regression** turns them into a probability. Its weights and threshold were learned
  from **ConPlag**, a public dataset of competitive-programming submission pairs labelled by human
  reviewers, in which every non-copied pair is two different solutions to the *same* problem.
- Two-stage search: a cheap fingerprint score over all candidates, the full model only for the top 5.

Results on the held-out test split (`node tools/eval-copy-detection.js`, full report in
[eval/copy-detection.md](eval/copy-detection.md)):

| Method | Precision | Recall | F1 | ROC-AUC |
|---|---|---|---|---|
| **Logistic regression, 5 features** | **82.9%** | **69.0%** | **75.3%** (95% CI 63.3–85.1) | **0.895** |
| Winnowing similarity alone (MOSS-style) | 64.6% | 73.8% | 68.9% | 0.848 |

The test split is small (137 pairs) and in Java only, so treat these as indicative. A flag is a reason
for a person to look, never an automatic penalty.

## Measured results

Measured on a small **2-core cloud VM** (Linux, Node 22) — a laptop with more cores is faster.
Re-run them on your own machine with the commands below; both scripts write their own results file.

**Contest rush** (`npm run load-test`): 500 submissions arrive in the same second — a mix of correct,
wrong, too slow, crashing and non-compiling programs, so every expected verdict is known.

| Measure | Result |
|---|---|
| Accepted | 500 of 500 (all saved and queued in about 1 s) |
| Lost / judged twice / wrong verdict | **0 / 0 / 0** |
| All judged in | 238 s with 2 worker threads (2.1 verdicts/s) |

**Atomic claiming under maximum contention** (`npm run bench:sweep`): every thread races for the same
job at the same moment, 1,000 jobs per run.

| Threads | Throughput | Claim attempts | Lost a race | Duplicates |
|---|---|---|---|---|
| 1 | 1,100 jobs/s | 1,000 | 0 | 0 |
| 2 | 1,490 jobs/s | 1,131 | 131 | 0 |
| 4 | 1,582 jobs/s | 1,163 | 156 | 0 |
| 8 | 1,531 jobs/s | 1,225 | 219 | 0 |
| 16 | 1,259 jobs/s | 1,217 | 211 | 0 |

**5,736 atomic claim attempts, 717 genuinely contended, 0 jobs executed twice.**

**End-to-end crash test** (part of `npm test`): 60 submissions at once, one worker thread killed
mid-judging, then the whole server killed with `kill -9` and restarted — all 60 judged, each with the
correct verdict, exactly one result accepted per job.

## Running it

**Requirements:** Node.js 20 or newer, plus any of: **g++** (on Windows: MinGW-w64, e.g. from
[winlibs.com](https://winlibs.com)), **Python 3**, a **JDK 17+**. A language whose toolchain is
missing is simply shown as *not installed*; the rest work.

```powershell
npm install
npm start
```

Open <http://localhost:3000>. Pick a problem, write a solution, submit. The **System** tab has the
operator buttons: *Contest rush* (up to 1,000 simulated students submit to one problem at the same
moment — submit your own solution meanwhile and watch it wait its turn), *Kill a worker* and
*Break the C++ compiler*.

```powershell
npm test                    # 244 tests, about 3–4 minutes (Windows skips 4 Linux-only checks)
npm run load-test           # 500 submissions at once; writes bench/load-results.md
npm run bench:sweep         # claim throughput at 1, 2, 4, 8, 16 threads
npm run eval:copy-detection -- --data <folder with ConPlag version_1/ and version_2/>
```

Or in Docker (all three toolchains inside the image; set `OPERATOR_TOKEN` in a `.env` file first):

```powershell
docker compose up --build
```

## Configuration

All optional; set them in the environment or in a `.env` file (see `.env.example`).

| Variable | Default | Meaning |
|---|---|---|
| `PORT` | 3000 | HTTP port |
| `HOST` | `127.0.0.1` | Listen address. Anything else exposes the judge and **requires** `OPERATOR_TOKEN`. |
| `OPERATOR_TOKEN` | generated per run | Needed for operator actions; embedded in the page when opened on this machine. |
| `API_KEY` | — | If set, scripts must send it as `x-api-key` to submit. |
| `WORKERS` | half the logical cores (min 2) | Parallel judges. Kept below the core count on purpose: a judge measures time, and hyper-threads sharing a core (or a laptop slowing down under full load) would make run times unfair. |
| `ARENA_SLOTS` | 1000 | Most submissions waiting or running at once. |
| `BACKPRESSURE_HIGH` / `BACKPRESSURE_LOW` | 0.8 / 0.6 | Refuse new work above this share of the arena; accept again below the low share. |
| `VISIBILITY_TIMEOUT_MS` | 60000 | A claimed job with no result after this long is assumed lost and requeued. Each job’s run limit is kept safely below it. |
| `BREAKER_THRESHOLD` | 3 | Systemic failures in a row before a language is paused. |
| `BREAKER_COOLDOWN_MS` | 30000 | How long it stays paused before a probe. |
| `PRIORITY_AGING_MS` | 5000 | Each this much waiting adds +1 priority, so nothing starves. |
| `WAL` | 1 | `0` keeps jobs in memory only (no job log). |
| `WAL_FSYNC` | `batch` | `batch` (flush every 100 ms), `always` (every line), or `off`. |
| `COPY_CHECK` | 1 | `0` skips the background copy check. |
| `SUBMIT_RATE_LIMIT` | 60 | Submissions per client per 10 seconds. |
| `JUDGE_CXX` / `JUDGE_JAVAC` / `JUDGE_PYTHON` | auto | Use a specific compiler or interpreter. |
| `JUDGE_WARMUP` | `auto` | Start each compiled C++ program once, untimed, before timing it. `auto` = on Windows only (see Limitations); `1` always; `0` never. |
| `DATA_DIR` | `./data` | Submissions, job log and learned policy. |

**Time limits** are 2 s, written for C++; Java gets ×2 and Python ×3, as most judges do. Memory: 256 MB.

## API

| Method & path | What it does |
|---|---|
| `GET /api/problems`, `GET /api/problems/:id` | Problem list / one statement (never the tests) |
| `GET /api/languages` | Which languages this machine can judge |
| `POST /api/submissions` | `{ problem, language, code, author, priority? }` (priority 0–9, default 5) → `202 { id }`; `400` bad request, `429` busy (with `Retry-After`), `503` language unavailable or shutting down |
| `GET /api/submissions`, `GET /api/submissions/:id` | Verdicts, live status (`queued`, `judging`, `retrying`, `paused`), copy check, code |
| `GET /api/stream` | Server-Sent Events: live updates for the page |
| `GET /api/stats`, `GET /api/health` | Queue, workers, breakers, audit, job log, intake |
| `POST /api/admin/rush` `{ count, problem? }` · `/fault` · `/crash-worker` · `/reset` | Operator actions (token required). A rush submits simulated students' sample programs, marked as simulated and left out of the copy check. |

## Security

- Listens on **127.0.0.1** by default. Exposing it requires `HOST=…` **and** an `OPERATOR_TOKEN`.
- Every operator action needs the token in a custom header, which a malicious web page cannot add to
  a cross-site request; a Host-header check blocks DNS rebinding.
- Submitted programs run with a **minimal environment** — none of the server’s variables (tokens,
  keys) are passed to them — in a private temporary folder that is deleted afterwards, and as an
  unprivileged user in the Docker image.
- Input validation before anything is saved; per-client rate limiting; body size cap; redaction of
  anything token-like in what the engine displays.

## Limitations (stated plainly)

- **Not a security sandbox.** A hostile program could read files or use the network. A public
  judge must run every submission in an isolated container or VM (nsjail, gVisor, Firecracker).
  This project is meant to run on your own machine.
- On **Windows**, C++ and Python have no per-process memory limit (Java’s `-Xmx` still applies), and
  there is no kernel CPU-time backstop — leftover programs are stopped when the judge next starts.
- On **Windows**, antivirus (Microsoft Defender) scans a newly compiled `.exe` the first time it
  starts — measured at 100–750 ms on a laptop, and several seconds when many programs are compiled at
  once. So that this is not charged to the program, each C++ program is started once, untimed, before
  its tests are timed (`JUDGE_WARMUP`). Excluding the judge’s temporary folder from real-time scanning
  removes the delay altogether.
- Times are **wall-clock**, not CPU time; on a busy machine they vary. Workers are capped at half the
  logical cores, limits are 2 s for C++ (×2 Java, ×3 Python), and a time-out is confirmed by running
  that test once more before it becomes a TLE, so a momentary slowdown is not charged to the program.
- **Single machine.** To scale out you would move the job table and log to a shared store (or a
  broker) and run workers on several machines; the claim/fence/retry logic stays the same.
- After a crash a submission may be judged **again** (at-least-once delivery). That is harmless here
  because judging is deterministic, and the audit shows only one result is ever accepted per job.
- Copy detection was measured on **Java** pairs; C++ and Python share the tokenizer but their accuracy
  has not been measured separately.

## Project layout

```
src/
  queue/        the job queue engine — generic, knows nothing about judging
    engine.js     main thread: records, retries, fencing, breaker, recovery, backpressure
    worker.js     a worker thread: claim jobs atomically, run handlers
    shared.js     the shared-memory job table and the atomic claim
    wal.js        the write-ahead log (append, replay, compaction, lock with heartbeat)
    policy.js     the learned retry policy;  recovery.js  triage + remediation
    breaker.js    per-job-type circuit breaker;  classify.js  error classes from real codes
  judge/        code execution and grading, built on the queue
    registry.js   job types (one per language + copy_check) and their handlers
    runner.js     compile and run with limits, decide the verdict
    service.js    submit -> queue -> store the verdict; crash recovery
    reaper.js     stops programs left running by a judge that crashed
    store.js      submissions on disk (atomic writes)
    languages.js  toolchains;  problems.js  the problem set;  compare.js  output checker
  similarity/   copy detection: tokenizer, features, model, background check
  server.js     HTTP API, live stream, operator actions;  security.js
problems/       6 problems with hidden tests (generated by tools/build-problems.py)
examples/       sample programs named by the verdict they must get
public/         the web page (no framework, no build step)
test/           the test suite;  bench/  load test and claim benchmark
tools/          problem generator, copy-detection training and evaluation
eval/           the copy-detection evaluation report
```

## License

MIT — see [LICENSE](LICENSE).
