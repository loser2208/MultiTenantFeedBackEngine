# Results

**Machine:** Apple M5 laptop (10 cores, 16 GB), macOS 26.5. Postgres 17.12 and ClickHouse 26.11
run locally with default settings (fsync on). Go 1.27.4. The Postgres server, load generator and
service all share the one laptop, so absolute numbers are a floor, not a capacity claim.
Raw JSON is in `results/`.

## 1. Noisy neighbour: FIFO vs DRR (invariant I8)

**Question.** One tenant floods the system. Can the other tenants still get classified promptly,
and what does protecting them cost?

**Setup** (`make fairness`):
- **Tenants:** 1 heavy tenant at **100×** the arrival rate of each of 9 light tenants (2.3/s each,
  heavy 230/s).
- **Arrivals:** open-loop Poisson, so the schedule doesn't slow down when the system does.
- **Load:** 250 items/s offered against ~200 items/s modelled capacity (**1.25× overload**).
- **Simulated LLM:** 8 concurrent calls, latency 150 ms + 25 ms per item, lognormal (σ = 0.5).
  Output tokens make per-item latency real, and the fixed part is time-to-first-token.
- **Batching:** up to 10 items per call, all from one tenant (each tenant has its own taxonomy
  prompt).
- **Runs:** 110 s each with the first 10 s excluded. Every measured light item is waited for, so
  none are censored. 5 runs per mode, seeds 1000–1004.
- **Measures:** `wait` = time from pending to dispatched to the LLM; `end-to-end` = time from
  ingest to classified.

| mode | runs | light-tenant samples | light wait p50 | **light wait p99** | light end-to-end p99 | heavy items/s | **total items/s** | mean batch |
|---|---|---|---|---|---|---|---|---|
| FIFO | 5 | 10,373 | 62.2 s [61.6–63.4] | **114.5 s** [112.6–116.3] | 114.7 s [112.8–142.7] | 111 [110–114] | **121** [120–124] | 4.7 |
| DRR  | 5 | 10,373 | 0.066 s [0.066–0.071] | **0.246 s** [0.228–0.277] | 0.682 s [0.669–0.720] | 94 [92–95] | **115** [112–116] | 4.2 |

Cells show the median across runs, with [min–max].

**Findings**
- **DRR cut light-tenant p99 wait 466× (114.5 s → 0.25 s).** Under FIFO, light tenants queue
  behind the heavy tenant's backlog, and their wait grows with the length of the overload. Under
  DRR it is bounded by roughly one batch time, however long the burst lasts.
- **Fairness costs 5.4% of throughput (121 → 115 items/s)**, and the cause was measured: DRR
  serves light tenants as soon as they have work, in small batches (mean batch 4.7 → 4.2 items),
  and every call pays the fixed latency. Two ways to buy the throughput back: a short linger
  window for small tenants, or cross-tenant batching where taxonomies are shared.
- **The heavy tenant is slowed, not starved:** it still gets 94 items/s, about 80% of capacity.
  That is the definition of work conservation.
- Both modes run below the ~200 items/s modelled capacity because that model assumes full
  10-item batches. Per-tenant batching under mixed load averages 4–5 items per call.

**Bugs this experiment found**
- The first version of the in-flight cap was **not work-conserving**. It idled half the workers
  whenever only the heavy tenant had work (total throughput 80 vs FIFO's 122 items/s in the trial
  run). The cap is now soft: it orders tenants and never idles a free worker.
- It also showed that an LLM simulator with flat per-call latency overstates the cost of small
  batches. The simulator now includes a per-item term.

**Integrity notes**
- FIFO run 5 (seed 1004) was **invalidated by a laptop sleep** (14:00:44 to 14:10:02 per
  `pmset`), which inflated its p99 to 1,224 s. It was re-run with the same seed under
  `caffeinate` (112.6 s, in line with the other runs). The invalid run is kept in
  `results/fairness_raw_with_sleep.json`.
- Runs 1–4 and DRR run 5 used the binary from before the code-review fixes. A post-fix DRR run
  with seed 1004 reproduced the result (0.242 s light p99, 113 items/s).

## 2. Apply throughput (invariants I1, I2, I4, I10)

**Setup** (`make bench-apply`):
- 50,000 messages over 10,000 records (~5 versions per record), with versions shuffled so the
  guard rejects stale writes along the way.
- Each message is inbox-deduplicated at ingest, leased as part of a message group, applied with
  a version-guarded full-snapshot upsert, and **acked in the same transaction**.
- After each run the benchmark **verifies that every record converged to its highest version**.
  A number from a run that lost work would be rejected.

| apply workers | seconds | msgs/s |
|---|---|---|
| 1 | 13.19 | 3,790 |
| 2 | 7.39 | 6,767 |
| 4 | 5.02 | 9,961 |
| 8 | 3.21 | 15,571 |
| 16 | 2.49 | **20,109** |

Scaling is near-linear to 4 workers and sub-linear after that, as one local Postgres (on the same
laptop as the load generator) saturates on commits and WAL. There is one transaction per message
group, applying all of that record's pending versions (about 5 here) at once. That is why
throughput exceeds one commit per message.

## 3. Correctness

| Test | What it proves |
|---|---|
| `TestConvergence` (e2e) | 3 tenants × 80 records with random histories (edits, deletes, late creates, duplicate and re-keyed redeliveries, shuffles), 8 ingesters, 6 apply workers, a crashing consumer, an injected projector crash. Postgres **and** ClickHouse FINAL must equal a reference model, and reconcile must be clean. **Mutation check:** disabling the version guard makes it fail |
| No-op regression | v1 A → v3 A → late v2 B ends at A (the no-op still advances the version) |
| `TestFencing` | A zombie consumer's apply is rolled back together with its ack |
| `TestOutOfOrderCommitNotLost` | Concurrent producers committing out of id order lose nothing |
| `TestPoisonGoesToDLQ`, `TestRetryIsHeadOnly` | Poison messages are isolated and dead-lettered; healthy ones never are |
| `TestStaleResultDiscarded` | An LLM answer for edited text is never attached (I7) |
| `TestUnansweredItemFailsAfterMaxAttempts` | Skipped items cost at most MaxAttempts calls |
| Budget, cache, single-flight tests | Spend stops at the budget and resumes when it is raised; duplicate texts cost one call |

All suites pass under `go test -race`.

## 4. End-to-end demo (real HTTP API)

`make demo` sends 200 signed Slack events (plus a duplicate redelivery, an edit and a delete),
201 JSON events (including one versioned update) and a 200-row CSV import. Measured outcome:
- All 599 live records were classified and projected within ~2 s.
- The duplicate had no effect, the edit won by version, and the delete left a tombstone.
- `tributary reconcile` reported `live_pg=599 live_ch=599 … divergent=0`.

## 5. Classification quality

Banking77 (PolyAI, CC-BY-4.0): 77 intents, official split (train 10,003 / test 3,080).
Raw report: `results/eval_banking77_baseline.json`.

| provider | trained on | test items | accuracy | macro-F1 [95% CI] | $ / 1k items |
|---|---|---|---|---|---|
| TF-IDF + nearest centroid (offline baseline) | train split (supervised) | 3,080 (all) | 0.795 | 0.796 [0.779, 0.809] | $0 |
| Claude Haiku 5.5 (zero-shot, label names only) | nothing | 500 (stratified) | not run yet | | |

The baseline mixes up near-duplicate intents: `why_verify_identity`→`verify_my_identity` (14),
`exchange_via_app`→`exchange_charge` (12), `virtual_card_not_working`→`get_disposable_virtual_card` (11).
The Claude row needs credentials (`ant auth login` or `ANTHROPIC_API_KEY`) and is a billed run.
Synthetic data is used only as a harness smoke test.
