# Exercise 8: The crash report, live

> ⟨…⟩ = fill in from your own `check_all` output and the three Spark UI screenshots.

## 1. Decision: architecture B (alert early, correct later)

**The example (watermark 5 s, append)** serves the on-call engineer: an interval is written once, about 7 s
after it ends. It fails the operations team: 5 % of the records are late by up to 30 s. Anything more than 5 s
behind the watermark is dropped, and an interval written in append mode is never corrected, so counts are
missing or too low.

**Options:**

| | on-call (p95 ≤ 20 s) | operations (≥ 99 % correct) | cost |
|---|---|---|---|
| A: wait 30 s, append | ✗ every alert ≥ 30 s after the interval | ✓ | the on-call engineer waits |
| **B: wait 30 s, update** | **✓ paged at the 3rd crash** | **✓ the latest version is final** | **every reader must handle several messages per key** |
| C: Lambda (fast stream + batch from the lake) | ✓ | ✓ | two code paths and two systems; alerts and report can disagree; the report is only as fresh as the last batch |

**Decision: B.** One query and one topic serve both teams. Nobody has to wait for the slowest record:
- the on-call engineer gets a message as soon as a user's 3rd crash is processed (often before the interval is over);
- the operations team gets every change until the interval closes, 30 s after its end.

**What it costs:**
- `crash_alerts` is a **changelog**, not a list of final alerts. The same key (interval + user) can appear
  several times: as an *update* (a new count) or as a *repeat* (the same micro-batch written again after a crash).
- **Every reader must handle that:** the pager keeps the *first* message per key, the operations view the
  *latest* (or the topic is made log-compacted on the key). A reader that counts messages, or reacts to each one,
  over-counts.
- **Alerts and report can disagree on the count:** the page says 3 crashes, the final row says 4. They do not
  disagree on *whether* there was a problem: counts only go up, so every row in the final report was paged once.
- Spark keeps more state: every (interval, user) count stays open for 30 s after the interval ends, instead of 5 s.
- The report is **provisional** until the watermark passes an interval (about 30 s after its end): before that,
  the operations team can see a count that will still go up.
- The on-call p95 is set by how late the data is (see 2), so its margin to 20 s is not under our control.

## 2. The query in Spark

```python
LATE_WAIT = "30 seconds"

def start_query():
    records = read_stream().withWatermark("event_time", LATE_WAIT)
    return write_alerts(crash_report(records), mode="update")
```

- **Micro-batches:** each one reads the new offsets of `logs`, updates the counts and writes the changed rows
  that have more than 2 crashes to `crash_alerts`. A micro-batch takes ⟨x⟩ s (*Batch Duration*, `ui-delay.png`),
  and the next starts as soon as it is done.
- **State:** one count per (10 s interval, user) that had a severe crash, kept in the state store and saved with
  the checkpoint. *Total State Rows* ⟨≈ y⟩ (`ui-state.png`): the intervals of the last ~40 s (30 s waiting + the
  10 s interval), compared with ⟨z⟩ in the example with 5 s.
- **Watermark:** the maximum event time seen so far minus 30 s. Spark computes it at the end of a micro-batch
  and uses it in the next one. A count is dropped once the watermark has passed its interval's end; a record
  older than the watermark is dropped (*Late Rows Dropped By Watermark* ⟨≈ 0⟩). The *Global Watermark Gap* is
  ⟨≈ 30 s, flat⟩: the 30 s we wait.
  (Detail: Spark pushes the crash filter below the watermark, so only severe-crash records move it. With
  ~100 of them per second that makes no difference here.)
- **Why the alert delay is ⟨p50 …, p95 …⟩:** in update mode the delay does *not* depend on the watermark. A row
  is written in the micro-batch that processes its 3rd crash. So the delay is about one micro-batch after the
  3rd crash arrives, and often *negative* (before the interval ends). The slow tail comes from the data, not
  from Spark: when the crash that makes a problem (usually the 3rd) is itself a late record, the page can only
  go out when that record arrives, up to 30 s late. That tail is what sets the p95 (⟨your p95⟩), so the margin
  to the 20 s limit depends on how late the phones send. If records came later than now, B's p95 would
  grow, and no watermark setting could fix it. In the example (append), the delay is the watermark (5 s) plus
  one micro-batch, so about 7 s.
- **What the query keeps and loses:** it keeps every count until 30 s after its interval. It loses only records
  more than 30 s late, and the feed sends none, so the report is correct (⟨% correct⟩).
- **Restart (`ui-runs.png`):** both runs have the same **ID** (the query's identity, stored in the checkpoint)
  but a different **Run ID** (each start). The restart reused the whole checkpoint:
  - the *offsets log*: which offsets each micro-batch read; it is written **before** the batch runs;
  - the *commits log*: which micro-batches finished;
  - the *state store*: the open counts;
  - the watermark.

  The crash came after the micro-batch was written to Kafka but before its commit was noted. So the restarted run
  found an offsets entry without a commit and ran **the same micro-batch again**, with the same offsets and the
  same state, which wrote the same alerts a second time: the *repeats*.
- **Exercise 7:** the checkpoint behaves like Exercise 7's **architecture A (state file)**: write the data first,
  then save the position in a separate step. A crash in between repeats the last run. This is at-least-once:
  nothing is lost, but there can be duplicates. It is *not* architecture B (staging + one atomic rename):
  the write to Kafka and the checkpoint entry cannot become visible in one step. The duplicates are harmless
  here only because each alert carries a key (interval + user) and a repeat is identical, so readers can
  deduplicate it.

## 3. The pager

- **It ignored ⟨n⟩ updates and ⟨m⟩ repeats** (⟨messages⟩ messages → ⟨pages⟩ pages).
- **Updates** come from update mode: every late or additional crash of a problem changes its count, so the row
  is written again with the new count.
- **Repeats** come from the restart: the micro-batch that was written but not committed is written again (see 2).
- **Without the `if`**, the on-call engineer would get a new page for every message: once per count
  (3, 4, 5, …) and once more for every repeat after a crash. That is several pages for one problem, which
  trains people to ignore the pager. The `if` makes the pager *idempotent*: one page per key.

## 4. Output of `check_all`

```
⟨paste the full output of check_all(start_query, pager, ops_view) here⟩
```

Screenshots: `ui-runs.png`, `ui-delay.png`, `ui-state.png` (in this folder).
