# Exercise 8: The crash report, live

## 1. Decision

I chose architecture B: one stream with a 30 s watermark and output mode `update`.

The example (5 s watermark, append) was fast enough for the on-call engineer (p95 8.0 s), but only 88.1 % of
the report was correct, because crashes that arrived more than 5 s late were dropped. Architecture A (30 s
watermark, append) would fix the report, but every alert would come at least 30 s after the interval ends,
which is too slow for the 20 s limit. C would also work, but it needs a second system (the lake and a batch
job), and the alerts and the report would be two separate computations that can disagree.

In B, a row is written as soon as a user has 3 crashes in an interval, so the on-call engineer gets it early.
The 30 s watermark only decides how long Spark keeps the counts, so late crashes still update them.

What it costs:
- `crash_alerts` can contain several messages for the same problem: updates (new count) and repeats (after a
  restart). The pager has to take the first message per key, the operations team the last one.
- The count in the page can be lower than the final count (e.g. paged with 3, final 4).
- A count is only final 30 s after its interval ends, and Spark has to keep more state than with 5 s.
- The p95 (17.3 s) is close to the limit. It depends on how late the data arrives, not on Spark.

## 2. My query in Spark

```python
LATE_WAIT = "30 seconds"

def start_query():
    records = read_stream().withWatermark("event_time", LATE_WAIT)
    return write_alerts(crash_report(records), mode="update")
```

Spark runs the query in micro-batches of about 1 s (`ui-delay.png`). Each batch reads the new records,
updates the count per (interval, user) and writes the changed rows with more than 2 crashes to Kafka.

**Alert delay:** p50 −0.8 s, p95 17.3 s. Most problems are paged before the interval is even over, because
the alert goes out at the 3rd crash. The slow ones are problems where the 3rd crash was a late record: the
alert can only be sent when that record arrives. The watermark gap is about 31 s (30 s + one batch), but in
update mode it doesn't delay the alerts.

**State (`ui-state.png`):** Spark keeps about 2,000–2,600 rows: a count for every user with a severe crash in
each open interval. About 600 rows are removed every 10 s, when the watermark passes an interval. That is
when its count is final. 0 late rows were dropped, so nothing was lost and the report was 100 % correct.

**Restart (`ui-runs.png`):** both runs have the same ID (`fc64f33f-…`) but different Run IDs. The ID comes from
the checkpoint, so it's the same query, just a new run. The failed run stopped at batch 39. The new run
continued from batch 39 instead of starting from scratch, using the offsets, the state and the watermark from
the checkpoint. Batch 39 had already been written to Kafka but not marked as done, so it was written a second
time. That's where the repeats come from.

This works like architecture A (state file) of Exercise 7: first write the data, then save the position. If
it crashes in between, the last batch is written again (at-least-once). Here that's not a problem, because a
repeated alert has the same key and the same count.

## 3. The pager

The pager ignored 199 of 848 messages: 176 updates (a late crash changed the count) and 23 repeats (the
batch written again after the restart). That left 649 pages for 649 problems.

Without the `if`, the on-call engineer would get a new page for every message, so several pages for the same
problem.

## 4. Output of `check_all`

```
    1 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   45 s  the query stopped right after writing alerts (simulated crash)
   46 s  query restarted from its checkpoint
  131 s  260,000 records written (13,015 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,015 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 649 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 -0.8 s · p95 17.3 s       MET
    (negative: paged before the interval was over)
  problems paged                                        649 of 649 (100.0 %)
  messages in crash_alerts → pages                      848 → 649
    ignored: repeats (written again after the restart)  23
    ignored: updates (a new count, same problem)        176

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             649 of 649 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 17.3 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```

## Screenshots

![runs](ui-runs.png)

![delay](ui-delay.png)

![state](ui-state.png)
