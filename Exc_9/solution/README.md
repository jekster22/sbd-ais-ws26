# Exercise 9: The dashboard, on demand

## 1. My design

In the example, neither panel scaled. The crash report scanned about 2 million values just to find a few
thousand severe crashes, and the error rate read and counted every record. In my example run that failed Fast and
Scales: the crash report needed 1,583 ms even alone, and with the 50 screens the queries piled up (79 of 81
crash-report answers failed or took over 5 s), so the load was stopped after 8 s. Fresh, Correct and the new
questions were fine. So the two panels have different problems: the crash report is a search problem,
the error rate a counting problem.

I kept one table, `logs`, and moved the work of both panels to write time:

- **Crash report:** two columns are computed for every record when Pinot reads it: `interval_start` and
  `severe_crash`. An inverted index on `severe_crash` lets Pinot find the crash rows directly instead of
  running a regex over every `content`.
- **Error rate:** a star-tree index on `interval_start, status, severe_crash, user_id` stores the counts per
  group when a segment is sealed. There are only 3 statuses per interval, so millions of records become a few
  rows. The crash report can use the star-tree as well, because it only filters and groups on its columns.

```sql
-- crash report
SELECT interval_start, user_id, COUNT(*) AS crash_count FROM logs
WHERE severe_crash = 1 GROUP BY interval_start, user_id HAVING COUNT(*) > 2 LIMIT 100000

-- error rate
SELECT interval_start, status, COUNT(*) AS records FROM logs
GROUP BY interval_start, status LIMIT 100000
```

**Rejected alternative: A (only indexes).** An index helps to find rows, but it doesn't count them. A text
index would fix the crash report, but the error rate has no `WHERE`, so it would still read every record, and
with 10 refreshes per second it gets slower every time the log grows. I also didn't use a rollup table (C).
It would work for the error rate too, but it needs a second table that reads the topic again, while the
star-tree does the same job inside `logs`.

**What it costs:**
- `logs` still stores every raw record (needed for the new questions), plus two extra columns, the inverted
  index and a star-tree per sealed segment. The sealed segments grew from 406 MB in the example to 470 MB
  (for 2,240,000 rows instead of 2,120,000), so the extra structures cost roughly 10–15 % more disk.
- The newest (consuming) segments have no star-tree yet, so they are still read record by record. That is up
  to 4 × 100,000 records, which is why the panels still touch some records.
- The `severe_crash` rule is fixed at write time. For a new panel like "crashes of any severity" I'd have to
  add a new transform column (and change the star-tree). Records that were already read keep the old rule, so
  the table would have to be recreated and the topic read again from the start. Until then, the question can only be answered
  with a slow query on the raw records.

## 2. Inside Pinot

**Less work (`ui-stats.png`):** I took the screenshots with the error rate, because that's where the star-tree
does the work. In the Query Console it read 140,249 records (`numDocsScanned`) of 2,240,000 in the table, with 0
values scanned in the filter and 280,747 values read to count them, in 49 ms. The example's error rate reads every
record: 2,000,000 in `check_all`, and twice as many values to count them, so about 14 times more. The 140,249
are the few pre-added star-tree rows of the sealed segments plus the raw records of the 4 consuming segments
(`numConsumingSegmentsQueried` 4), which have no star-tree yet.

The crash report gained even more: in `check_all` it touched 10,272 records per query instead of 2,039,998
(about 200 times less), and it took 17 ms alone instead of 1,583 ms.

**Plan (`ui-plan.png`):** read from the bottom up: `FILTER_STARTREE_INDEX` finds the rows, `PROJECT` reads the
pre-added `count__*` column, and `GROUP_BY` only adds up those counts per `interval_start` and `status`. So the
counting was done when the segments were sealed, not now. `PLAN_START(numSegmentsForThisPlan:21)` shows that
21 of the 25 segments used this plan: the sealed ones. The 4 consuming segments are still read record by record.
The example has no star-tree, so it reads every record of every segment (a full scan).

**Where Pinot remembers its position (`ui-segment.png`):** every sealed segment stores the Kafka offsets it
holds (for `logs__0__0__…`: `segment.realtime.startOffset` 0, `segment.realtime.endOffset` 100000, 100,000 docs,
status `DONE`). There is no consumer group and
no separate state file: the position is part of the data. After a restart, Pinot continues after the last
sealed segment and reads the consuming part again. That is like architecture B of Exercise 7, where the
position comes from the lake itself and a run becomes visible in one step.

**Late records without a watermark:** Pinot computes the answer when a screen asks, over all records it has
so far. A late record is just one more row in its interval, so the next query counts it. Nothing has to be
finalized. The cost compared with Exercise 8: every refresh of every screen computes the panels again
(10 times per second), instead of once per micro-batch. And there is no moment when an interval is "done",
so nothing can be pushed as a final alert.

## 3. Output of `check_all`

```
tables logs created; Pinot reads the topic `logs` (2,120,000 records) into them
  ...   0 s  records read: logs: starting
  ...  16 s  records read: logs: 800,000
  ...  31 s  records read: logs: 1,843,284
  ... all of the topic read after 40 s
   41 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
   91 s  450 dashboard refreshes done; waiting for the last answers
  101 s  120,000 live records written (6,018 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (2,120,000 records before the check) into logs in 40 s;
           then 120,000 live records in 60 s, 6,018 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           140 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 12 ms · p95 21 ms             MET
    time per answer alone (one query, nothing else running) 17 ms
  error rate: time per answer, 50 screens refreshing        p50 8 ms · p95 14 ms              MET
    time per answer alone (one query, nothing else running) 7 ms

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   10,272                            MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           10,272
    values read to count them (aggregate)                   26,684
  error rate: records touched per query                     220,165                           MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           220,165
    values read to count them (aggregate)                   440,495

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.0 s · p95 0.1 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  140 of 140 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       8 ms                              MET
  which IP addresses caused the most vulnerability alerts?  811 ms                            MET

COST: what the tables store
  logs: rows                                                2,240,000
  logs: size of its sealed segments                         470 MB

RESULT: fast · scales · fresh · correct · new questions answered
```

## Screenshots

![stats](ui-stats.png)

![plan](ui-plan.png)

![segment](ui-segment.png)
