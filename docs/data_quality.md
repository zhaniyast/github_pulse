# GH Archive data quality (2026)

GH Archive is incomplete in 2026. We use Jul 1 – Oct 6, 2026 for trend analysis and keep Oct 7 – Nov 30 only for data volume and the benchmark.

## Push, create and delete events disappear after Oct 6

From Oct 7, `PushEvent`, `CreateEvent` and `DeleteEvent` start to disappear; from Oct 27 there are none. Other event types stay at normal volumes, so this is a gap in the source, not a drop in GitHub activity.

![Events per day, Sep 20 – Nov 30, 2026](figures/events_per_day_drop_en.png)

| Event type | Oct 1, 12:00 UTC | Nov 10, 12:00 UTC |
| --- | --- | --- |
| PushEvent | 70,908 | 0 |
| CreateEvent | 11,872 | 0 |
| DeleteEvent | 3,348 | 0 |
| PullRequestEvent | 2,608 | 1,623 |
| IssuesEvent | 888 | 603 |
| IssueCommentEvent | 1,042 | 455 |
| PullRequestReviewEvent | 660 | 431 |
| WatchEvent (stars) | 356 | 272 |
| ReleaseEvent | 213 | 277 |

## Gaps inside the analysis window

Days that normally hold about 330 thousand events (00:00 + 12:00 UTC) dropped sharply:

| Days (2026) | Events per day |
| --- | --- |
| Aug 19–21 | 22–57 thousand |
| Aug 28–31 | 60–105 thousand |
| Sep 2–3 | 3.7–4.7 thousand |
| Sep 4–13 | 90–200 thousand (files 2–4× larger than usual) |

These gaps hit all repositories on the same days: rankings suffer less than absolute counts, but growth metrics spanning these days are distorted.

## Decision

- Analysis window: Jul 1 – Oct 6, 2026 (98 days), all event types.
- Using the whole period without push events was rejected: contributor metrics come from `PushEvent`.

## External confirmation

- [Google Open Source Blog, Sep 2026](https://opensource.googleblog.com/2026/09/how-much-should-you-trust-your-oss-data.html): GH Archive about 50% complete since 2025.
- [OSSInsight](https://ossinsight.io/data): event data after May 24, 2025 marked incomplete.

## How to check

```sql
SELECT to_date(created_at) AS day, type, count(*) AS events
FROM lake.gh.events GROUP BY 1, 2 ORDER BY 1, 2;
```
