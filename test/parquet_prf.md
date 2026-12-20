# Diva++ and DuckDB prefix range filters on real Parquet files

**Use the exact SQL bounds check first for these small manifests.** With
clustered keys on sorted URLs, Diva++ at precision 24 also reduced reads
substantially compared with DuckDB's native prefix range filter (PRF).
Neither technique saved reads on the two original files. Avoid assuming
that the same effect will hold when the data is scattered or when the
manifest has to be built during the query.

## Results

Medians of five runs, including selection and the final exact hash join.
HTTP uses a loopback server. MB denotes decimal megabytes of response
bodies. Requests include both HEAD and GET. The Groups column reports the number of Parquet
row groups scanned. Only the sorted layouts have one group
per file.

| Layout and build keys | Method | Groups | HEAD + GET | MB | HTTP ms | Local ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Original URLs, 512 clustered | No pushdown | 5 | 2 + 37 | 61.35 | 98.4 | 149.1 |
| Original URLs, 512 clustered | Native PRF | 5 | 2 + 37 | 61.35 | 96.1 | 151.0 |
| Original URLs, 512 clustered | PRF on manifest | 5 | 2 + 37 | 61.35 | 97.5 | 133.8 |
| Original URLs, 512 clustered | Diva++ 16 | 5 | 2 + 37 | 61.35 | 100.0 | 154.3 |
| Original URLs, 512 clustered | Diva++ 24 | 5 | 2 + 37 | 61.35 | 101.8 | 145.1 |
| Original URLs, 512 clustered | Exact bounds | 5 | 2 + 37 | 61.35 | 98.5 | 158.1 |
| Sorted URLs, 512 clustered | No pushdown | 32 | 32 + 64 | 27.57 | 128.7 | 131.0 |
| Sorted URLs, 512 clustered | Native PRF | 32 | 32 + 64 | 27.57 | 113.8 | 135.8 |
| Sorted URLs, 512 clustered | PRF on manifest | 32 | 32 + 64 | 27.57 | 109.1 | 123.8 |
| Sorted URLs, 512 clustered | Diva++ 16 | 14 | 14 + 28 | 17.54 | 80.6 | 93.6 |
| Sorted URLs, 512 clustered | Diva++ 24 | 6 | 6 + 12 | 9.33 | 50.9 | 51.7 |
| Sorted URLs, 512 clustered | Exact bounds | 4 | 4 + 8 | 5.50 | 33.1 | 30.5 |
| Sorted URLs, 16,384 clustered | No pushdown | 32 | 32 + 64 | 27.57 | 117.9 | 105.5 |
| Sorted URLs, 16,384 clustered | Native PRF | 32 | 32 + 64 | 27.57 | 119.7 | 109.3 |
| Sorted URLs, 16,384 clustered | PRF on manifest | 32 | 32 + 64 | 27.57 | 119.6 | 111.3 |
| Sorted URLs, 16,384 clustered | Diva++ 16 | 4 | 4 + 8 | 5.50 | 56.2 | 53.5 |
| Sorted URLs, 16,384 clustered | Diva++ 24 | 4 | 4 + 8 | 5.50 | 56.3 | 51.5 |
| Sorted URLs, 16,384 clustered | Exact bounds | 4 | 4 + 8 | 5.50 | 35.2 | 30.8 |
| Sorted URLs, 512 spread | No pushdown | 32 | 32 + 64 | 27.57 | 163.8 | 97.6 |
| Sorted URLs, 512 spread | Native PRF | 32 | 32 + 64 | 27.57 | 142.5 | 99.0 |
| Sorted URLs, 512 spread | PRF on manifest | 32 | 32 + 64 | 27.57 | 169.1 | 95.9 |
| Sorted URLs, 512 spread | Diva++ 16 | 32 | 32 + 64 | 27.57 | 194.5 | 99.6 |
| Sorted URLs, 512 spread | Diva++ 24 | 32 | 32 + 64 | 27.57 | 130.4 | 99.8 |
| Sorted URLs, 512 spread | Exact bounds | 32 | 32 + 64 | 27.57 | 177.0 | 99.9 |
| Sorted titles, 512 clustered | No pushdown | 32 | 32 + 64 | 11.80 | 49.1 | 39.0 |
| Sorted titles, 512 clustered | Native PRF | 12 | 32 + 44 | 4.83 | 29.3 | 19.2 |
| Sorted titles, 512 clustered | PRF on manifest | 12 | 12 + 24 | 4.50 | 26.3 | 20.0 |
| Sorted titles, 512 clustered | Diva++ 16 | 8 | 8 + 16 | 3.96 | 26.5 | 20.8 |
| Sorted titles, 512 clustered | Diva++ 24 | 5 | 5 + 10 | 2.32 | 19.2 | 14.0 |
| Sorted titles, 512 clustered | Exact bounds | 4 | 4 + 8 | 1.88 | 16.5 | 11.5 |

**What explains the difference?** All 512 clustered URLs share DuckDB's
four-byte prefix. Even given full file bounds in advance, the direct
PRF control kept 32 of 32 files. Diva++ at precision 24 kept six. Compared
with the native join, this reduced HTTP requests from 96 to 18 and payload
bytes by 66%. The exact interval check kept four files. For 16,384 keys
both Diva++ precisions reached four files, but constructing and applying
Diva++ took about 27–28 ms vs 7 ms for the exact selection. The exact
method can use the actual build keys, which are available here.

On the title control the native optimizer skipped 20 of 32 groups. Direct
PRF selected the same 12 groups before opening files, saving 20 HEADs and
20 footer GETs. This distinguishes manifest savings from gains due to
filter precision. On spread URL keys even the exact strategy retained all
32 files. HTTP timings varied substantially in that scenario, so the
different medians there are weak evidence of any speed advantage.

All 300 executions agreed with the unfiltered join within each workload
on count and UserID sum. The clustered URL query produced 597 matches
on both physical layouts. The large URL, spread URL and title workloads
returned 29,836, 1,984 and 2,749 matches respectively. The profiler
reported a PRF on every native scan. All 150 HTTP byte counts agreed
with the profiler, and request counts and scan group counts were stable
over repetitions.

For a small catalog the exact file selection is simple. In this example
`needles` contains the join keys and `ranges` contains each file's full,
binary-ordered bounds. Feed the resulting paths to the exact join.

```sql
SELECT file
FROM ranges
WHERE EXISTS (SELECT 1 FROM needles WHERE k BETWEEN lo AND hi);
```

## What the comparison measures

The question is whether a filter on **join build keys** can eliminate
Parquet reads before the exact equality join. Each run joins two million
web events to a distinct set of URL or title keys. Results are in
[the trial data and medians](results/parquet_prf_2026_12_19.json).
The comparison uses the experimental static Diva++ implementation in
this checkout. It does not change DuckDB's optimizer.

### Source and layouts

The [ClickBench dataset](https://github.com/ClickHouse/ClickBench) supplies
[shard 0](https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet)
and [shard 1](https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_1.parquet).
The driver verifies SHA-256 before reading either file. This is a custom
workload on a subset of the data, outside the official ClickBench suite.

- **Original** uses the two downloads untouched, totaling five row groups.
- **URLs** and **titles** each project one original binary key column and
  UserID, sort by key and UserID, and write 32 Zstd Parquet files, each
  with 62,500 rows and one row group. All values and duplicates are kept.
  Compare strategies within each layout. Rewriting changes file count,
  compressed size and column placement as well as clustering.

The clustered workloads select four contiguous runs at the 10th, 30th,
70th and 90th percentiles of sorted distinct keys. The 512-key version
takes 128 per run. The larger URL version takes 4,096 per run. The spread
workload picks 512 distinct URLs in hash order. All selected URLs start
with the four bytes `http`, so DuckDB's four-byte prefix cannot separate
them. The title control picks 512 strings starting with byte D0 or D1,
which keeps the prefix span inside the native join filter threshold and
allows the bitmap to discriminate. These are deliberately chosen query
distributions over real values. They do not represent production traffic.

### Strategies

| Name in JSON | Candidate selection before the exact join |
| --- | --- |
| plain | All files with join filter pushdown disabled. Correctness baseline. |
| native | All files with DuckDB's default optimizer. Every timed plan must contain `IN PRF(` in the Parquet scan's dynamic filters. |
| prf | Call DuckDB's native C++ `PrefixRangeFilter` on full file bounds before opening files. |
| diva16, diva24 | Build `diva_filter(k, precision, 'diva++')` and test each file's full min/max with `diva_filter_may_contain_range`. |
| exact | Use SQL `EXISTS` to check whether any build key falls between each file's full min/max. This is exact for interval overlap. A retained file can still contain zero matches. |

The three manifest approaches use the same local in-memory file bounds.
They disable join filter pushdown during the final scan to isolate selection.
The direct PRF call uses DuckDB's bitmap, build state, merge and range
lookup with the same 2^26 bit ceiling used for these spans by
[DuckDB's hash join](https://github.com/duckdb/duckdb/blob/d54cbbe3df17e8e5ce68312f483b4155836112aa/src/execution/operator/join/physical_hash_join.cpp#L1912-L1932).
It is a separate control for the benefit of consulting a manifest before
reading footers. The native optimizer can also filter individual rows.

### Timing and verification

The driver computes the full bounds once by scanning each layout.
The measured path assumes this metadata is available, as it might be in
a catalog. It excludes that initial scan, file rewriting, downloading, loading
extensions and preparing the two in-memory input tables. For a one-off
query without a manifest, acquiring full bounds can eliminate any savings.
Diva++ is rebuilt for each trial. No persistent per-row-group Diva++ index
is used.

Each trial starts a fresh process with one DuckDB thread and the external
file and Parquet metadata caches disabled. Setup time includes filter
construction for the manifest methods, file selection and SQL assembly.
Total time adds the exact joined query including planning and profiling.
Native filter construction occurs during that joined query. Every method
must agree on count and the 128-bit sum of matching UserIDs. The driver
shuffles method order within each repetition with a fixed seed.

HTTP trials serve only the temporary Parquet files over IPv4 loopback.
GET response payload bytes and HEAD/GET counts come from the server.
They exclude headers and protocol overhead. Local runs use file paths.
The OS cache was not flushed. No network delay was added. These
measurements do not predict S3 latency, pricing or concurrency.

### Reproduce

Run from the root with Python 3.11+, curl, clang++, a release CLI and
shared DuckDB library, and the local loadable bitfilters extension.
HTTP additionally requires a compatible httpfs installation. The recorded
Apple M3 run used DuckDB commit d54cbbe3df (the v2.0.0 tag) and official
v2.0.0 httpfs. The CLI reports a development version, so the runner
temporarily permits the metadata label mismatch for this specific commit
during httpfs loading. Each invocation downloads about 297 MB into a
temporary directory and cleans it up on exit.

```sh
python3 test/benchmark_parquet_prf.py --transport both --repeats 5 \
    --output /tmp/parquet_prf.json
```

Use `--transport local` for filesystem measurements alone. The
[driver](benchmark_parquet_prf.py) and [native runner](benchmark_parquet_prf.cpp)
are standalone benchmark tools.
