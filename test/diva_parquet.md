# Persistent Diva++ indexes on ClickBench Parquet

Use a persistent index for repeated, selective URL queries on files with many
overlapping row-group ranges. If you control the layout, sorting by URL gave
the fastest queries here. Keep DuckDB's native range scan as the default.

On the source-order rewrite, the median narrow query took 113.9 ms with
DuckDB and 58.1 ms with Diva++. The median dropped from 116 groups to 38,
and HTTP bodies fell from 28.8 MB to 12.4 MB. The index cost 2.22 s to
build. Dividing build time by the 55.8 ms median saving gives a rough
break-even of **40 similar local queries**. That estimate excludes the
cost of rewriting the Parquet file and assumes stable query times.

The two original files tell a different story. Diva++ skipped two of five
groups at the median for narrow queries but added 13.6 ms of index lookup
and SQL preparation. Only the misses sped up. On sorted files, native
pruning already reached one group for narrow queries. With the same target
row-group size as the source-order rewrite, the native median was 3.4 ms.
Sorting time was outside this experiment.

## Build and storage

MB means decimal megabytes. Filter size sums the serialized BLOBs before
DuckDB storage compression. Database size includes the checkpointed catalog,
file identities, schema, bounds and filters. Build time includes reading
the key, constructing the whole index and checkpointing once per layout.

| Layout | Groups | Parquet MB | Filter MB | Database MB | Build s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original | 5 | 297.41 | 2.47 | 2.37 | 2.02 |
| Source order | 122 | 34.64 | 3.23 | 2.63 | 2.22 |
| Sorted | 123 | 28.60 | 2.56 | 2.63 | 1.72 |
| Sorted small | 977 | 32.59 | 3.25 | 4.21 | 2.34 |

## Query results

Each cell lists **native / stored min-max / stored min-max plus Diva++**.
All three perform the exact inclusive range check. Native uses DuckDB's
ordinary Parquet predicate pushdown. The other two also restrict scans to
candidate row-group IDs. This is a single-interval query. DuckDB's dynamic
prefix range filter applies to the [separate join experiment](parquet_prf.md).

| Layout | Range | Local ms | HTTP ms | Groups read | HTTP MB |
| --- | --- | ---: | ---: | ---: | ---: |
| Original | miss | 64.3 / 67.6 / 55.7 | 73.9 / 74.4 / 67.9 | 5 / 5 / 3 | 59.3 / 59.3 / 38.4 |
| Original | narrow | 64.9 / 67.1 / 70.8 | 73.0 / 73.4 / 79.0 | 5 / 5 / 3 | 59.3 / 59.3 / 52.2 |
| Original | wide | 68.6 / 67.1 / 75.4 | 77.8 / 77.7 / 88.6 | 5 / 5 / 4 | 61.0 / 61.0 / 54.1 |
| Source order | miss | 109.2 / 112.9 / 56.8 | 105.5 / 107.3 / 53.8 | 116 / 116 / 37 | 28.8 / 28.8 / 11.8 |
| Source order | narrow | 113.9 / 116.0 / 58.1 | 105.5 / 109.3 / 57.3 | 116 / 116 / 38 | 28.8 / 28.8 / 12.4 |
| Source order | wide | 110.9 / 116.7 / 86.2 | 115.2 / 117.1 / 86.3 | 116 / 116 / 65 | 29.4 / 29.4 / 21.0 |
| Sorted | miss | 3.2 / 4.2 / 5.7 | 5.6 / 5.7 / 8.2 | 1 / 1 / 1 | 0.5 / 0.5 / 0.5 |
| Sorted | narrow | 3.4 / 4.4 / 5.7 | 5.6 / 7.7 / 9.8 | 1 / 1 / 1 | 0.5 / 0.5 / 0.5 |
| Sorted | wide | 4.1 / 5.2 / 6.7 | 10.8 / 12.6 / 17.0 | 2 / 2 / 2 | 0.7 / 0.7 / 0.7 |
| Sorted small | miss | 10.6 / 12.7 / 15.8 | 22.9 / 28.2 / 32.0 | 1 / 1 / 1 | 0.6 / 0.6 / 0.6 |
| Sorted small | narrow | 10.7 / 13.0 / 16.0 | 26.3 / 28.1 / 34.1 | 1 / 1 / 1 | 0.6 / 0.6 / 0.6 |
| Sorted small | wide | 13.0 / 17.1 / 20.3 | 27.7 / 33.6 / 37.9 | 6 / 6 / 6 | 1.0 / 1.0 / 1.0 |

## Method and limits

- The [ClickBench files](https://datasets.clickhouse.com/hits_compatible/athena_partitioned/)
  are `hits_0.parquet` and `hits_1.parquet`. The benchmark verifies their
  SHA-256 digests. Together they contain two million rows with 693,261
  distinct non-null binary URLs. Original preserves both files unchanged.
- The three rewrites keep URL and UserID, all rows and duplicates. They use
  Zstandard compression. Source order and Sorted both request 16,384 rows per
  group. Sorted small requests 2,048. Both sorted versions order by URL and
  UserID. DuckDB produced slightly different group counts at the same target.
- The benchmark builds a precision-24 Diva++ filter per group, closes the
  database, reopens it and checks each method against direct scans using
  counts and sums of UserID as HUGEINT. All 1,080 timed executions and 360
  profiling executions agreed across layouts and transports.
- Five starting ranks at 10%, 30%, 50%, 70% and 90% of distinct URLs define
  three workloads. Narrow spans five consecutive distinct URLs. Wide spans
  6,932. Miss appends bytes 0x00 and 0x01 to the same URL for its endpoints
  and verifies zero matches. These are deliberately close misses. Five ranks
  sample a small part of the possible distribution.
- Times are medians of 15 observations per cell and method, three shuffled
  repetitions per rank. They include file checks, metadata lookup, SQL
  generation, query execution and result retrieval. Row-group counts are
  medians from a separate profiled warm-up at each rank. HTTP MB counts GET
  response bodies. Each metric has its own median.
- Single thread, DuckDB 2.0.0 (d54cbbe3df), macOS 15.6.1 arm64. DuckDB's
  external file and Parquet metadata caches were disabled. OS and index
  pages could be warm. A loopback HTTP server served the same files with
  range requests. The index and file checks remained local. WAN latency,
  remote object version checks and large numbers of files remain untested.
- The [helper](../scripts/diva_parquet.py) is explicit Python query planning.
  File validation costs one stat per indexed file. Different masks can
  require multiple UNION ALL branches. Keep files and the index stable
  throughout planning and execution. See [usage](../docs/README.md#persistent-parquet-row-group-indexes).

## Reproduce

Run from the repository root with a matching release extension and DuckDB
httpfs available. The test loader accepts a development version label only
when it matches the runtime source ID. Supply `--data-dir` to reuse the
two original files or omit it to download into temporary storage.

```sh
make release
uv run --no-project --with duckdb==2.0.1 --python 3.13 python -B test/test_diva_parquet.py
uv run --no-project --with duckdb==2.0.1 --python 3.13 python -B test/benchmark_diva_index.py \
  --output /tmp/diva_parquet_index.json
```

[Per-query measurements and input checksums](results/diva_parquet_index_2026_12_19.json)
