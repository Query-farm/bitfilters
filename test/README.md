# Testing this extension
This directory contains all the tests for this extension. The `sql` directory holds tests that are written as [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro.html). DuckDB aims to have most its tests in this format as SQL statements, so for the bitfilters extension, this should probably be the goal too.

The root makefile contains targets to build and run all of these tests. To run the SQLLogicTests:
```bash
make test
```
or
```bash
make test_debug
```

`sql/duplicate_sampling.test` checks that periodic keys and consecutive runs
of duplicates produce filters as compact as explicit `DISTINCT`, for both
fingerprint widths of XOR and Binary Fuse. It also checks membership, unique
inputs around the sampling threshold, and repeated window finalization.

Duplicate detection hashes sample positions, sorts and deduplicates those
positions, then checks the sampled keys for repetition. The sample uses a
bounded 32 KiB buffer. Sampling remains a heuristic; detected duplicates use
the existing full-input sort/unique path, which can cost build time and
workspace in exchange for a smaller stored filter. Input collection and BLOB
formats are unchanged.

`sql/diva_filter.test` covers the experimental range filter's inclusive bounds,
NULLs, duplicates, every integer width, temporal types, binary strings,
multiple groups, prepared probes, mixed filter types and malformed headers.
`sql/diva_memory.test` covers grouped spilling, allocation failure cleanup and
reuse of the connection after an out-of-memory exception.

`sql/diva_plus.test` covers the three modes, a v1 fixture, mixed payloads,
group-specific models, prefix and binary keys, trie refinement and malformed
tables. The independent core test checks 720,000 intervals against an exact
sorted-key oracle, checks every stored key, and mutates or truncates 120,000
payloads across all three modes. To
run it with address and undefined-behavior sanitizers after a release build:

```sh
clang++ -std=c++17 -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer \
  -I src/include -I duckdb/src/include \
  test/diva_core_test.cpp src/bitfilters_diva.cpp \
  -L build/release/src -lduckdb -Wl,-rpath,"$PWD/build/release/src" \
  -o /tmp/bitfilters-diva-core-test
/tmp/bitfilters-diva-core-test
```

Reproduce the SQL comparison with min/max using:

```sh
python3 test/benchmark_diva.py
python3 test/benchmark_diva.py --precision 16
python3 test/benchmark_diva.py --precision 16 --mode raw
```

The script uses the built CLI and extension, a temporary database, one thread
and a 256 MB memory limit. It probes all members and reports the mode, table
and trie counts, query times, serialized size, empty-range
rejection and DuckDB's buffer/spill peaks as JSON. Use `--help` to change input
size, probe count, precision or build paths. It opts out of extension telemetry.

For the optional core-only Grafite comparison, use an external Grafite checkout
with its `lib/sux` submodule initialized. Its GPL code is used only by this
separate benchmark, not linked into the extension:

```sh
# Set this to an existing checkout, e.g. commit 6838e9c6f757b300c410e79bc9c608ece2c5f23f.
grafite_dir=/path/to/grafite
clang++ -std=c++17 -O3 -DSUCCINCT_LIB_SUX \
  -I src/include -I duckdb/src/include \
  -I "$grafite_dir/include" -I "$grafite_dir/lib/sux" \
  test/benchmark_range_filters.cpp src/bitfilters_diva.cpp \
  -L build/release/src -lduckdb -Wl,-rpath,"$PWD/build/release/src" \
  -o /tmp/bitfilters-range-benchmark
/tmp/bitfilters-range-benchmark
```

This comparison starts with sorted input and excludes SQL overhead and sorting.
Both filters are also checked for point false negatives on all one million
keys. Run several trials for performance comparisons and randomized Grafite
results. Neither benchmark establishes performance for other distributions.

## Diva++ and ZOR experiments (2026-12-19)

See the [license review, results and reproduction instructions](filter_research.md) for the standalone string encoding, trie cost and static membership experiments.

## Parquet join pruning with Diva++ and DuckDB PRF

See the [ClickBench comparison](parquet_prf.md) for local and HTTP measurements,
the native optimizer and direct PRF controls, exact checks and reproduction commands.

## Persistent Diva++ Parquet indexes

See the [row-group benchmark](diva_parquet.md) for index build and storage
costs, exact range scans, local and HTTP results, and integration tests.
