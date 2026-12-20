<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img alt="Query.Farm" src="https://query.farm/media-kit/logo/wordmark-light.svg" height="64">
    </picture>
  </a>
</p>

# Bitfilters Extension for DuckDB

[![DuckDB](https://img.shields.io/badge/DuckDB-extension-fdf1e0?logo=duckdb&logoColor=fff000)](https://query.farm/products/extensions/bitfilters/)
[![v2.0 build](https://github.com/Query-farm/bitfilters/actions/workflows/MainDistributionPipeline.yml/badge.svg?branch=v2.0)](https://github.com/Query-farm/bitfilters/actions/workflows/MainDistributionPipeline.yml?query=branch%3Av2.0)

Build and query probabilistic set-membership filters in DuckDB.

## Documentation

Full documentation, including installation, usage, the function reference, and cookbook examples, is available at:

**[https://query.farm/products/extensions/bitfilters/](https://query.farm/products/extensions/bitfilters/)**

## Experimental ordered range filters

Build a static Diva or Diva++ summary for each file or partition to skip
files that cannot match an exact scan.

```sql
CREATE TABLE partition_filters AS
SELECT partition_id, diva_filter(event_time, 12) AS filter
FROM events
GROUP BY partition_id;

SELECT partition_id
FROM partition_filters
WHERE diva_filter_may_contain_range(
    filter, TIMESTAMP '2026-11-01', TIMESTAMP '2026-11-02'
);
```

The interval includes both endpoints. A `false` result proves absence; a `true`
result needs an exact check against the underlying data. This API returns
candidate partitions; it does not automatically push filters into Parquet scans.
Rebuild the summary when its partition changes.

| Function | Purpose |
| --- | --- |
| `diva_filter(value [, precision [, mode]])` | Aggregate to an immutable BLOB. Precision is a constant from 4 through 24 (default 8). Mode defaults to auto. |
| `diva_filter_contains(filter, value)` | Approximate point membership. |
| `diva_filter_may_contain_range(filter, lower, upper)` | Approximate emptiness of an inclusive interval. |
| `diva_filter_info(filter)` | Type, distinct entry count, serialized size, precision, stored mode, code table count and refined run count. |
| `diva_filter_is_valid(filter)` | Structural validation of a serialized filter. |

Generic `bitfilter_contains`, `bitfilter_info`, and `bitfilter_is_valid` also
accept these BLOBs. Inspection reports `key_hash = 'ordered'`; values are not
hashed. `fingerprint_bits` reports the chosen infix remainder precision.
`expected_fpr` is NULL because this implementation provides no universal false
positive rate guarantee.

Supported values are signed and unsigned integers through 128 bits, DATE,
TIMESTAMP (including second, millisecond, nanosecond and timezone variants),
VARCHAR with binary ordering, and BLOB. Integer probes can use a different
integer width without narrowing or rounding. Other probes and bounds must use
the same type as construction; cast them explicitly when necessary. Strings
always use binary byte order; collated VARCHAR arguments are rejected.
Floating point, DECIMAL, UUID and nested values are not supported.

Construction ignores NULL values and removes duplicates; empty or all-NULL
input returns NULL. A NULL filter, value or bound produces NULL. Reversed
bounds produce false. Window frames are not supported; use grouped aggregates.
Constant filter expressions, including `getvariable(...)`, are captured once
at binding and opened once per execution thread, avoiding a large BLOB copy for
each probe chunk.

### Choosing a mode

The same probes work for every mode. Use a constant mode string as the
third argument. For path-like strings, start at precision 16 and measure
how often the filter can rule out empty ranges on your own workload.

| Mode | Build behavior |
| --- | --- |
| `'auto'` | Consider Diva++ for VARCHAR with at least 256 distinct values. Use it if the global alphabetic code saves more sample bits than its table costs. All other types use raw. |
| `'raw'` | Write the original Diva payload. Use this when an older build must read the filter. |
| `'diva++'` | Force the new payload on binary-ordered VARCHAR or BLOB, including small groups. |

```sql
CREATE TABLE path_filters AS
SELECT partition_id, diva_filter(path, 16, 'diva++') AS f
FROM (VALUES (1, '/logs/2026/01'), (1, '/logs/2026/03'),
             (2, '/logs/2027/01')) AS files(partition_id, path)
GROUP BY partition_id;

SELECT partition_id, diva_filter_info(f).mode AS stored_mode
FROM path_filters
WHERE diva_filter_may_contain_range(f, '/logs/2026/01', '/logs/2026/12');

SELECT partition_id FROM path_filters
WHERE diva_filter_contains(f, '/logs/2026/03');
```

`diva_filter_info(f).mode` is the actual stored mode, either `raw` or
`diva++`. `code_tables` counts the global and conditional codes.
`refined_runs` counts groups of equal truncated infixes represented with
compressed binary tries. Both counts are zero for raw. The generic
`bitfilter_info` schema stays unchanged. Its `format_version` describes the
outer bitfilters header. Embedded Diva payloads have their own versions
(1 for raw, 2 for Diva++). Older readers cannot open version 2.

### Persistent Parquet row-group indexes

The experimental [Python helper](../scripts/diva_parquet.py) keeps a Diva++
filter and exact bounds per row group in a dedicated DuckDB schema. Use DuckDB
2.0 with this build of bitfilters loaded. The example assumes a BLOB key and
a persistent connection named `con`.

```python
from scripts.diva_parquet import DivaParquetIndex

files = ["hits_0.parquet", "hits_1.parquet"]
DivaParquetIndex.create(con, "url_index", files, "URL", precision=24)

# Reopen on any connection to the same database with bitfilters loaded.
index = DivaParquetIndex(con, "url_index")
sql, args = index.scan_sql(b"http://a", b"http://b")
count = con.execute(f"SELECT count(*) FROM ({sql})", args).fetchone()[0]
```

Use `bytes` bounds for BLOB and `str` for binary VARCHAR. Both endpoints are
inclusive. The helper prunes by min/max, probes surviving filters, then
generates Parquet scans with constant `file_row_group_number` masks and an
exact `BETWEEN`. Pass `method="bounds"` to skip the Diva++ probe.
`index.candidates(lo, hi)` returns the possible groups by path. A value of
`None` selects all groups in that file.

Supply distinct, explicit local files with identical schemas. Paths are
resolved at build time. The helper checks file identity, size and timestamps
before planning each query. Keep files immutable through execution and run
the returned SQL immediately. These checks cannot detect every content
change or coordinate concurrent writers. Call `index.refresh()` after
replacing a file, or `index.refresh(files)` with the full new list to add
or remove files. Create and refresh manage their own transactions.
The schema contains experimental, rebuildable data. See the
[ClickBench measurements and limitations](../test/diva_parquet.md).

### Design and memory

The design borrows sampled boundaries and truncated infixes from
[Diva](https://github.com/n3slami/Diva) ([VLDB 2025 paper](https://nivdayan.github.io/diva.pdf)).
This is a separate portable implementation: a flat sample directory and
Elias–Fano infix arrays replace the mutable tree and quotient stores. It does
not implement Diva's full boundary transformations, randomized sampling,
or inserts/deletes. Published performance guarantees do not transfer to this layout. No upstream implementation is linked into the
extension. Its experimental BLOB format is not compatible with upstream Diva.

The [Diva++ design](https://arxiv.org/abs/2608.27616) motivates two
changes for strings. First, the builder learns an order-preserving code
from up to 65,536 symbols in the first 1,024 sorted distinct keys. A global
code covers every byte and an end marker. Up to four frequent two-byte
contexts get their own code if the sample savings justify it. The model
is stored once in the BLOB. Second, when multiple keys share a truncated
infix, the builder tries to fit a compressed distinguishing trie and extra
suffix bits into the space freed by storing one copy of the infix. Runs
that exceed the bit budget or depth limit keep their original infixes.
This static variant uses its own trie format. The sample may poorly
represent later values, and auto mode does not predict query selectivity.

DuckDB collects the aggregate state and sorts values with its ordered-aggregate
machinery. Grouped state and sort data can spill. The builder consumes sorted
batches and deduplicates adjacent values. It retains up to 1,024 distinct
keys, their encoded bytes for Diva++, bounded training and trie scratch,
and its growing serialized filter. Its variable-sized storage uses DuckDB's
buffer allocator. It does not make another full contiguous copy of the input.
The output and construction buffers still need memory, and collection of one
large group can exhaust the limit before sorting begins.

A local ARM64 DuckDB 2.0.0 run built eight million BIGINT values in 128 groups under
`memory_limit = '64MB'`, peaking at 58.1 MB of buffer memory and 35.2 MB of spill
files. One group containing those same eight million values exceeded that
limit. On DuckDB 2.0.1 the same grouped query picked Perfect Hash Group By
and ran out of memory. The spill test sets `perfect_ht_threshold = 0`
to exercise Hash Group By. With that plan, the eight million values fit
under the same 64 MB limit with disk spilling. Check the plan with
`EXPLAIN` before assuming a grouped build can spill.

### Diva++ SQL measurements

The [SQL benchmark results](../test/results/diva_plus_sql_2026_12_19.json)
cover one million keys and 200,000 known-empty gaps per workload. The path
workload has 64 invoice IDs per organization with a long shared directory
between the organization and invoice IDs. All stored keys matched in each run.

| Workload | Precision | Stored mode | Filter bytes | Empty intervals rejected |
| --- | ---: | --- | ---: | ---: |
| Padded VARCHAR | 8 | diva++ | 1,371,797 | 32,814 |
| Padded VARCHAR | 16 | raw | 2,400,534 | 195 |
| Padded VARCHAR | 16 | diva++ | 2,378,493 | 192,024 |
| Invoice paths | 8 | diva++ | 1,200,577 | 195 |
| Invoice paths | 16 | raw | 2,482,602 | 195 |
| Invoice paths | 16 | diva++ | 2,223,861 | 200,000 |

These are synthetic gaps, with the same offsets as the raw measurements
below. Precision 8 left too few bits to distinguish the invoice gaps. Test
representative ranges before selecting a precision. The earlier research
model trained on all keys and modeled trie storage. This SQL benchmark
uses bounded sampling, serialized tables and actual trie probes.

### Original raw measurements

`python3 test/benchmark_diva.py --mode raw` compares this prototype with min/max summaries
on one million keys and 200,000 known-empty intervals. The numeric keys are
`i * 1000`; probes are `[i * 1000 + 10, i * 1000 + 20]`. The string workload uses
the same values encoded as fixed-width, zero-padded decimal strings with an
`item/` prefix. Local results, one thread:

| Workload | Precision | Filter bytes | Empty intervals rejected | Min/max rejected |
| --- | ---: | ---: | ---: | ---: |
| BIGINT | 8 | 1,392,718 | 135,495 / 200,000 | 0 |
| BIGINT | 24 | 3,392,718 | 200,000 / 200,000 | 0 |
| Padded VARCHAR | 8 | 1,400,534 | 195 / 200,000 | 0 |
| Padded VARCHAR | 24 | 3,400,534 | 195 / 200,000 | 0 |

Precision 8 construction took about 83 ms for integers and 130 ms for strings;
200,000 SQL range probes took about 105–107 ms. Buffer peaks were 25.1 MB and
66.0 MB respectively. Increasing precision helps only if the retained bits
reach the part of the key that distinguishes the queried gap. The string
workload demonstrates a serious limitation of this first layout; increasing
precision to 24 did not resolve it. Measure representative keys and predicates
before using it to skip expensive work.

An optional core-only comparison with
[Grafite](https://github.com/marcocosta97/grafite) commit
`6838e9c6f757b300c410e79bc9c608ece2c5f23f`, using the same sorted numeric input
and a similar target size, gave:

| Implementation | Bytes | Empty intervals rejected | Build | 200,000 probes |
| --- | ---: | ---: | ---: | ---: |
| This prototype, precision 8 | 1,392,718 | 135,495 | 67 ms | 81 ms |
| Grafite, SUX backend | 1,470,496 | 200,000 | 26 ms | 5 ms |

Those timings exclude SQL, input sorting and memory-accounting differences.
Grafite's randomized construction can change results between runs. They show
that this prototype is a baseline for experimentation, not evidence of an
advantage over Grafite. Instructions for both benchmarks are in
[the testing guide](../test/README.md).
