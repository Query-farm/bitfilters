# Diva++ and ZOR feasibility study, 19 December 2026

**Prioritize adaptive string encoding for Diva. Keep Binary Fuse 8 as the
default static point filter.** The largest ZOR variant saved about 9% of
fingerprint bytes at a substantial CPU and construction memory cost. Both
experiments are standalone. They add no SQL functions, dependencies, or
changes to stored filters.

The follow-up [SQL implementation](../docs/README.md#choosing-a-mode)
uses bounded sampling and a serialized trie. See its [separate SQL results](results/diva_plus_sql_2026_12_19.json)
for measured end-to-end behavior. The modeled results below describe the
original standalone study.

## Source and license review

- [Diva++ paper](https://arxiv.org/abs/2608.27616), Eslami, Bercea and Dayan,
  sections 4.1–4.3. The [Diva main tree](https://github.com/n3slami/Diva/blob/d0f85b25a90e00e3aeff4391e2f280d11cacb2af/LICENSE)
  and [binary_trie branch](https://github.com/n3slami/Diva/blob/e712ffd0c48e4624f37b3cb881e70c64d69184b9/LICENSE)
  carry MIT licenses. The latter contains the
  [Mehlhorn encoder](https://github.com/n3slami/Diva/blob/e712ffd0c48e4624f37b3cb881e70c64d69184b9/include/mehlhorn_encoder.hpp)
  with an explicit MIT notice and a separate
  [Wormhole MIT notice](https://github.com/n3slami/Diva/blob/e712ffd0c48e4624f37b3cb881e70c64d69184b9/include/wormhole/LICENSE).
  Retain applicable notices if importing code. The upstream core uses
  x86 intrinsics. This study uses the local portable static builder and
  independently implements the coding experiment. No external submodules
  were imported or assessed for redistribution.
- [ZOR paper](https://doi.org/10.4230/LIPIcs.SEA.2026.24), Antoine Limasset,
  SEA 2026, sections 2.2–2.6, CC BY 4.0. The
  [Rust repository](https://github.com/Malfoy/ZOR/tree/2967cc4907de2af753a7208ef2c566fe045c8d41)
  had no license file, manifest license field or README grant at the reviewed
  revision. The paper license covers the paper. Treat source reuse as
  unresolved under [GitHub's license guidance](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/licensing-a-repository).
  This is an independent C++ experiment based on the publication. No Rust
  code was compiled, copied, or distributed.
- The existing Binary Fuse header derives from
  [xor_singleheader](https://github.com/FastFilter/xor_singleheader/blob/a5a3630619f375a5610938bdfd61ec7e9f9fed1c/LICENSE)
  (Apache-2.0). The original local import at e120ab7 matches that revision
  after removing whitespace and line-continuation backslashes. The current
  header has local changes. The root [license](../LICENSE) lists the
  extension and quotient filter notices. Check packaging for the Apache
  license text and change notices before distributing the existing header
  or binaries. The Diva experiment links the local MIT-licensed DuckDB build.

## Diva++ findings

[Measurements and modeled columns](results/diva_encoding_2026_12_19.csv)
come from [benchmark_diva_encoding.cpp](benchmark_diva_encoding.cpp).
Each workload uses one million sorted keys at multiples of 1,000. We test
the first 200,000 gaps with inclusive offsets +10 through +20 and verify
each interval against its immediate neighbors. Padded keys use the same
16-digit format as the SQL experiment. Paths group 64 invoices per organization
with a repeated directory string before the invoice number. Binary keys are
eight-byte big-endian integers.

Measured empty intervals rejected at precision 16, out of 200,000

| Input | Original | Global code | Second-order code | Second-order table bytes |
| --- | ---: | ---: | ---: | ---: |
| Padded decimal | 195 | 195,532 | 199,636 | 439,984 |
| Path | 195 | 195 | 195 | 571,568 |
| Binary | 200,000 | 197,583 | 199,190 | 269,492,256 |

The raw padded filter at precision 24 still rejected only 195 gaps. At
precision 16, the global model used one 4,112-byte table and a 2,379,157-byte
filter. Its 97.77% rejection costs about 1.6 times the raw probe time in
this run. Second-order encoding reached 99.82% with 107 tables. With only
eight precision bits it still rejected 159,269 gaps. The binary result
illustrates why an unconditional per-context dictionary is a poor default.

**Measured method.** Order -1 passes raw bytes, 0 builds one alphabetic
code, and 2 conditions on the previous two bytes. A training pass counts
symbols over the full build set. Recursive weighted bisection preserves
order. Add-one smoothing covers unseen bytes, unseen contexts use fixed
nine-bit codes, and an explicit lowest end symbol orders prefix keys and
embedded zeros correctly. The experiment packs bits into byte strings
before calling the existing builder. No training on queries. Filter size
includes the 16-byte extension header. Table bytes count the expanded lookup
arrays separately and exclude hash map, training scratch and allocator
overheads. The model isn't serialized with the filter. Training is measured
once per workload and order and repeated in the CSV for convenience. Add it
to build time for a standalone build. Probe time includes encoding both
bounds. Timings are one run per configuration, excluding SQL, sorting,
data generation, correctness checks and the model below.

**Modeled only.** A repeated path component consumes the retained infix
before the invoice number. All one million path keys share an infix with
another key in their group. To test the potential of Diva++ differentiation,
we computed compressed trie branch and leaf costs per equal-infix run
within the current 1,024-key groups. The model chooses the shorter of unary
and gamma lengths, counts labels and node tags, reserves nine additional
bits per trie and spends the remaining duplicate remainder bits on equal
length tails. Runs that don't fit retain the original precision. The
adjacent stored prefixes bound each known gap. The model uses exact group
boundaries and checks whether the endpoints still overlap either prefix.

At precision 16, combining either code with this model would reject all
200,000 path gaps. Raw keys with the modeled trie still reject just 195.
This is a feasibility estimate using known neighbors. There is no BITR
serializer, lookup, index, escape handling or alignment charge, so the
estimate cannot establish realized size, query speed or an FPR guarantee.
The current Elias–Fano array is not the paper's quotient store. A real
implementation needs a directory and a validated, versioned representation.

**Next experiment.** Start with a global code and a bounded number of high
frequency contexts. Select raw, global or richer codes using held-out gaps,
including representative production paths. Keep raw binary keys by default.
Price the model per group and account for the training pass in DuckDB's
spillable collection path. For repeated path infixes, prototype a serialized
trie and remeasure under equal total byte budgets. Keep the original BLOB
reader and test unseen bytes, prefix bounds, malformed models and mixed
old/new probes before exposing this in SQL.

## ZOR findings

[Raw trials and medians](results/zor_2026_12_19.json) were produced with
[the driver](benchmark_zor.py) and [native harness](benchmark_zor.cpp).
All variants use eight-bit primary fingerprints. ZOR-4 and ZOR-8 denote
arity, not fingerprint width. The rows below show the smallest fingerprint
arrays per arity among the three tested segment sizes at one million keys.

| Variant | Fingerprint bytes | Build ms | Peak RSS MB | Hit ns | Miss ns | Observed FPR |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Binary Fuse 8 | 1,130,496 | 18.67 | 30.34 | 1.79 | 1.77 | 0.3907% |
| ZOR-4 / 4096 | 1,083,392 | 107.83 | 71.34 | 3.66 | 5.21 | 0.3906% |
| ZOR-8 / 1024 | 1,043,456 | 168.80 | 103.66 | 5.53 | 7.20 | 0.3914% |

At eight million keys ZOR-8 / 4096 saved 9.32% against Binary Fuse 8,
but took 12.5 times as long to construct and 4.7 times as long to check
absent keys. Peak process RSS rose from 234 to 847 MB. At 10,000 keys
ZOR-8 lost on size across all tested configurations. Segment rounding and
auxiliary cost matter. Choose by workload, not the paper's best overhead.

The primary maps each key to one cell per consecutive segment. It peels
singletons first, breaking stalls at minimum degree, retaining one edge
and setting the rest aside. Reverse assignment satisfies retained keys.
A separate vendored Binary Fuse 16 stores the abandoned keys that the
primary misses. Omitting this fallback would introduce false negatives.
Only primary peeling has unconditional progress. The auxiliary can fail
construction, in which case the trial fails. This implementation uses
a deterministic stack tie break and separate probes, without candidate
scoring or interleaving. It measures this implementation, not the authors'
Rust code. A future comparison could test degree-based tie breaks and
co-located auxiliary probes.

The driver runs three seeds per size and variant in shuffled order in fresh
processes. A bijective 64-bit mixer maps disjoint even and odd offsets to
distinct member and absent keys. Each trial verifies every stored member
and probes five million absent keys. Across 63 trials all 189,210,000 member
checks passed, with 315 million absent probes. FPR is pooled across seeds.
Other entries are medians. Times cover native scalar operations on precomputed
keys, excluding SQL, deduplication, key generation and serialization. RSS
is the process high-water mark through construction including the input,
before allocating absent keys. Fingerprint bytes include both stages and
exclude headers and metadata. No duplicate, spill or merge support is implied.

## Reproduction

Run from the bitfilters root on macOS or Linux with Clang. Recorded on
Apple M3, ARM64, Apple Clang 17 and DuckDB checkout d54cbbe3df1. The
Diva experiment needs this checkout's existing experimental Diva sources
and the release DuckDB library. No upstream downloads are needed.

```sh
python3 test/benchmark_zor.py > /tmp/zor.json
python3 test/benchmark_zor.py --sanitize > /tmp/zor-sanitized.json

clang++ -std=c++17 -O3 -I src/include -I duckdb/src/include \
  test/benchmark_diva_encoding.cpp src/bitfilters_diva.cpp \
  -L build/release/src -lduckdb -Wl,-rpath,"$PWD/build/release/src" \
  -o /tmp/diva-encoding
/tmp/diva-encoding > /tmp/diva-encoding.csv
```

For the Diva sanitizer run replace `-O3` with
`-O1 -g -fsanitize=address,undefined -fno-sanitize-recover=all` and run
`/tmp/diva-encoding --quick`. The linked DuckDB library remains a release
build. Both sanitizer runs passed here, covering 84 ZOR/Fuse edge trials
and 27 reduced Diva configurations. The full Diva run checked 27 million
stored points. Each invocation also checks strict order on binary strings
including prefixes and unseen symbols, plus 40,000 nonempty ranges.
