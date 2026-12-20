"""Benchmark persistent Diva++ row-group indexes. See diva_parquet.md for usage."""

import argparse
import hashlib
import json
from pathlib import Path
import platform
import random
import statistics
import subprocess
import sys
import tempfile
from time import perf_counter

from benchmark_parquet_prf import SHA256, SOURCE, serve
from diva_connection import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from diva_parquet import DivaParquetIndex

METHODS = ('native', 'bounds', 'diva')
QUERY = 'SELECT count(*), sum(UserID::HUGEINT) FROM ({})'


def prepare(root, cache):
    cache.mkdir(exist_ok=True, parents=True)
    files = []
    for i, digest in enumerate(SHA256):
        path = cache / f'hits_{i}.parquet'
        if not path.exists():
            subprocess.run(['curl', '-fsSL', '--retry', '3', SOURCE + path.name, '-o', path], check=True)
        with path.open('rb') as f:
            if hashlib.file_digest(f, 'sha256').hexdigest() != digest:
                raise ValueError(f'Unexpected checksum for {path}')
        files.append(str(path.resolve()))
    layouts = {'original': files}
    with connect(':memory:') as con:
        con.execute('SET preserve_insertion_order=true')
        for layout, size, order in [
            ('source', 16384, ''),
            ('sorted', 16384, 'ORDER BY URL, UserID'),
            ('sorted_small', 2048, 'ORDER BY URL, UserID'),
        ]:
            target = str(root / f'{layout}.parquet')
            con.execute(
                f'''COPY (SELECT URL, UserID FROM read_parquet(?) {order})
                TO ? (FORMAT PARQUET, ROW_GROUP_SIZE {size}, COMPRESSION zstd)''',
                [files, target],
            )
            layouts[layout] = [target]
        # Select endpoints independently of physical group boundaries.
        con.execute(
            '''CREATE TEMP TABLE urls AS SELECT URL, row_number() OVER (ORDER BY URL) AS rn
                       FROM (SELECT DISTINCT URL FROM read_parquet(?) WHERE URL IS NOT NULL)''',
            [files],
        )
        n = con.execute('SELECT count(*) FROM urls').fetchone()[0]
        probes = []
        for pct in (10, 30, 50, 70, 90):
            rank = pct * n // 100
            (lo,), (narrow,), (wide,) = con.execute(
                'SELECT URL FROM urls WHERE rn IN (?, ?, ?) ORDER BY rn',
                [rank, rank + 4, rank + n // 100 - 1],
            ).fetchall()
            probes.extend(
                [
                    ('miss', pct, lo + b'\x00', lo + b'\x01'),
                    ('narrow', pct, lo, narrow),
                    ('wide', pct, lo, wide),
                ]
            )
    return layouts, n, probes


def groups_read(node):
    return node.get('row_groups_scanned', 0) + sum(groups_read(n) for n in node.get('children', []))


def run(con, index, paths, server, profile, method, transport, probe, trial):
    workload, pct, lo, hi = probe
    server.events.clear()
    start = perf_counter()
    if method == 'native':
        sql = 'SELECT * FROM read_parquet(?, hive_partitioning=false) WHERE URL BETWEEN ? AND ?'
        args = [paths, lo, hi]
    else:
        sql, args = index.scan_sql(lo, hi, method)
    if transport == 'http':
        # Serve exactly the same immutable files. The index and stat checks stay local.
        for i in range(0, len(args), 3):
            args[i] = [f'http://127.0.0.1:{server.server_port}/{Path(p).name}' for p in args[i]]
    planned = perf_counter()
    result = con.execute(QUERY.format(sql), args).fetchall()[0]
    elapsed = perf_counter() - start
    if workload == 'miss' and result[0] or workload != 'miss' and not result[0]:
        raise RuntimeError(f'Unexpected {workload} result {result}')
    row = dict(
        method=method,
        workload=workload,
        percentile=pct,
        transport=transport,
        trial=trial,
        matches=result[0],
        checksum=result[1],
        plan_ms=round((planned - start) * 1000, 4),
        total_ms=round(elapsed * 1000, 4),
        gets=sum(e[1] == 'GET' for e in server.events),
        body_bytes=sum(e[2] for e in server.events),
    )
    if transport == 'http' and bool(args) != bool(row['gets']):
        raise RuntimeError('Unexpected HTTP request count')
    if profile:
        plan = json.loads(profile.read_text())
        row['groups_read'] = sum(groups_read(op) for op in plan['operator'])
    return row


def benchmark(root, cache, repeats, transports):
    layouts, distinct, probes = prepare(root, cache)
    rng = random.Random(42)
    report = dict(
        source=SOURCE,
        sha256=SHA256,
        distinct=distinct,
        repeats=repeats,
        precision=24,
        threads=1,
        platform=platform.platform(),
        layouts={},
    )
    references = {}
    server = serve(root)
    server.objects.update({Path(p).name: Path(p) for p in layouts['original']})
    try:
        for layout, paths in layouts.items():
            db = root / f'{layout}.duckdb'
            with connect(db) as con:
                report['duckdb'] = con.execute('FROM pragma_version()').fetchone()
                start = perf_counter()
                DivaParquetIndex.create(con, 'idx', paths, 'URL')
                con.execute('CHECKPOINT')
                build = perf_counter() - start
                count, rows, size, forced = con.execute('''SELECT count(*), sum(n), sum(octet_length(f)),
                    countif(diva_filter_info(f).mode = 'diva++') FROM idx.row_groups''').fetchone()
                if rows != 2000000 or forced != count:
                    raise RuntimeError('Unexpected group count or mode')
            stats = report['layouts'][layout] = dict(
                rows=rows,
                groups=count,
                filter_bytes=size,
                db_bytes=db.stat().st_size,
                parquet_bytes=sum(Path(p).stat().st_size for p in paths),
                build_ms=round(1000 * build, 3),
                profile=[],
                runs=[],
            )
            print(layout, count, 'groups', size, 'bytes', stats['build_ms'], 'ms build', flush=True)
            with connect(db) as con:
                con.execute('SET enable_external_file_cache=false')
                con.execute('SET parquet_metadata_cache=false')
                if 'http' in transports:
                    con.execute('LOAD httpfs')
                index = DivaParquetIndex(con, 'idx')
                profile = root / 'scan.json'
                for transport in transports:
                    for trial in range(repeats + 1):
                        order = probes.copy()
                        rng.shuffle(order)
                        for probe in order:
                            methods = list(METHODS)
                            rng.shuffle(methods)
                            results = set()
                            for method in methods:
                                if trial == 0:
                                    profile.unlink(missing_ok=True)
                                    con.execute("SET enable_profiling='json'")
                                    con.execute(
                                        "SET profiling_output='" + str(profile).replace("'", "''") + "'"
                                    )
                                row = run(
                                    con,
                                    index,
                                    paths,
                                    server,
                                    profile if trial == 0 else None,
                                    method,
                                    transport,
                                    probe,
                                    trial,
                                )
                                if trial == 0:
                                    con.execute('PRAGMA disable_profiling')
                                stats['runs' if trial else 'profile'].append(row)
                                results.add((row['matches'], row['checksum']))
                            if len(results) != 1 or results != references.setdefault(probe[:2], results):
                                raise RuntimeError(f'Result mismatch for {layout} {probe[:2]} {results}')
                    for work in ('miss', 'narrow', 'wide'):
                        print(
                            transport,
                            work,
                            [
                                round(
                                    statistics.median(
                                        r['total_ms']
                                        for r in stats['runs']
                                        if (r['method'], r['transport'], r['workload'])
                                        == (m, transport, work)
                                    ),
                                    2,
                                )
                                for m in METHODS
                            ],
                            flush=True,
                        )
    finally:
        server.shutdown()
        server.server_close()
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--transports', nargs='+', choices=['local', 'http'], default=['local', 'http'])
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error('Use at least one repeat')
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        report = benchmark(root, args.data_dir or root, args.repeats, args.transports)
        args.output.write_text(json.dumps(report, indent=2) + '\n')
