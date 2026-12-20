#!/usr/bin/env python3
"""Compare experimental Diva with min/max on known-empty numeric/string gaps.

Run from the repository root after a release build. Results are JSON. Timings
are DuckDB query times; the build includes serialization into a one-row table.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rows', type=int, default=1_000_000)
    parser.add_argument('--queries', type=int, default=200_000)
    parser.add_argument('--precision', type=int, default=8)
    parser.add_argument('--mode', choices=('raw', 'auto', 'diva++'), default='auto',
                        help='mode for string and path keys')
    parser.add_argument('--memory-limit', default='256MB')
    parser.add_argument('--duckdb', type=Path, default=Path('build/release/duckdb'))
    parser.add_argument('--extension', type=Path,
                        default=Path('build/release/extension/bitfilters/bitfilters.duckdb_extension'))
    args = parser.parse_args()
    if args.rows < 2 or args.queries < 1 or not 4 <= args.precision <= 24:
        parser.error('rows >= 2, queries >= 1 and precision in [4, 24] are required')

    def quote(value):
        return "'" + str(value).replace("'", "''") + "'"

    with tempfile.TemporaryDirectory(prefix='bitfilters-diva-benchmark-') as folder:
        folder = Path(folder)
        database = folder / 'benchmark.db'
        profile_path = folder / 'profile.json'
        setup = (f'LOAD {quote(args.extension.resolve())}; SET threads=1; '
                 f'SET memory_limit={quote(args.memory_limit)}; ')

        def execute(sql, profile=False, before=''):
            if profile:
                profile_path.unlink(missing_ok=True)
            prefix = (f"SET profiling_coverage='ALL'; SET enable_profiling='json'; SET profiling_output={quote(profile_path)}; "
                      if profile else '')
            result = subprocess.run(
                [str(args.duckdb.resolve()), '-unsigned', '-csv', '-noheader', str(database)],
                input=setup + before + prefix + sql, text=True, capture_output=True,
                env={**os.environ, 'QUERY_FARM_TELEMETRY_OPT_OUT': '1'})
            if result.returncode:
                raise RuntimeError(result.stderr)
            return result.stdout.strip(), json.loads(profile_path.read_text()) if profile else None

        output = []
        for kind in ('integer', 'string', 'path'):
            mode = 'auto' if kind == 'integer' else args.mode
            def encode(expression):
                if kind == 'path':
                    return (f"'/org/' || lpad((({expression}) // 64000)::VARCHAR, 16, '0') || "
                            f"'/accounts/active/invoices/' || lpad((({expression}) % 64000)::VARCHAR, 16, '0')")
                return expression if kind == 'integer' else f"'item/' || lpad(({expression})::VARCHAR, 16, '0')"

            key = encode('i * 1000')
            lower = encode(f'(i % ({args.rows} - 1)) * 1000 + 10')
            upper = encode(f'(i % ({args.rows} - 1)) * 1000 + 20')
            execute(f'CREATE OR REPLACE TABLE keys AS SELECT {key} k FROM range({args.rows}) t(i); '
                    f'CREATE OR REPLACE TABLE queries AS SELECT {lower} lo, {upper} hi '
                    f'FROM range({args.queries}) t(i);')
            _, build = execute(f'CREATE OR REPLACE TABLE filter AS SELECT diva_filter(k, {args.precision}, {quote(mode)}) f '
                               'FROM keys;', profile=True)
            info, _ = execute('SELECT octet_length(f), d.mode, d.code_tables, d.refined_runs '
                              'FROM (SELECT f, diva_filter_info(f) d FROM filter);')
            size, actual_mode, tables, runs = info.split(',')
            misses, _ = execute(
                "SELECT count(*) FROM keys WHERE NOT diva_filter_contains(getvariable('f'), k);",
                before="SET VARIABLE f=(SELECT f FROM filter); ")
            if int(misses):
                raise RuntimeError(f'{misses} missing {kind} keys')
            rejected, probe = execute(
                "SELECT count(*) FROM queries WHERE NOT diva_filter_may_contain_range(getvariable('f'), lo, hi);",
                profile=True, before="SET VARIABLE f=(SELECT f FROM filter); ")
            _, minmax_build = execute('CREATE OR REPLACE TABLE bounds AS SELECT min(k) lo, max(k) hi FROM keys;',
                                     profile=True)
            minmax_rejected, minmax_probe = execute(
                "SELECT count(*) FROM queries WHERE hi < getvariable('lo') OR lo > getvariable('hi');",
                profile=True, before="SET VARIABLE lo=(SELECT lo FROM bounds); SET VARIABLE hi=(SELECT hi FROM bounds); ")
            output.append({
                'workload': kind, 'rows': args.rows, 'queries': args.queries, 'precision': args.precision,
                'requested_mode': mode, 'stored_mode': actual_mode, 'missing_keys': int(misses),
                'code_tables': int(tables), 'refined_runs': int(runs),
                'diva_bytes': int(size), 'diva_bits_per_key': int(size) * 8 / args.rows,
                'diva_empty_ranges_rejected': int(rejected), 'minmax_empty_ranges_rejected': int(minmax_rejected),
                'diva_build_seconds': build['query']['total_time'],
                'diva_probe_seconds': probe['query']['total_time'],
                'minmax_build_seconds': minmax_build['query']['total_time'],
                'minmax_probe_seconds': minmax_probe['query']['total_time'],
                'diva_peak_buffer_bytes': build['system']['peak_buffer_memory'],
                'diva_peak_spill_bytes': build['system']['peak_temp_dir_size'],
            })
        print(json.dumps(output, indent=2))


if __name__ == '__main__':
    main()
