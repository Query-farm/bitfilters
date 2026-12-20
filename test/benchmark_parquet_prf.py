"""Compare DuckDB PRF and Diva++ on ClickBench Parquet. Run from the repo root."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import re
import statistics
import subprocess
import tempfile
import threading
import platform
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

SOURCE = 'https://datasets.clickhouse.com/hits_compatible/athena_partitioned/'
SHA256 = ['fa134fe101e68324e0de851146fda69624f5cbb707d387141d1c2a88a219a16d',
          '04f5af123af25d9a6e65584b8fd166fb9b651da11c777ed51379a79bcd52bee3']
BUILD = Path('build/release')
ENV = {**os.environ, 'QUERY_FARM_TELEMETRY_OPT_OUT': '1'}


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def prepare(root):
    for i, checksum in enumerate(SHA256):
        source = root / f'hits_{i}.parquet'
        if not source.is_file():
            subprocess.run(['curl', '-fsSL', '--retry', '3', SOURCE + source.name, '-o', source], check=True)
        with source.open('rb') as f:
            if hashlib.file_digest(f, 'sha256').hexdigest() != checksum:
                raise ValueError(f'Unexpected input checksum for {source}')
    setup = ["SET threads=1", "SET memory_limit='3GB'", "SET preserve_insertion_order=true",
             f"CREATE TEMP VIEW hits AS FROM read_parquet({sql_string(root / 'hits_*.parquet')})",
             "CREATE TABLE bounds(layout VARCHAR, file VARCHAR, lo BLOB, hi BLOB, n BIGINT)",
             "CREATE TABLE probes(workload VARCHAR, k BLOB)"]
    # One indexed shard per row group. Keep actual binary strings and duplicate rows.
    for layout, column in [('urls', 'URL'), ('titles', 'Title')]:
        target = root / layout
        setup += [
            f"""COPY (SELECT {column} AS k, UserID, (row_number() OVER (
                   ORDER BY {column}, UserID)-1)//62500 AS part FROM hits)
                TO {sql_string(target)} (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (part),
                ROW_GROUP_SIZE 122880, OVERWRITE_OR_IGNORE TRUE)""",
            f"""CREATE TEMP VIEW {layout} AS SELECT k, UserID, filename AS file
                FROM read_parquet({sql_string(target / 'part=*/*.parquet')}, filename=true)""",
            f"""INSERT INTO bounds SELECT '{layout}', substring(file, {len(str(root))+2}),
                min(k), max(k), count(*) FROM {layout} GROUP BY file"""]
    setup += [
        f"""INSERT INTO bounds SELECT 'original', substring(filename, {len(str(root))+2}),
            min(URL), max(URL), count(*) FROM read_parquet({sql_string(root / 'hits_*.parquet')},
            filename=true) GROUP BY filename""",
        # Needle selection is independent of file boundaries. Both workloads use real build keys.
        """CREATE TEMP TABLE eligible AS SELECT DISTINCT k FROM urls
           WHERE k >= 'http'::BLOB AND k < 'httq'::BLOB""",
        """INSERT INTO probes SELECT 'spread', k FROM eligible ORDER BY hash(k), k LIMIT 512"""]
    for name, table, predicate in [('clustered', 'eligible', 'true'),
                                   ('large', 'eligible', 'true'),
                                   ('control', 'titles', "k >= from_hex('D0') AND k < from_hex('D2')")]:
        last = 4095 if name == 'large' else 127
        setup.append(f"""INSERT INTO probes SELECT '{name}', k FROM (
            SELECT k, row_number() OVER (ORDER BY k) AS rn, count(*) OVER () AS n
            FROM (SELECT DISTINCT k FROM {table} WHERE {predicate}))
            WHERE rn-n//10 BETWEEN 0 AND {last} OR rn-3*n//10 BETWEEN 0 AND {last}
               OR rn-7*n//10 BETWEEN 0 AND {last} OR rn-9*n//10 BETWEEN 0 AND {last}""")
    setup += ["SELECT layout, count(*), sum(n) FROM bounds GROUP BY layout ORDER BY layout",
              "SELECT workload, count(*), count(DISTINCT k) FROM probes GROUP BY workload ORDER BY workload"]
    result = subprocess.check_output([BUILD / 'duckdb', '-bail', '-csv', '-noheader', root / 'meta.db'],
                                     input=';\n'.join(setup)+';\n', env=ENV, text=True)
    if result.strip().splitlines() != ['original,2,2000000', 'titles,32,2000000', 'urls,32,2000000',
                                       'clustered,512,512', 'control,512,512', 'large,16384,16384', 'spread,512,512']:
        raise RuntimeError(result)


class ParquetHandler(BaseHTTPRequestHandler):
    """Loopback object store. Count data bodies independently of the profiler."""
    protocol_version = 'HTTP/1.1'
    wbufsize = 65536

    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.serve(False)

    def do_GET(self):
        self.serve(True)

    def serve(self, body):
        name = urlsplit(self.path).path.lstrip('/').replace('%3D', '=').replace('%3d', '=')
        path = self.server.objects.get(name)
        if path is None:
            self.send_error(404)
            return
        size = path.stat().st_size
        first, last = 0, size - 1
        header = self.headers.get('Range')
        if header:
            m = re.fullmatch(r'bytes=(\d+)-(\d*)', header)
            if not m or int(m[1]) >= size:
                self.send_error(416)
                return
            first = int(m[1])
            last = min(last, int(m[2])) if m[2] else last
        length = last - first + 1
        if length <= 0:
            self.send_error(416)
            return
        self.server.events.append((name, self.command, length if body else 0))
        self.send_response(206 if header else 200)
        self.send_header('Accept-Ranges', 'bytes')
        self.send_header('Content-Length', str(length))
        self.send_header('Content-Type', 'application/octet-stream')
        if header:
            self.send_header('Content-Range', f'bytes {first}-{last}/{size}')
        self.end_headers()
        if body:
            with path.open('rb') as f:
                f.seek(first)
                while length:
                    chunk = f.read(min(length, 256 * 1024))
                    if not chunk:
                        raise IOError('short Parquet read')
                    self.wfile.write(chunk)
                    length -= len(chunk)


def scan(plan):
    if 'PARQUET' in plan['extra_info'].get('Function', ''):
        return plan
    for child in plan.get('children', []):
        found = scan(child)
        if found:
            return found


def run(root, server, layout, workload, strategy, transport):
    server.events.clear()
    base = f'http://127.0.0.1:{server.server_port}/' if transport == 'http' else str(root) + '/'
    profile = root / 'profile.json'
    profile.unlink(missing_ok=True)
    ext = (BUILD / 'extension/bitfilters/bitfilters.duckdb_extension').resolve()
    cmd = [root / 'trial', ext, layout, workload, strategy, base, profile]
    out = json.loads(subprocess.check_output(cmd, env=ENV, cwd=root, text=True, timeout=90))
    plan = json.loads(profile.read_text())
    node = scan(plan['operator'][0])
    details = node['extra_info']
    dynamic = details.get('Dynamic Filters', '')
    if (strategy == 'native') != ('IN PRF(' in str(dynamic)):
        raise ValueError(f'Unexpected dynamic filter: {dynamic}, {cmd}')
    if transport == 'http' and not server.events:
        raise RuntimeError('Missing HTTP counters')
    return dict(layout=layout, workload=workload, strategy=strategy, transport=transport,
                **out, dynamic_filter=dynamic, row_groups=node['row_groups_scanned'],
                rows=node['rows_scanned'], profiler_bytes=plan['io']['total_bytes_read'],
                scan_query_ms=round(1000 * plan['query']['total_time'], 4),
                heads=sum(event[1] == 'HEAD' for event in server.events),
                gets=sum(event[1] == 'GET' for event in server.events),
                body_bytes=sum(event[2] for event in server.events))


def serve(root):
    server = ThreadingHTTPServer(('127.0.0.1', 0), ParquetHandler)
    server.objects = {str(p.relative_to(root)): p for p in root.rglob('*.parquet')}
    server.events = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def benchmark(root, repeats, transports):
    lib = (BUILD / 'src').resolve()
    subprocess.run(['clang++', '-std=c++17', '-O3', '-I', 'duckdb/src/include',
                    'test/benchmark_parquet_prf.cpp', '-L', lib, '-lduckdb',
                    f'-Wl,-rpath,{lib}', '-o', root / 'trial'], check=True)
    cases = [('original', 'clustered'), ('urls', 'clustered'), ('urls', 'large'),
             ('urls', 'spread'), ('titles', 'control')]
    methods = ['plain', 'native', 'prf', 'diva16', 'diva24', 'exact']
    rng = random.Random(20261219)
    trials = []
    server = serve(root)
    try:
        for transport in transports:
            for layout, workload in cases:
                reference = None
                for rep in range(repeats):
                    order = methods.copy()
                    rng.shuffle(order)
                    for strategy in order:
                        row = run(root, server, layout, workload, strategy, transport)
                        answer = row['matches'], row['sum_user_id']
                        if reference is None:
                            reference = answer
                        if answer != reference or not answer[0]:
                            raise ValueError(f'Join disagrees with {reference}: {row}')
                        trials.append(dict(repeat=rep+1, **row))
                print(transport, layout, workload, reference[0], 'matches', flush=True)
    finally:
        server.shutdown()
        server.server_close()
    summary = []
    for transport in transports:
        for layout, workload in cases:
            for method in methods:
                rows = [r for r in trials if (r['transport'], r['layout'], r['workload'], r['strategy'])
                        == (transport, layout, workload, method)]
                metrics = ('files', 'row_groups', 'matches', 'heads', 'gets', 'body_bytes',
                           'profiler_bytes', 'setup_ms', 'scan_query_ms', 'total_ms')
                summary.append(dict(transport=transport, layout=layout, workload=workload, strategy=method,
                                    **{m: statistics.median(r[m] for r in rows) for m in metrics}))
    version = subprocess.check_output([BUILD / 'duckdb', '-csv', '-noheader', ':memory:',
                                       'select * from pragma_version()'], text=True).strip()
    return dict(source=SOURCE, sha256=SHA256, platform=platform.platform(), duckdb=version,
                threads=1, repeats=repeats, medians=summary, trials=trials)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repeats', type=int, default=5)
    parser.add_argument('--transport', choices=['local', 'http', 'both'], default='http')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error('repeats must be positive')
    transports = ['local', 'http'] if args.transport == 'both' else [args.transport]
    with tempfile.TemporaryDirectory(prefix='parquet-prf-') as tmp:
        root = Path(tmp)
        prepare(root)
        result = benchmark(root, args.repeats, transports)
    args.output.write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    main()
