"""Run each ZOR/Fuse experiment in a fresh process. See test/README.md."""
import argparse
import hashlib
import json
import platform
import random
import subprocess
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--sanitize', action='store_true', help='run ASan/UBSan edge cases only')
    args = parser.parse_args()
    sources = ['test/benchmark_zor.cpp', 'src/vendor/fastfilter/binaryfusefilter.h']
    flags = ['-std=c++17', '-I', 'src']
    variants = ['fuse'] + [f'zor{a}-{s}' for a in (4, 8) for s in (256, 1024, 4096)]
    sizes = [10000, 1000000, 8000000]
    queries = 5000000
    seeds = [1, 2, 3]
    if args.sanitize:
        flags += ['-O1', '-g', '-fsanitize=address,undefined', '-fno-sanitize-recover=all']
        sizes = [1, 2, 255, 256, 257, 2047, 2048, 2049, 32767, 32768, 32769, 100000]
        queries, seeds = 10000, [1]
    else:
        flags += ['-O3']
    trials = []
    summary = []
    with TemporaryDirectory() as tmp:
        exe = Path(tmp) / 'zor'
        subprocess.run(['clang++', *flags, sources[0], '-o', exe], check=True)
        for n in sizes:
            for seed in seeds:
                order = variants.copy()
                random.Random(n + seed).shuffle(order)
                for name in order:
                    cmd = [exe, name, str(n), str(queries), str(seed)]
                    row = json.loads(subprocess.check_output(cmd, timeout=180))
                    if row['members_found'] != n:
                        raise RuntimeError(f'missing keys in {cmd}')
                    trials.append(dict(variant=name, keys=n, seed=seed, **row))
            for name in variants:
                rows = [r for r in trials if r['variant'] == name and r['keys'] == n]
                fields = ('fingerprint_bytes', 'build_ms', 'peak_rss_bytes', 'positive_ns',
                          'negative_ns', 'abandoned', 'auxiliary_keys')
                summary.append(dict(variant=name, keys=n,
                                    pooled_fpr=sum(r['false_positives'] for r in rows) / (len(rows) * queries),
                                    **{f: median(r[f] for r in rows) for f in fields}))
    print(json.dumps(dict(platform=platform.platform(), machine=platform.machine(),
                          compiler=subprocess.check_output(['clang++', '--version'], text=True).splitlines()[0],
                          flags=flags, absent_queries_per_trial=queries,
                          sha256={f: hashlib.sha256(Path(f).read_bytes()).hexdigest() for f in sources},
                          summary_medians=summary, trials=trials), indent=2))


if __name__ == '__main__':
    main()
