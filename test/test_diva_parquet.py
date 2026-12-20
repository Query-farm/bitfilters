"""Integration tests with real Parquet files and a reopened DuckDB database."""

from pathlib import Path
import sys
import tempfile
import unittest

from diva_connection import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from diva_parquet import DivaParquetIndex


class TestDivaParquet(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.db = self.root / 'catalog.db'
        self.reopen()
        self.a = self.root / "a'b.parquet"
        self.b = self.root / 'b.parquet'

    def reopen(self):
        self.con = connect(self.db)
        self.addCleanup(self.con.close)

    def write(self, path, expr):
        self.con.execute(
            f'''COPY (SELECT i, {expr} AS "a""b" FROM range(6144) t(i))
            TO ? (FORMAT PARQUET, ROW_GROUP_SIZE 2048)''',
            [str(path)],
        )

    def check(self, idx, paths, lo, hi):
        expected = self.con.execute(
            '''SELECT * FROM read_parquet(?, hive_partitioning=false)
            WHERE "a""b" BETWEEN ? AND ? ORDER BY ALL''',
            [list(map(str, paths)), lo, hi],
        ).fetchall()
        for method in ['diva', 'bounds']:
            sql, params = idx.scan_sql(lo, hi, method)
            self.assertEqual(self.con.execute(f'FROM ({sql}) ORDER BY ALL', params).fetchall(), expected)

    def test_reopen_and_scan(self):
        self.write(self.a, "CASE WHEN i < 2048 THEN 'a' WHEN i >= 4096 THEN 'z' END")
        self.write(self.b, "CASE WHEN i < 4096 THEN 'a' ELSE 'é' END")
        files = [self.a, self.b]
        DivaParquetIndex.create(self.con, 'i"x', files, 'a"b')
        self.con.close()
        self.reopen()
        idx = DivaParquetIndex(self.con, 'i"x')
        self.assertEqual(idx.candidates('a', 'a'), {str(self.a): [0], str(self.b): [0, 1]})
        for lo, hi in [('a', 'a'), ('a', 'é'), ("a'", 'y'), ('z', 'a'), ('z', 'é')]:
            self.check(idx, files, lo, hi)
        with self.assertRaises(TypeError):
            idx.scan_sql(b'a', b'z')
        self.con.execute("SET default_collation='nocase'")
        with self.assertRaises(ValueError):
            idx.scan_sql('a', 'z')

    def test_refresh(self):
        self.write(self.a, "from_hex('00FF')")
        idx = DivaParquetIndex.create(self.con, 'idx', [self.a], 'a"b')
        self.assertEqual(idx.refresh(), 0)
        self.check(idx, [self.a], b'\x00', b'\x00\xff')
        self.write(self.b, "'wrong type'")
        with self.assertRaises(ValueError):
            idx.refresh([self.b])
        self.assertEqual(idx.candidates(b'', b'\xff'), {str(self.a): None})
        self.a.unlink()
        with self.assertRaises(FileNotFoundError):
            idx.scan_sql(b'', b'\xff')
        self.write(self.a, "from_hex('ABCD')")
        with self.assertRaises(RuntimeError):
            idx.scan_sql(b'\xab', b'\xff')
        self.assertEqual(idx.refresh(), 1)
        self.check(idx, [self.a], b'\xab', b'\xff')
        self.write(self.b, "from_hex('01')")
        self.assertEqual(idx.refresh([self.a, self.b]), 1)
        self.assertEqual(idx.refresh([self.b]), 0)
        self.check(idx, [self.b], b'', b'\xff')

    def test_scattered_groups_and_gaps(self):
        # Non-contiguous group IDs and overlapping bounds, with duplicates.
        self.con.execute(
            """COPY (SELECT i,
            CASE WHEN i // 2048 % 2 = 0 THEN unhex(printf('%04x', 2 * (i % 2048)))
                 ELSE unhex(printf('%04x', 8192 + (i % 2048))) END AS k
            FROM range(24576) t(i)) TO ? (FORMAT PARQUET, ROW_GROUP_SIZE 2048)""",
            [str(self.a)],
        )
        idx = DivaParquetIndex.create(self.con, 'idx', [self.a], 'k', precision=4)
        self.assertEqual(idx.candidates(b'\x00\x02', b'\x00\x02'), {str(self.a): list(range(0, 12, 2))})
        for start, end in [(0, 0), (1, 1), (100, 101), (4094, 8192), (4000, 10100), (12000, 12500)]:
            lo, hi = start.to_bytes(2, 'big'), end.to_bytes(2, 'big')
            sql, params = idx.scan_sql(lo, hi)
            expected = self.con.execute(
                'FROM read_parquet(?) WHERE k BETWEEN ? AND ? ORDER BY i', [str(self.a), lo, hi]
            ).fetchall()
            self.assertEqual(self.con.execute(f'FROM ({sql}) ORDER BY i', params).fetchall(), expected)

    def test_empty_and_invalid(self):
        self.con.execute('COPY (SELECT NULL::BLOB AS k WHERE false) TO ? (FORMAT PARQUET)', [str(self.a)])
        idx = DivaParquetIndex.create(self.con, 'idx', [self.a], 'k')
        sql, args = idx.scan_sql(b'', b'\xff')
        self.assertEqual(self.con.execute(sql, args).fetchall(), [])
        with self.assertRaises(ValueError):
            idx.refresh([self.a, self.a])
        self.con.execute(
            'COPY (SELECT 0 AS file_row_group_number, 1 AS k) TO ? (FORMAT PARQUET)', [str(self.b)]
        )
        with self.assertRaises(ValueError):
            idx.refresh([self.b])


if __name__ == '__main__':
    unittest.main()
