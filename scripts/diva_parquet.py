"""Experimental persistent row-group indexes for DuckDB with bitfilters loaded."""

from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path


def _ident(name):
    return '"' + name.replace('"', '""') + '"'


def _paths(files):
    paths = [str(Path(p).resolve(strict=True)) for p in files]
    if not paths or len(set(paths)) != len(paths):
        raise ValueError("Supply a nonempty list of distinct local Parquet files")
    if any(any(ch in p for ch in '*?[') for p in paths):
        raise ValueError("Parquet paths must be literal, without glob characters")
    return paths


def _token(path):
    st = Path(path).stat()
    return f'{st.st_dev}:{st.st_ino}:{st.st_size}:{st.st_mtime_ns}:{st.st_ctime_ns}'


@contextmanager
def _transaction(con):
    con.execute('BEGIN')
    try:
        yield
    except BaseException:
        con.execute('ROLLBACK')
        raise
    else:
        con.execute('COMMIT')


def _schema(con, path):
    columns = con.execute(
        'DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning=false)', [path]
    ).fetchall()
    if any(name.lower() == 'file_row_group_number' for name, *_ in columns):
        raise ValueError("Physical column shadows DuckDB's file_row_group_number")
    return [(name, kind) for name, kind, *_ in columns]


class DivaParquetIndex:
    """Index a fixed set of immutable local files in a dedicated DuckDB schema."""

    @classmethod
    def create(cls, con, name, files, column, precision=24):
        paths = _paths(files)
        if type(precision) is not int or not 4 <= precision <= 24:
            raise ValueError('Precision must be an integer from 4 to 24')
        kind = dict(_schema(con, paths[0])).get(column)
        if kind not in ('BLOB', 'VARCHAR'):
            raise ValueError('Use the exact name of a BLOB or VARCHAR column')
        schema = _ident(name)
        with _transaction(con):
            con.execute(f'CREATE SCHEMA {schema}')
            con.execute(
                f'CREATE TABLE {schema}.config AS SELECT ? AS col, ? AS kind, ? AS bits',
                [column, kind, precision],
            )
            con.execute(f'CREATE TABLE {schema}.files (path VARCHAR, token VARCHAR, n BIGINT)')
            con.execute(f'''CREATE TABLE {schema}.row_groups (
                path VARCHAR, rg UBIGINT, n BIGINT, lo {kind}, hi {kind}, f BLOB)''')
            con.execute(
                f'''CREATE TABLE {schema}.empty_rows AS
                SELECT * FROM read_parquet(?, hive_partitioning=false) LIMIT 0''',
                [paths[0]],
            )
            index = cls(con, name)
            index._refresh(paths)
        return index

    def __init__(self, con, name):
        self.con = con
        self.schema = _ident(name)
        col, self.kind, self.bits = con.execute(f'SELECT * FROM {self.schema}.config').fetchone()
        self.key = _ident(col)

    def _files(self):
        if self.con.execute("SELECT current_setting('default_collation')").fetchone()[0] not in (
            '',
            'binary',
        ):
            raise ValueError('Use binary collation')
        return {
            path: (token, n)
            for path, token, n in self.con.execute(f'SELECT * FROM {self.schema}.files').fetchall()
        }

    def refresh(self, files=None):
        """Replace the snapshot, reindexing only changed files. Return the rebuild count."""
        with _transaction(self.con):
            return self._refresh(_paths(files) if files is not None else None)

    def _refresh(self, paths):
        con, schema = self.con, self.schema
        old = self._files()
        tokens = {p: _token(p) for p in (old if paths is None else paths)}
        expected = [(r[0], r[1]) for r in con.execute(f'DESCRIBE {schema}.empty_rows').fetchall()]
        for path, (token, _) in old.items():
            if tokens.get(path) != token:
                for table in ('row_groups', 'files'):
                    con.execute(f'DELETE FROM {schema}.{table} WHERE path = ?', [path])
        built = 0
        for path, token in tokens.items():
            if path in old and old[path][0] == token:
                continue
            if _schema(con, path) != expected:
                raise ValueError(f'Schema mismatch for {path}')
            con.execute(
                f'''INSERT INTO {schema}.row_groups
                SELECT ?, file_row_group_number, count(*), min({self.key}), max({self.key}),
                       diva_filter({self.key}, {self.bits}, 'diva++')
                FROM read_parquet(?, hive_partitioning=false) GROUP BY file_row_group_number''',
                [path, path],
            )
            con.execute(
                f'''INSERT INTO {schema}.files SELECT ?, ?, count(*)
                FROM {schema}.row_groups WHERE path = ?''',
                [path, token, path],
            )
            built += 1
        self._validate(tokens)
        return built

    @staticmethod
    def _validate(tokens):
        for path, token in tokens.items():
            if _token(path) != token:
                raise RuntimeError(f'Parquet file changed, refresh the index before scanning {path}')

    def candidates(self, lower, upper, method='diva'):
        """Return a path -> list of possible row-group IDs mapping. None means all groups."""
        if method not in ('bounds', 'diva'):
            raise ValueError("Use 'bounds' or 'diva'")
        kind = bytes if self.kind == 'BLOB' else str
        if not isinstance(lower, kind) or not isinstance(upper, kind):
            raise TypeError(f'Both bounds must be {kind.__name__}')
        files = self._files()
        self._validate({p: t for p, (t, _) in files.items()})
        if lower > upper:
            return {}
        predicate = 'lo <= ? AND hi >= ?'
        args = [upper, lower]
        if method == 'diva':
            predicate = f'CASE WHEN {predicate} THEN diva_filter_may_contain_range(f, ?, ?) ELSE false END'
            args += [lower, upper]
        groups = defaultdict(list)
        for path, rg in self.con.execute(
            f'SELECT path, rg FROM {self.schema}.row_groups WHERE {predicate}', args
        ).fetchall():
            groups[path].append(rg)
        return {p: None if len(ids) == files[p][1] else sorted(ids) for p, ids in groups.items()}

    def scan_sql(self, lower, upper, method='diva'):
        """Return (SQL, parameters) for immediate execution on this immutable snapshot."""
        groups = self.candidates(lower, upper, method)
        if not groups:
            return f'SELECT * FROM {self.schema}.empty_rows', []
        # Files sharing a mask can use one scan. Keep IDs constant for Parquet pushdown.
        masks = defaultdict(list)
        for path, ids in groups.items():
            masks[tuple(ids or ())].append(path)
        scans, params = [], []
        for ids, paths in masks.items():
            sql = f'SELECT * FROM read_parquet(?, hive_partitioning=false) WHERE {self.key} BETWEEN ? AND ?'
            if ids:
                sql += ' AND file_row_group_number IN (' + ','.join(str(int(i)) for i in ids) + ')'
            scans.append(sql)
            params.extend([paths, lower, upper])
        return ' UNION ALL '.join(scans), params
