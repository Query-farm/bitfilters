"""Test connection for the local release build."""

import os
from pathlib import Path

import duckdb

EXT = Path(__file__).resolve().parents[1] / 'build/release/extension/bitfilters/bitfilters.duckdb_extension'


def connect(db):
    os.environ['QUERY_FARM_TELEMETRY_OPT_OUT'] = '1'
    con = duckdb.connect(str(db), config={'allow_unsigned_extensions': True})
    con.execute('SET threads=1')
    load = "LOAD '" + str(EXT).replace("'", "''") + "'"
    try:
        con.execute(load)
    except duckdb.InvalidInputException as error:
        # A dev build can use the commit as its label instead of the release tag.
        source = con.execute('SELECT source_id FROM pragma_version()').fetchone()[0]
        if not source or f"built specifically for DuckDB version '{source}'" not in str(error):
            raise
        con.execute('SET allow_extensions_metadata_mismatch=true')
        try:
            con.execute(load)
        finally:
            con.execute('SET allow_extensions_metadata_mismatch=false')
    return con
