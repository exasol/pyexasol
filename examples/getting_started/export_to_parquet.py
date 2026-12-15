"""
Getting Started - Export data to parquet file(s)
"""

# pip install pyexasol[pyarrow]
import tempfile
from pathlib import Path

from examples._config import connect

with connect(compression=True) as C:
    # export_to_parquet requires a destination directory, not a query alone
    with tempfile.TemporaryDirectory() as dst:
        C.export_to_parquet(dst=dst, query_or_table="SELECT * FROM EXA_ALL_USERS")
        files = list(Path(dst).glob("*.parquet"))
        print(f"Exported {len(files)} parquet file(s) to {dst}")
