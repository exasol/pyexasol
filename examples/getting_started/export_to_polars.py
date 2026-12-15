"""
Getting Started - Export data to polars DataFrame
"""

# pip install pyexasol[polars]
from examples._config import connect

with connect(compression=True) as C:
    df = C.export_to_polars("SELECT * FROM EXA_ALL_USERS")
print(df.head())
