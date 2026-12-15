"""
Getting Started - Export data to pandas DataFrame
"""

# pip install pyexasol[pandas]
from examples._config import connect

with connect(compression=True) as C:
    df = C.export_to_pandas("SELECT * FROM EXA_ALL_USERS")
print(df.head())
