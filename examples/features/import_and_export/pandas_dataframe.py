"""
HTTP Transport

EXPORT and IMPORT from Exasol to Pandas DataFrames
Make sure to enable compression for Wi-Fi connections to improve performance
"""

from examples._config import connect

# Export from Exasol table into pandas.DataFrame
with connect(compression=True) as C:
    pd = C.export_to_pandas("users")
    statement = C.last_statement()

pd.info()
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")

# Export from SQL query
with connect(compression=True) as C:
    query_pd = C.export_to_pandas(
        "SELECT user_id, user_name FROM users WHERE user_id >= 5000"
    )
    statement = C.last_statement()

query_pd.info()
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")

# Prepare empty table
with connect(compression=True) as C:
    C.execute("TRUNCATE TABLE users_copy")

# Import from pandas DataFrame into Exasol table
with connect(compression=True) as C:
    C.import_from_pandas(pd, "users_copy")
    statement = C.last_statement()

print(f"IMPORTED {statement.rowcount()} rows in {statement.execution_time}s")
