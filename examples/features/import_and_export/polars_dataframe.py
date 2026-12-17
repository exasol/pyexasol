"""
HTTP Transport

EXPORT and IMPORT from Exasol to Polars DataFrames
Make sure to enable compression for Wi-Fi connections to improve performance
"""

from examples._config import connect

# Export from Exasol table into polars.DataFrame
with connect(compression=True) as C:
    df = C.export_to_polars("users")
    statement = C.last_statement()

print(df.describe())
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")

# Export from SQL query
with connect(compression=True) as C:
    query_df = C.export_to_polars(
        "SELECT user_id, user_name FROM users WHERE user_id >= 5000"
    )
    statement = C.last_statement()

print(query_df.describe())
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")

# Prepare empty table
with connect(compression=True) as C:
    C.execute("TRUNCATE TABLE users_copy")

# Import from polars DataFrame into Exasol table
with connect(compression=True) as C:
    C.import_from_polars(df, "users_copy")
    statement = C.last_statement()

print(f"IMPORTED {statement.rowcount()} rows in {statement.execution_time}s")

# Alternatively use polars LazyFrame the same way (this appends to the rows imported above)
lf = df.lazy()
with connect(compression=True) as C:
    C.import_from_polars(lf, "users_copy")
    statement = C.last_statement()

print(f"IMPORTED {statement.rowcount()} rows in {statement.execution_time}s")
