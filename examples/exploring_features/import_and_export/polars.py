"""
HTTP Transport

EXPORT and IMPORT from Exasol to Polars DataFrames
Make sure to enable compression for Wi-Fi connections to improve performance
"""

import examples._config as config
import pyexasol


def connect() -> pyexasol.ExaConnection:
    # Connect with compression enabled
    return pyexasol.connect(
        dsn=config.dsn,
        user=config.user,
        password=config.password,
        schema=config.schema,
        compression=True,
        websocket_sslopt=config.websocket_sslopt,
    )


with connect() as C:
    C.execute("TRUNCATE TABLE users_copy")
    # Export from Exasol table into polars.DataFrame
    df = C.export_to_polars("users")
    statement = C.last_statement()

print(df.describe())
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")

with connect() as C:
    # Import from polars DataFrame into Exasol table
    C.import_from_polars(df, "users_copy")
    # Alternatively use polars LazyFrame the same way
    lf = df.lazy()
    C.import_from_polars(lf, "users_copy")
    statement = C.last_statement()

print(f"IMPORTED {statement.rowcount()} rows in {statement.execution_time}s")

with connect() as C:
    # Export from SQL query
    df = C.export_to_polars(
        "SELECT user_id, user_name FROM users WHERE user_id >= 5000"
    )
    statement = C.last_statement()

print(df.describe())
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")
