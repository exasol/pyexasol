"""
HTTP Transport

EXPORT and IMPORT from Exasol to Pandas DataFrames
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


# Prepare empty table
with connect() as C:
    C.execute("TRUNCATE TABLE users_copy")

# Export from Exasol table into pandas.DataFrame
with connect() as C:
    pd = C.export_to_pandas("users")
    statement = C.last_statement()

pd.info()
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")

# Import from pandas DataFrame into Exasol table
with connect() as C:
    C.import_from_pandas(pd, "users_copy")
    statement = C.last_statement()

print(f"IMPORTED {statement.rowcount()} rows in {statement.execution_time}s")

# Export from SQL query
with connect() as C:
    pd = C.export_to_pandas(
        "SELECT user_id, user_name FROM users WHERE user_id >= 5000"
    )
    statement = C.last_statement()

pd.info()
print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")
