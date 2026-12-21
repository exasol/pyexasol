"""
HTTP Transport

EXPORT and IMPORT from Exasol to Parquet File(s)
Make sure to enable compression for Wi-Fi connections to improve performance
"""

import tempfile

from pyarrow import parquet as pq

from examples._config import connect

with tempfile.TemporaryDirectory() as directory_path:

    # Export from Exasol table into the temporary directory into a local
    # parquet file. BOOLEAN columns are exported as true/false (not 1/0) so that
    # the files can be imported again with either import, including the native
    # Parquet import, see the commented-out line below.
    with connect(compression=True) as C:
        C.export_to_parquet(
            dst=directory_path,
            query_or_table="users",
            export_params={"boolean": "true/false"},
        )

        statement = C.last_statement()

    parquet_table = pq.read_table(directory_path)
    print(parquet_table.schema)

    print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")

    # Prepare empty table for import. The default CSV streaming import converts
    # types, but the native Parquet import does not, so the column types must
    # match the parquet files. This is why user_rating is declared as DOUBLE here.
    with connect(compression=True) as C:
        C.execute("""
            CREATE OR REPLACE TABLE users_copy
            (
                user_id         DECIMAL(18,0),
                user_name       VARCHAR(255),
                register_dt     DATE,
                last_visit_ts   TIMESTAMP,
                is_female       BOOLEAN,
                user_rating     DOUBLE,
                user_score      DOUBLE,
                status          VARCHAR(50)
            )
        """)

    # import_from_parquet allows for users to specify parquet files in
    # multiple ways; this example usage using a string with a glob pattern is
    # just one of them.
    filepath_glob = f"{directory_path}/*.parquet"
    # Import from temporary directory with a local parquet file into an Exasol
    # table
    with connect(compression=True) as C:
        C.import_from_parquet(
            source=filepath_glob,
            table="users_copy",
            # By default, the CSV streaming import is used. If your database is
            # Exasol 2026.1.0 or newer, you can try out the native Parquet import
            # instead by using:
            # native=True,
        )

        imported_rows = C.execute("SELECT COUNT(*) FROM users_copy").fetchval()

    print(f"IMPORTED {imported_rows} rows")

    # Export from SQL query
    basename_template = "second-export_{i}.parquet"
    with connect(compression=True) as C:
        C.export_to_parquet(
            dst=directory_path,
            query_or_table=(
                "SELECT user_id, user_name FROM users WHERE user_id >= 5000"
            ),
            callback_params={
                # for this example, it is ok if we use a directory where data
                # is already stored
                "existing_data_behavior": "overwrite_or_ignore",
                # for this example, we'd want to change the basename_template
                # so that first exported file is retained
                "basename_template": basename_template,
            },
        )

        statement = C.last_statement()

    second_export = f"{directory_path}/{basename_template.format(i=0)}"
    parquet_table = pq.read_table(second_export)
    print(parquet_table.schema)

    print(f"EXPORTED {statement.rowcount()} rows in {statement.execution_time}s")
