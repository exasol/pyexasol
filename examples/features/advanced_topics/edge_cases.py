"""
Try to read and write minimum and maximum possible values, test various edge cases
"""

import pprint

from examples._config import connect
from examples._sample_values import edge_cases
from pyexasol.data_types import convert_websocket_to_python

printer = pprint.PrettyPrinter(indent=4, width=140)

insert_q = "INSERT INTO edge_case VALUES ({dec36_0!d}, {dec36_36!d}, {dbl!f}, {bl}, {dt}, {ts}, {var100}, {var2000000})"

select_q = "SELECT dec36_0, dec36_36, dbl, bl, dt, ts, var100, LENGTH(var2000000) AS len_var FROM edge_case"

# A query with a 2 MB value repeated five times, to exceed the size of a normal request
large_query = "SELECT {val1} AS val1, {val2} AS val2, {val3} AS val3, {val4} AS val4, {val5} AS val5"
large_query_params = {
    "val1": edge_cases[0]["var2000000"],
    "val2": edge_cases[0]["var2000000"],
    "val3": edge_cases[0]["var2000000"],
    "val4": edge_cases[0]["var2000000"],
    "val5": edge_cases[0]["var2000000"],
}

with connect() as C:
    C.execute("TRUNCATE TABLE edge_case")

    # Insert (test formatting)
    C.execute(insert_q, edge_cases[0])
    C.execute(insert_q, edge_cases[1])
    C.execute(insert_q, edge_cases[2])

    # Select and fetch
    stmt = C.execute(select_q)
    printer.pprint(stmt.fetchall())

    # Fetch the same rows again, converted by "convert_websocket_to_python"
    C.options["fetch_mapper"] = convert_websocket_to_python

    # Select and fetch
    stmt = C.execute(select_q)
    printer.pprint(stmt.fetchall())

    # Import and export
    edge_tuples = C.execute("SELECT * FROM edge_case").fetchall()

    C.execute("TRUNCATE TABLE edge_case")

    C.import_from_iterable(edge_tuples, "edge_case")
    stmt = C.last_statement()
    print(f"IMPORTED {stmt.rowcount()} rows in {stmt.execution_time}s")

    res = C.export_to_list(select_q)
    stmt = C.last_statement()
    print(f"EXPORTED {stmt.rowcount()} rows in {stmt.execution_time}s")
    printer.pprint(res)

    # resultSetHandle and data in the same response
    stmt = C.execute(
        "SELECT a.* FROM edge_case a, edge_case b, edge_case c, edge_case d"
    )
    print(f"Rows total: {stmt.num_rows_total}, rows chunk: {stmt.num_rows_chunk}")
    print(f"Rows actually returned {sum(1 for _ in stmt)}")

    # Very large query
    stmt = C.execute(large_query, large_query_params)

    print(f"Query length: {len(stmt.query)}, executed in {stmt.execution_time:.2f}s")
    print(f"Result column length: {len(stmt.fetchone()[0])}")

# Very large query with compression
with connect(compression=True, encryption=True) as C:
    stmt = C.execute(large_query, large_query_params)

    print(f"Query length: {len(stmt.query)}, executed in {stmt.execution_time:.2f}s")
    print(f"Result column length: {len(stmt.fetchone()[0])}")
