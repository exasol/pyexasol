"""
JSON library "rapidjson"
"""

import pprint

from examples._config import connect
from examples._sample_values import edge_cases
from pyexasol.data_types import convert_websocket_to_python

printer = pprint.PrettyPrinter(indent=4, width=140)

insert_q = "INSERT INTO edge_case VALUES ({dec36_0!d}, {dec36_36!d}, {dbl!f}, {bl}, {dt}, {ts}, {var100}, {var2000000})"

select_q = "SELECT dec36_0, dec36_36, dbl, bl, dt, ts, var100, LENGTH(var2000000) AS len_var FROM edge_case"


# Basic connect
with connect(json_lib="rapidjson") as C:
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
    results = stmt.fetchall()
printer.pprint(results)
