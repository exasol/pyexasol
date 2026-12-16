"""
Snapshot transactions
Explanations about locks: https://exasol.my.site.com/s/article/WAIT-FOR-COMMIT-on-SELECT-statement?language=en_US
"""

import pprint

from examples._config import connect

printer = pprint.PrettyPrinter(indent=4, width=140)

# First connection, read first table, update second table
C1 = connect()
C1.set_autocommit(False)

C1.execute("SELECT * FROM TAB1")
C1.execute("INSERT INTO TAB2 VALUES (1)")

# Second connection, update first table
C2 = connect()
C2.set_autocommit(False)

C2.execute("INSERT INTO TAB1 VALUES(1)")
C2.commit()

# Third connection, read second table
# snapshot_transactions=True avoids waiting for locks held by other sessions
C3 = connect(
    snapshot_transactions=True,
    debug=True,
)

# Exasol locks on this query without snapshot transactions
stmt = C3.execute(
    "SELECT column_name, column_type FROM EXA_ALL_COLUMNS WHERE column_schema=CURRENT_SCHEMA AND column_table='TAB2'"
)
printer.pprint(stmt.fetchall())
