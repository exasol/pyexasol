"""
Transactions
"""

from examples._config import connect

# Connect with autocommit OFF
with connect(autocommit=False) as C:
    # Another way to change autocommit after connection
    C.set_autocommit(False)

    stmt = C.execute("TRUNCATE TABLE users")
    print(f"Truncate affected {stmt.rowcount()} rows")

    C.rollback()
    print("Truncate was rolled back")

    stmt = C.execute("SELECT count(*) FROM users")
    print(f"Select affected {stmt.fetchval()} rows")

    C.commit()
    print("Select was committed")
