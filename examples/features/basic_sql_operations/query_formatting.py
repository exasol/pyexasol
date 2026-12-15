"""
Format values and identifiers using query_params and pyexasol formatter
"""

import pprint

import examples._config as config
from examples._config import connect

printer = pprint.PrettyPrinter(indent=4, width=40)

# SQL with formatting
params = {
    "random_value": "abc",
    "null_value": None,
    "table_name_1": "users",
    "table_name_2": (config.SCHEMA, "PAYMENTS"),
    "user_rating": "0.5",
    "user_score": 1e1,
    "is_female": "TRUE",
    "user_statuses": ["ACTIVE", "PASSIVE", "SUSPENDED"],
    "exclude_user_score": [10, 20],
    "limit": 10,
}

query = """
    SELECT {random_value} AS random_value, {null_value} AS null_value, u.user_id, sum(gross_amt) AS gross_amt
    FROM {table_name_1!i} u
        JOIN {table_name_2!q} p ON (u.user_id=p.user_id)
    WHERE u.user_rating >= {user_rating!d}
        AND u.user_score > {user_score!f}
        AND u.is_female IS {is_female!r}
        AND u.status IN ({user_statuses})
        AND u.user_rating NOT IN ({exclude_user_score!d})
    GROUP BY 1,2,3
    ORDER BY 4 DESC
    LIMIT {limit!d}
"""

with connect() as C:
    stmt = C.execute(query, params)
    print(stmt.query)
    printer.pprint(stmt.fetchall())
