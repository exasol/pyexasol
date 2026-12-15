"""
Sample values shared by several examples: minimum and maximum possible values and other edge cases.

The queries that use them are kept in each example.

Used by the `json_libraries` examples and by `features/advanced_topics/edge_cases.py`.
Not an example itself, so it is kept outside of `features`.
"""

import decimal
from typing import Any

edge_cases: list[dict[str, Any]] = [
    # Biggest values
    {
        "dec36_0": decimal.Decimal("+" + ("9" * 36)),
        "dec36_36": decimal.Decimal("+0." + ("9" * 36)),
        "dbl": 1.7e308,
        "bl": True,
        "dt": "9999-12-31",
        "ts": "9999-12-31 23:59:59.999",
        "var100": "ひ" * 100,
        "var2000000": "ひ" * 2000000,
    },
    # Smallest values
    {
        "dec36_0": decimal.Decimal("-" + ("9" * 36)),
        "dec36_36": decimal.Decimal("-0." + ("9" * 36)),
        "dbl": -1.7e308,
        "bl": False,
        "dt": "0001-01-01",
        "ts": "0001-01-01 00:00:00",
        "var100": "",
        "var2000000": "ひ",
    },
    # All nulls
    {
        "dec36_0": None,
        "dec36_36": None,
        "dbl": None,
        "bl": None,
        "dt": None,
        "ts": None,
        "var100": None,
        "var2000000": None,
    },
]
