.. _example_polars:

Polars DataFrame
================

By default, ``import_from_polars()`` writes dates as ``YYYY-MM-DD`` and
timestamps as ``YYYY-MM-DD HH:MM:SS.ffffff``. It converts timezone-aware
timestamps to UTC before formatting and leaves naive timestamps unchanged.
Nanosecond columns use nine fractional digits for the whole frame. For
``TIMESTAMP WITH LOCAL TIME ZONE``, set ``target_time_zone`` in ``callback_params``
to the session time zone (for example, ``Europe/Berlin``). If a zoned value falls
in a repeated local hour and the CSV format cannot distinguish its offset,
the callback raises ``ValueError`` before writing CSV.
Use a UTC session and the default UTC target to preserve both instants.
Use ``date_format`` and ``datetime_format`` in ``callback_params`` to override
the formats.

For a complete, runnable example, see `polars_dataframe.py
<https://github.com/exasol/pyexasol/blob/master/examples/features/import_and_export/polars_dataframe.py>`__.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :caption: Imports
    :start-at: from examples._config import connect
    :end-at: from examples._config import connect

Export
""""""
See :meth:`pyexasol.ExaConnection.export_to_polars`.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Export from Exasol table into polars.DataFrame
    :end-before: # Prepare empty table


Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_polars`.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Prepare empty table
    :end-at: print(f"IMPORTED

A ``LazyFrame`` can be imported the same way.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :start-at: # Alternatively use polars LazyFrame the same way
    :end-at: print(f"IMPORTED
