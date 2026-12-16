.. _example_polars:

Polars DataFrame
================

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
