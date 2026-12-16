.. _example_pandas:

Pandas DataFrame
================

Export
""""""
See :meth:`pyexasol.ExaConnection.export_to_pandas`.

.. literalinclude:: ../../../../examples/features/import_and_export/pandas_dataframe.py
    :language: python
    :start-at: # Export from Exasol table into pandas.DataFrame
    :end-before: # Prepare empty table


Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_pandas`.

.. literalinclude:: ../../../../examples/features/import_and_export/pandas_dataframe.py
    :language: python
    :start-at: # Prepare empty table
    :end-at: print(f"IMPORTED
