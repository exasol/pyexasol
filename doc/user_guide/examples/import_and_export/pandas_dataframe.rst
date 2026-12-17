.. _example_pandas:

Pandas DataFrame
================

For a complete, runnable example, see `pandas_dataframe.py
<https://github.com/exasol/pyexasol/blob/master/examples/features/import_and_export/pandas_dataframe.py>`__.

.. literalinclude:: ../../../../examples/features/import_and_export/pandas_dataframe.py
    :language: python
    :caption: Imports
    :start-at: from examples._config import connect
    :end-at: from examples._config import connect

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
