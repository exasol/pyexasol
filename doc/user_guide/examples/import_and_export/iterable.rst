.. _example_iterable:

Iterable
========

For a complete, runnable example, see `iterable.py
<https://github.com/exasol/pyexasol/blob/master/examples/features/import_and_export/iterable.py>`__.

.. literalinclude:: ../../../../examples/features/import_and_export/iterable.py
    :language: python
    :caption: Imports
    :start-at: from examples._config import connect
    :end-at: from examples._config import connect

Export
""""""
See :meth:`pyexasol.ExaConnection.export_to_list`. The source can be a table or a SQL query.

.. literalinclude:: ../../../../examples/features/import_and_export/iterable.py
    :language: python
    :start-at: # Export to list
    :end-at: print(f"EXPORTED


Import
""""""
See :meth:`pyexasol.ExaConnection.import_from_iterable`. Any iterable can be imported,
such as a list of tuples or a generator. A generator is suitable for very big imports,
as long as it returns rows one-by-one and does not run out of memory.

.. literalinclude:: ../../../../examples/features/import_and_export/iterable.py
    :language: python
    :start-at: # Prepare empty table
    :end-at: print(f"IMPORTED
