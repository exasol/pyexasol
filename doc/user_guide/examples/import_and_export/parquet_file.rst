.. _example_parquet:

Parquet File
============

Usage Notes
"""""""""""

Export
^^^^^^

See :meth:`pyexasol.ExaConnection.export_to_parquet`. This method exports data from an
Exasol database into parquet file(s).

``dst`` is the local directory to write the parquet file(s) to, given as a ``str`` or a
:class:`pathlib.Path`.

    By default, it must not exist yet or must be empty. To export into a directory which
    already contains files, set ``callback_params["existing_data_behavior"]`` to
    ``"overwrite_or_ignore"`` or ``"delete_matching"``. Otherwise, a ``ValueError`` is
    raised before the export starts. Further ``callback_params`` are passed to
    :func:`pyarrow.dataset.write_dataset`.

Import
^^^^^^

See :meth:`pyexasol.ExaConnection.import_from_parquet`. This method imports parquet
file(s) into an Exasol database.

The ``source`` can be:

    - a ``str`` representing a filepath which already contains a glob pattern, as in the
      example below,
    - a ``list[pathlib.Path]`` of specific parquet files to load, or
    - a :class:`pathlib.Path`, which can be either a file or a directory. If it is a
      directory, all files matching the pattern ``*.parquet`` are processed.

``import_from_parquet`` has two backends, the CSV streaming import and the native
Parquet import. The CSV streaming import is the default. The native Parquet import is
opt-in with ``native=True`` and requires Exasol 2026.1.0 or newer, see the
:ref:`note on the variants page <parquet_import_note>`.

.. _parquet_import_differences:

Backend Differences
~~~~~~~~~~~~~~~~~~~

The native Parquet import (``native=True``) behaves differently from the CSV streaming
import (the default), so code that works with one can fail with the other. Adapt your
code before you opt in to the native Parquet import.

.. list-table::
   :header-rows: 1
   :widths: 20 40 40

   * - Topic
     - Native Parquet import
     - CSV streaming import
   * - Type conversion
     - None. The Parquet types must match the table, see :ref:`parquet_types`.
     - The database converts the CSV values to the column types.
   * - ``callback_params``
     - Only ``max_files_per_batch``, see :ref:`parquet_callback_params`.
     - Arguments of
       `parquet.ParquetFile.iter_batches <https://arrow.apache.org/docs/python/generated/pyarrow.parquet.ParquetFile.html#pyarrow.parquet.ParquetFile.iter_batches>`__.
       ``max_files_per_batch`` is removed from them first, so it has no effect and
       raises no error.
   * - ``import_params``
     - Only those of the Parquet
       :class:`~pyexasol.query_builders.parquet.builders.ImportBuilder`, see
       :ref:`parquet_parameters`.
     - Only those of the CSV
       :class:`~pyexasol.query_builders.csv.builders.ImportBuilder`, see
       :ref:`csv_parameters`.
   * - Statements
     - One ``IMPORT`` per batch of files, see :ref:`parquet_serving_batches`.
     - A single ``IMPORT`` for all files.
   * - :meth:`~pyexasol.ExaConnection.last_statement`
     - More complicated, see :ref:`parquet_autocommit`.
     - Always the total ``rowcount()`` and ``execution_time``.

.. _parquet_types:

Types
+++++

The native Parquet import (``native=True``) does not convert types, so the Parquet column types must match
the types declared for the table. For example:

- A ``double`` cannot be imported into a ``DECIMAL`` column. Declare the column as
  ``DOUBLE`` instead, as in the example below.
- A ``boolean`` must be stored as ``true``/``false``. It cannot be stored as ``1``/``0``,
  which is read as ``int64``.

  - If the Parquet files come from :meth:`~pyexasol.ExaConnection.export_to_parquet`,
    ``BOOLEAN`` columns are exported as ``1``/``0`` by default. To export them as
    ``true``/``false`` instead, use ``export_params={"boolean": "true/false"}``.

.. _parquet_autocommit:

Autocommit
++++++++++

The native Parquet import (``native=True``) runs one ``IMPORT`` per batch, so the transaction behavior and
:meth:`~pyexasol.ExaConnection.last_statement` depend on autocommit and on the number of
batches.

.. rubric:: Autocommit on

.. list-table::
   :header-rows: 1

   * - Batches
     - Transaction
     - ``last_statement()``
   * - One
     - A single ``IMPORT`` is atomic, so no transaction is started.
     - The ``IMPORT``, with the total ``rowcount()`` and ``execution_time``.
   * - Several
     - All batches run in one transaction. It is committed after the last batch. If any
       batch fails, all batches are rolled back, so nothing is imported. Autocommit is
       switched back on afterward.
     - The ``COMMIT``, so ``rowcount()`` is 0.

.. rubric:: Autocommit off

.. list-table::
   :header-rows: 1

   * - Batches
     - Transaction
     - ``last_statement()``
   * - One
     - Nothing is committed or rolled back for you. A single ``IMPORT`` is atomic, so a
       failure adds no rows to your open transaction.
     - The ``IMPORT``, with the total ``rowcount()`` and ``execution_time``.
   * - Several
     - Nothing is committed or rolled back for you. If a later batch fails, the earlier
       batches stay in your open transaction, so roll back to discard them.
     - The last batch's ``IMPORT``, so ``rowcount()`` only covers that batch.

With several batches, do not rely on ``last_statement()`` for the number of imported
rows. Count the rows in the table instead.

Example
"""""""

.. note::

   The example uses a temporary directory, which is removed automatically, so that the
   export and the import can run one after the other without leaving anything behind.
   For your own use case, you may want a permanent, empty directory instead, for example a
   path such as ``"/data/users_parquet"`` passed in place of ``directory_path``.

.. literalinclude:: ../../../../examples/features/import_and_export/parquet_file.py
    :language: python
