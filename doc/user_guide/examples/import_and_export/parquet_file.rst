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

.. _native_parquet_import:

On Exasol 2026.1.0 and newer, the native Parquet import is the default.

    Pass ``native=False`` to use the callback-based import instead, which streams CSV and
    converts types through CSV. See :meth:`pyexasol.ExaConnection.import_from_parquet` for
    all differences.

    The native import does not convert between types, so the Parquet column types must
    match the table (e.g. a Parquet double cannot be imported into a ``DECIMAL``
    column). This also applies to ``BOOLEAN`` columns: ``export_to_parquet`` exports
    them as ``1``/``0`` by default, which are read as ``int64`` and cannot be imported
    into a ``BOOLEAN`` column. Export them as ``true``/``false`` instead, using
    ``export_params={"boolean": "true/false"}``.

    The native import imports the files in batches of ``max_files_per_batch``
    (default 1), the only ``callback_params`` key it accepts.

Example
"""""""

.. note::

   The example uses a temporary directory, which is removed automatically, so that the
   export and the import can run one after the other without leaving anything behind.
   For your own use case, you may want a permanent, empty directory instead, for example a
   path such as ``"/data/users_parquet"`` passed in place of ``directory_path``.

.. literalinclude:: ../../../../examples/features/import_and_export/parquet_file.py
    :language: python
