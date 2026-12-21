.. _parquet_parameters:

Parameters
==========

The native Parquet import accepts a different set of parameters than the CSV variants.
Unknown keys are rejected with a ``pydantic.ValidationError``.

.. _parquet_callback_params:

``callback_params``
-------------------

Only one key is supported:

.. list-table::
   :header-rows: 1

   * - Name
     - Sample value
     - Description
   * - ``max_files_per_batch``
     - ``4``
     - Maximum number of files that are imported by one ``IMPORT`` statement, as an
       integer of at least ``1``. Defaults to ``1``. See :ref:`parquet_serving_batches`.

.. _parquet_import_params:

``import_params``
-----------------

These parameters are given as a dictionary, like
``import_params = {"max_rows": 1000, "parquet_skip_cols": ["1", "3..4"]}``. When the
code is executed, they are validated using
``pyexasol.query_builders.parquet.builders.ImportBuilder``.

Please refer to the Exasol User Manual to learn more about:

* `IMPORT query parameters <https://docs.exasol.com/db/latest/sql/import.htm>`__

.. list-table::
   :header-rows: 1

   * - Name
     - Sample value
     - Description
   * - ``comment``
     - ``"This is a query description"``
     - Add a comment before the beginning of the query. See :ref:`parquet_comment`.
   * - ``max_batch_fetch_size``
     - ``65536``
     - Number of rows Exasol reads from the file per batch, greater than ``0``.
   * - ``max_concurrent_reads``
     - ``1``
     - Only ``1`` is allowed, as each tunnel serves a single connection.
   * - ``max_connections``
     - ``1``
     - Only ``1`` is allowed, as each tunnel serves a single connection.
   * - ``max_rows``
     - ``1000``
     - Maximum number of rows to import from a file, greater than ``0``.
   * - ``parquet_skip_cols``
     - ``["1", "3..4"]``
     - List of 0-based file column numbers or ranges (including the end) which are not
       imported. They are also excluded from the check for nested columns. A single
       string is rejected, use a list.

.. _parquet_comment:

Comment
-------

For any ``import_from_parquet`` call, you can add a comment that will be inserted before
the beginning of the query. With several batches, it is inserted into the ``IMPORT``
statement of each batch.

This can be used for profiling and auditing. Example:

.. code-block:: python

    connection.import_from_parquet(
        "/test/my_file.parquet",
        "users",
        import_params={
            "comment": (
                "This comment will be inserted before the query. "
                "This query is importing users from Parquet."
            )
        }
    )

The comment is inserted as a block comment (``/* <comment> */``). The block comment
closing sequence (``*/``) must not be used inside the comment.
