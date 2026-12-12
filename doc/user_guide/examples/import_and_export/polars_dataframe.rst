.. _example_polars:

Polars DataFrame
================

By default, ``import_from_polars()`` writes dates as ``YYYY-MM-DD`` and
timestamps as ``YYYY-MM-DD HH:MM:SS.ffffff``. It converts timezone-aware
timestamps to UTC before formatting and leaves naive timestamps unchanged.
Use ``date_format`` and ``datetime_format`` in ``callback_params`` to override
the formats.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :caption: IMPORT / EXPORT to and from polars.DataFrame
