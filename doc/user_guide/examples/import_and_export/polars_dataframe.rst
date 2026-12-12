.. _example_polars:

Polars DataFrame
================

By default, ``import_from_polars()`` writes dates as ``YYYY-MM-DD`` and
timestamps as ``YYYY-MM-DD HH:MM:SS.ffffff``. It converts timezone-aware
timestamps to UTC before formatting and leaves naive timestamps unchanged.
Nanosecond columns use nine fractional digits for the whole frame. For
``TIMESTAMP WITH LOCAL TIME ZONE``, set ``target_time_zone`` in ``callback_params``
to the session time zone (for example, ``Europe/Berlin``).
Use ``date_format`` and ``datetime_format`` in ``callback_params`` to override
the formats.

.. literalinclude:: ../../../../examples/features/import_and_export/polars_dataframe.py
    :language: python
    :caption: IMPORT / EXPORT to and from polars.DataFrame
