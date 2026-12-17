.. _example_customization:

Custom Functions
================

Usage Notes
"""""""""""

A full collection of pre-defined callback functions is available in the
:py:mod:`pyexasol.callback` module. Their usage by the
:class:`pyexasol.ExaConnection` class is documented in the :ref:`Variants` section.

Export
^^^^^^

See :meth:`pyexasol.ExaConnection.export_to_callback`. This method exports data from an
Exasol database to a user-defined callback function and returns the result of that
function.

Import
^^^^^^

See :meth:`pyexasol.ExaConnection.import_from_callback`. This method imports data into an
Exasol database from a user-defined callback function.

Examples
""""""""

.. literalinclude:: ../../../../examples/features/import_and_export/customization.py
    :language: python
    :caption: Imports
    :start-at: import os
    :end-at: from examples._config import connect

Callbacks
^^^^^^^^^

The export callback keeps the first two lines of the exported CSV stream and discards
the rest. The import callback writes lines into the pipe for ``IMPORT``.

.. literalinclude:: ../../../../examples/features/import_and_export/customization.py
    :language: python
    :start-at: # Export to custom callback
    :end-at: print(f"IMPORTED

Compression and Encoding
^^^^^^^^^^^^^^^^^^^^^^^^

.. note::

   The examples below use temporary files, which are removed automatically, so that each
   export and import can run one after the other without leaving anything behind. For
   your own use case, you may want a permanent file instead, passed in place of ``file``.

.. literalinclude:: ../../../../examples/features/import_and_export/customization.py
    :language: python
    :start-at: # Export as gzipped file
    :end-before: # Custom columns list for EXPORT

Columns and Formatting
^^^^^^^^^^^^^^^^^^^^^^

.. literalinclude:: ../../../../examples/features/import_and_export/customization.py
    :language: python
    :start-at: # Custom columns list for EXPORT
