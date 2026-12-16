Import and Export
=================

These examples cover two kinds of import and export:

- **Passing data:** pass data to and from ready-made targets and sources, such as a file or a DataFrame.
- **Using custom code:** use custom code, such as callback functions or parallel processes, to control how the data is transferred.

The examples connect with a small helper, ``connect()``, which is imported from
``examples/_config.py``. Replace the connection arguments with your own, see
:ref:`configuration`. The statements that need the connection are inside the ``with``
block.

.. literalinclude:: ../../../../examples/_config.py
    :language: python
    :start-at: def connect(

.. toctree::
    :maxdepth: 1
    :caption: Passing data

    file
    iterable
    pandas_dataframe
    parquet_file
    polars_dataframe

.. toctree::
    :maxdepth: 1
    :caption: Using custom code

    customization
    http_transport_errors
    parallel
