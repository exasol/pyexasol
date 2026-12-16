Getting Started
===============

Welcome to PyExasol
-------------------

PyExasol is the officially supported Python connector that revolutionizes how users
interact with Exasol databases. This powerful tool is specifically designed to handle
massive volumes of data with efficiency, providing a performance boost over traditional ODBC/JDBC solutions.

Why Choose PyExasol?
--------------------
* Easy and fast access to Exasol from Python
* Bulk import and export from/to :ref:`pandas <pandas_export_import>`, :ref:`parquet <parquet_export_import>`, and :ref:`polars <polars_export_import>` to Exasol
* Exasol UDF debugging support

Prerequisites
-------------

- Exasol >= 8
- Python >= 3.11.5

.. _optional_dependencies:

Optional Dependencies
^^^^^^^^^^^^^^^^^^^^^

- ``orjson`` is required for ``json_lib=orjson`` to improve JSON parsing performance
- ``pandas`` is required for :ref:`importing_and_exporting_data` functions working with :class:`pandas.DataFrame`
- ``polars`` is required for :ref:`importing_and_exporting_data` functions working with :class:`polars.DataFrame`
- ``pyarrow`` is required for :ref:`importing_and_exporting_data` functions working with :class:`pyarrow.parquet`
- ``pproxy`` is used in the :ref:`examples` to test an HTTP proxy
- ``rapidjson`` is required for ``json_lib=rapidjson`` to improve JSON parsing performance
- ``ujson`` is required for ``json_lib=ujson`` to improve JSON parsing performance


Installing
----------

`PyExasol is distributed through PyPI <https://pypi.org/project/pyexasol/>`__. It can be installed via pip, poetry, or any other compatible dependency management tool:

.. code-block:: bash

   pip install pyexasol

To install with optional dependencies, use:

.. code-block:: bash

   pip install pyexasol[<optional-package-name>]

For a list of optional dependencies, see :ref:`optional_dependencies`.

First Steps
-----------

For a user's first steps, it is recommended to try out running basic queries and exporting data from an Exasol table well-known Python packages, like pandas or polars.

.. note::
    Before running these examples, complete the preparation steps in :ref:`examples`,
    including creating the example data.

.. note::
    These examples are written assuming a newly installed or otherwise safe-to-test
    Exasol database. If that is not the case, it is recommended, in particular with the
    export examples, to check the :ref:`API` and your to-be-queried table to ensure that
    the output you will receive is as desired (and not, i.e. millions of rows).

Run basic query
^^^^^^^^^^^^^^^
.. note::
    For more options when running a basic query, check out :class:`pyexasol.ExaStatement`,
    which is the returned object from :func:`C.execute()`.


.. literalinclude:: ../../examples/getting_started/basic_query.py
   :language: python3
   :caption: examples/getting_started/basic_query.py

Export data into a DataFrame
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Using pandas
""""""""""""

.. literalinclude:: ../../examples/getting_started/export_to_pandas.py
   :language: python3
   :caption: examples/getting_started/export_to_pandas.py

Using parquet
"""""""""""""

.. literalinclude:: ../../examples/getting_started/export_to_parquet.py
   :language: python3
   :caption: examples/getting_started/export_to_parquet.py

Using polars
""""""""""""

.. literalinclude:: ../../examples/getting_started/export_to_polars.py
   :language: python3
   :caption: examples/getting_started/export_to_polars.py

Telemetry
---------

Exasol software includes services that allow installations to check for available
updates and to provide anonymized usage information. These services help ensure that
software remains up to date and enable Exasol to better understand how its publicly
available software is used in practice, improve product quality, prioritize features,
and estimate the size of its active user base. For more information, please refer to
`Exasol's Privacy Policy <https://www.exasol.com/privacy-policy/>`_.

To disable telemetry, you can set the environment variable ``EXASOL_TELEMETRY_DISABLE``
(any value will work).

Diving Deeper
-------------

The PyExasol documentation covers many topics at different levels of experience:

* For configuring usage of PyExasol, see :ref:`configuration`.
* For more useful starting tips and examples, see :ref:`examples` and :ref:`features`.
* For an overview of the API, check out the :ref:`API` page.
* As a user's needs with PyExasol become more advanced, check out the :ref:`advanced_topics`.
