.. _examples:

Examples
========

.. toctree::
    :maxdepth: 2

    basic_sql_operations
    import_and_export/index
    json_libraries
    advanced_topics

Preparation
-----------

Some basic preparation steps are required to see examples in action.

1. Install PyExasol with :ref:`optional_dependencies`.
2. Download the `PyExasol source code <https://github.com/exasol/pyexasol/>`__.
3. Make sure you have installed or access to an Exasol database and have created a dedicated schema for testing. For **testing** purposes, you may use

  - the free `Exasol Personal Edition <https://www.exasol.com/personal/>`__
  - `exasol/docker-db <https://hub.docker.com/r/exasol/docker-db/tags>`__, which can be easily accessed by using `poetry run -- nox -s db:start`

4. Open the ``/examples/`` directory and edit the file ``_config.py``. Input your Exasol credentials.
5. Run this script to prepare data set for testing:

    .. code-block:: bash

        python examples/create_example_data.py

That's all. Now, you may run examples in any order like common Python scripts, e.g.:

    .. code-block:: bash

        python examples/features/basic_sql_operations/connect_and_query.py

To run all of the examples, you can use this nox session:

    .. code-block:: bash

        poetry run -- nox -s run:examples
