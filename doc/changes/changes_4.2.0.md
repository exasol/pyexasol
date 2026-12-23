# 4.2.0 - 2026-12-21

## Summary

In this release, the following changes were made:

* The minimum supported Python version is now 3.11.5, as later `soupsieve` versions, needed to resolve a reported vulnerability, no longer support older versions.
* An unknown key in `import_params` / `export_params` of `ExaConnection.import_parallel` and `export_parallel` now raises `pydantic.ValidationError` (a `ValueError`) instead of `TypeError`, because the parameters are now validated by `ImportBuilder` / `ExportBuilder`. Code that catches `TypeError` for this case must catch `pydantic.ValidationError` instead. Invalid values already raised `pydantic.ValidationError`. Keys that collide with arguments the method passes to the builder itself (such as `compression`, `table` or `query_or_table`) still raise `TypeError`.
* `import_from_parquet()` now resolves the source files and checks them for nested columns before starting the import, for both import paths. These problems now raise a `ValueError` directly instead of an `ExaImportError` wrapping it, so code that catches `ExaImportError` for them must also catch `ValueError`. The benefit is that they are found before any data is imported.
* `import_from_parquet()` has a new, opt-in native Parquet import (`native=True`) for Exasol 2026.1.0 or newer.
  * With `native=True`, PyExasol serves each local Parquet file to the database through its own tunnel, and the database reads and loads it directly, instead of PyArrow reading the file and converting it to CSV text.
  * The native import behaves differently. For example, it does not include database type conversion, and it handles transactions and autocommit differently. To use it, please check the [Backend Differences](https://exasol.github.io/pyexasol/master/user_guide/examples/import_and_export/parquet_file.html#backend-differences) and adapt your code.

### Deprecations

The following are deprecated and each emits a `PyexasolDeprecationWarning`. They remain available for backwards compatibility but will be removed in a future release:

| Deprecated                                             | Replacement                                                                |
|--------------------------------------------------------|----------------------------------------------------------------------------|
| `pyexasol.http_transport.SqlQuery`                     | `ImportBuilder` / `ExportBuilder` (`pyexasol.query_builders.csv.builders`) |
| `pyexasol.http_transport.ImportQuery`                  | `ImportBuilder` (`pyexasol.query_builders.csv.builders`)                   |
| `pyexasol.http_transport.ExportQuery`                  | `ExportBuilder` (`pyexasol.query_builders.csv.builders`)                   |
| `pyexasol.http_transport.ExaSQLImportThread`           | `ExaSQLThread(query_builder=ImportBuilder(...))`                           |
| `pyexasol.http_transport.ExaSQLExportThread`           | `ExaSQLThread(query_builder=ExportBuilder(...))`                           |
| `pyexasol.callback.get_parquet_files`                  | `pyexasol.transport.parquet.importer.get_parquet_files`                    |

The classes in `pyexasol/http_transport.py` are thin wrappers around the new builders. The builders perform the same function with additional Pydantic validation.

## Security Issues

This release fixes vulnerabilities by updating dependencies:

| Dependency | Vulnerability | Affected | Fixed in |
|------------|---------------|----------|----------|
| filelock | CVE-2026-144333 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144334 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144335 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144336 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144338 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144339 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144340 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144342 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144349 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144350 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144351 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144352 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144353 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144381 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144382 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144383 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144384 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144385 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144386 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144387 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144388 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144389 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144391 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144392 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144393 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144394 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144395 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144403 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144404 | 4.2.4 | 4.3.0 |
| filelock | CVE-2026-144405 | 4.2.4 | 4.2.12 |
| soupsieve | CVE-2026-126190 | 2.10 | 4.0.0 |
| soupsieve | CVE-2026-126191 | 2.10 | 3.0.2 |
| soupsieve | CVE-2026-126193 | 2.10 | 3.0.2 |
| tornado | CVE-2026-126347 | 6.6 | 6.6.1 |

## Features

* #394:
  * Extracted the tunnel server code from `http_transport.py` into the new `ExaTunnelServer` in `pyexasol/transport/tunnel_server.py`, so other transports can share it with the existing one. It provides the `exa_address` property and the `serve_first_client()` method, which `ExaHttpThread` now uses
  * Added `ExaParquetHttpThread`, which serves a single local Parquet file to Exasol through an HTTP tunnel, including HTTP range requests
  * Added native Parquet import to `import_from_parquet()` for Exasol >= 2026.1.0.
  * Added `ExaNativeParquetImportError`, a subclass of `ExaImportError` raised when a native Parquet import fails. Its message names the files of the failed batch.

## Refactorings

* #385: Deprecated `SqlQuery`, `ImportQuery`, `ExportQuery`, `ExaSQLImportThread` and `ExaSQLExportThread` in favor of the builders and `ExaSQLThread`
* #389:
  * `ExaConnection.import_parallel` and `export_parallel` now use `ImportBuilder` and `ExportBuilder` directly, instead of the deprecated `ExaSQLImportThread` and `ExaSQLExportThread`
  * An unknown key in `import_params` / `export_params` of these methods now raises `pydantic.ValidationError` instead of `TypeError`, see the Summary
  * `export_parallel` no longer fails when `query_or_table` is a `(schema, table)` tuple and `query_params` is given. Like `export_to_callback`, it only formats `query_or_table` with `query_params` when it is a string
* #484: Dropped support for Python versions < 3.11.5
* #394:
  * Moved `get_parquet_files` from `pyexasol/callback.py` to `pyexasol/transport/parquet/importer.py`, where `ensure_no_nested_columns` is also defined. The old import path still works but is deprecated.
  * `import_from_parquet()` now resolves the source files and checks them for nested columns before the transport starts.
* #395: Moved the import and export examples to `examples/features/import_and_export/` and renamed them (e.g. `b01_pandas.py` is now `pandas_dataframe.py`, the parallel ones are in the `parallel/` subdirectory). Modernized them with context managers.
* #493: Moved the remaining examples into appropriate subdirectories of `examples/` and updated to exasol-toolbox 13.0.0
* #495: Modernized the examples to use context managers, share a `connect()` helper function, and share data
* #510: Made the native Parquet import of `import_from_parquet()` opt-in

## Documentation

* #370: Documented the row separator required when importing files with `CRLF` line endings
* #474: Added links to import/export parameters in user guide for all callback variants
* #395: The import and export sections of the user guide now include code from the runnable examples instead of untested hand-written snippets.
* #491: Split the user guide's examples page into sub-pages
* #493: Split the user guide's API reference into sub-pages per class
* #506: Restructured the import and export documentation: grouped the CSV pages under "CSV Streaming" and moved the per-variant usage notes into the example pages
* #395:
  * Added a "Parquet File Serving" section to the user guide
  * Documented the differences between the native Parquet import and the CSV streaming import
  * Added a "Native Parquet Threading" page to the developer guide
  * Renamed the "Import and Export Threading" page of the developer guide to "CSV Streaming Threading" and renamed the threading pages' files to match their titles
* #510: Updated the Parquet documentation and example to describe the native Parquet import as opt-in

## Dependency Updates

### `main`

* Updated dependency `cryptography:50.0.2` to `51.0.0`
* Updated dependency `packaging:26.3` to `26.4`
* Updated dependency `pyarrow:26.0.0` to `26.0.1`
* Updated dependency `pydantic:2.14.1` to `2.14.4`
* Updated dependency `pytest-benchmark:5.3.0` to `5.3.1`
* Updated dependency `python-rapidjson:1.25` to `1.26`

### `dev`

* Updated dependency `exasol-toolbox:12.0.0` to `13.0.0`
* Updated dependency `pytest:9.1.1` to `9.2.0`
