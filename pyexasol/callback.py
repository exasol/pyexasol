"""
Collection of basic callbacks for import / export functions
You may write your own callbacks for complex cases

--------------

Export callback arguments:
1) pipe opened in "rb" mode
2) destination for callback (if applicable, can be None)
3) callback_params as dict

--------------

Import callback arguments:
1) pipe opened in "wb" mode
2) source data for callback (e.g. pandas data frame, list, file object)
3) callback_params as dict

"""

import csv
import io
import os
import shutil
from collections.abc import Iterable
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Union,
)

if TYPE_CHECKING:
    import pandas
    import polars


def __getattr__(name: str):
    # ``get_parquet_files`` moved, but was public, so keep it importable for now.
    # Imported lazily, as the new module imports pyexasol itself.
    if name == "get_parquet_files":
        from warnings import warn

        from pyexasol.transport.parquet.importer import get_parquet_files
        from pyexasol.warnings import PyexasolDeprecationWarning

        warn(
            "pyexasol.callback.get_parquet_files is deprecated and will be removed "
            "in the future. Import it from pyexasol.transport.parquet.importer instead.",
            PyexasolDeprecationWarning,
            stacklevel=2,
        )
        return get_parquet_files
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def export_to_list(pipe, dst, **kwargs) -> list:
    """
    Basic example of how to export CSV stream into basic list of tuples
    """
    wrapped_pipe = io.TextIOWrapper(pipe, newline="\n", encoding="utf-8")
    reader = csv.reader(wrapped_pipe, lineterminator="\n", **kwargs)

    return list(reader)


def export_to_pandas(pipe, dst, **kwargs) -> "pandas.DataFrame":
    """
    Basic example of how to export into :class:`pandas.DataFrame`
    Custom params for :func:`pandas.DataFrame.read_csv` may be passed in `**kwargs`
    """
    import pandas

    return pandas.read_csv(pipe, skip_blank_lines=False, **kwargs)


def check_export_to_parquet_directory_setting(
    dst: Path | str, callback_params: dict | None = None
) -> None:
    """
    Check that the dst directory is in an allowed state:
      - does not yet exist
      - does exist but is empty
      - does exist, is not empty, and the callback_params['existing_data_behavior'] is "overwrite_or_ignore" or "delete_matching"
    If this is not the case, then an exception is raised.

    Without this function, when the aforementioned conditions were not met and
    :meth:`pyexasol.ExaConnection.export_to_parquet` was executed, then an exception would be
    raised:
      - `FileExistsError: [Errno 17] Cannot create directory '<dst>': non-directory entry exists. Detail: [errno 17] File exists`
      - `pyarrow.lib.ArrowInvalid: Could not write to <dst> Parquet Export from Exasol via
    Python Container/parquet as the directory is not empty and existing_data_behavior
    is to error`. However, due to the three threads used in the underlying callback
    pattern, it is possible that another final exception would be raised, as
    discussed on :ref:`csv_streaming`.
    """
    dir_path = Path(dst)
    if not dir_path.exists():
        return

    if not dir_path.is_dir():
        raise ValueError(f"'{dst}' exists and is not a directory")

    if not callback_params:
        callback_params = {}

    existing_data_behavior = callback_params.get("existing_data_behavior")
    allowed_existing_data_behavior = ("overwrite_or_ignore", "delete_matching")
    if existing_data_behavior not in allowed_existing_data_behavior:
        if any(dir_path.iterdir()):
            raise ValueError(
                f"'{dst}' contains existing files and `callback_params['existing_data_behavior']` is not one of these values: {allowed_existing_data_behavior}."
            )


def export_to_parquet(pipe, dst: Path | str, **kwargs) -> None:
    """
    Basic example of how to export into local parquet file(s)

    Args:
        dst:
            Local path to directory for exporting files. Can be one either a Path or
            str. **The default behavior, which can be changed via** `**kwargs`,
            **is that the specified directory should be empty.** If that is not the case,
            one of these exceptions may be thrown:

                    pyarrow.lib.ArrowInvalid:
                        Could not write to <dst> Parquet Export from Exasol via Python Container/parquet as the directory is not empty and existing_data_behavior is to error
                    ValueError:
                        I/O operation on closed file.
                    DB error message:
                        ETL-5106: Following error occured while writing data to external connection [https://172.0.0.1:8653/000.csv failed after 200009 bytes. [OpenSSL SSL_read: SSL_ERROR_SYSCALL, errno 0],[56],[Failure when receiving data from the peer]] (Session: XXXXX)

            To better detect this earlier on, it is recommended to use
            :func:`pyexasol.callback.check_export_to_parquet_directory_setting`.

        **kwargs:
            Custom params for :func:`pyarrow.dataset.write_dataset`. Some important
            defaults to note are:

              existing_data_behavior
                  Set to ``error``, which requires that the specified ``dst`` not
                  contain any files or an exception will be thrown.
              max_rows_per_file
                  Set to ``0``, which means that all rows will be written to 1 file.
                  If ``max_rows_per_file`` is altered, ensure that ``max_rows_per_group``
                  is set to a value less than or equal to the value of ``max_rows_per_file``.
              use_threads
                  Set to ``True`` and ``preserve_order`` is set to ``False``. This means
                  that the writing of multiple files will be done in parallel and that
                  the order is not guaranteed to be preserved.
    """
    from pyarrow import (
        csv,
        dataset,
    )

    parse_options = csv.ParseOptions(newlines_in_values=True)
    read_options = csv.ReadOptions(use_threads=False)
    reader = csv.open_csv(pipe, read_options=read_options, parse_options=parse_options)
    dataset.write_dataset(
        reader,
        base_dir=dst,
        format="parquet",
        use_threads=False,
        preserve_order=True,
        **kwargs,
    )


def export_to_polars(pipe, dst, **kwargs) -> "polars.DataFrame":
    """
    Basic example of how to export into :class:`polars.DataFrame`
    Custom params for :func:`polars.read_csv` may be passed in `**kwargs`
    """
    import polars

    return polars.read_csv(pipe, **kwargs)


def export_to_file(pipe, dst):
    """
    Basic example of how to export into file or file-like object opened in binary mode
    """
    if not hasattr(dst, "write"):
        dst = open(dst, "wb")

    shutil.copyfileobj(pipe, dst, 65535)


def import_from_iterable(pipe, src: Iterable, **kwargs):
    """
    Basic example of how to import from iterable object (list, dict, tuple, iterator, generator, etc.)
    """
    if not hasattr(src, "__iter__"):
        raise ValueError("Data source is not iterable")

    wrapped_pipe = io.TextIOWrapper(pipe, newline="\n", encoding="utf-8")
    writer = csv.writer(
        wrapped_pipe, lineterminator="\n", quoting=csv.QUOTE_NONNUMERIC, **kwargs
    )

    for row in src:
        writer.writerow(row)


def import_from_pandas(pipe, src: "pandas.DataFrame", **kwargs):
    """
    Basic example of how to import from :class:`pandas.DataFrame`
    Custom params for :fun:`pandas.DataFrame.to_csv` may be passed in **kwargs
    """
    import pandas

    if not isinstance(src, pandas.DataFrame):
        raise ValueError("Data source is not pandas.DataFrame")

    wrapped_pipe = io.TextIOWrapper(pipe, newline="\n", encoding="utf-8")
    src.to_csv(
        wrapped_pipe,
        header=False,
        index=False,
        lineterminator="\n",
        quoting=csv.QUOTE_NONNUMERIC,
        **kwargs,
    )


def import_from_parquet(
    pipe, source: list[Path] | Path | str, **kwargs
):  # NOSONAR(S3776)
    """
    Basic example of how to import from :class:`pyarrow.parquet.ParquetFile` via local parquet file(s)

    Args:
        source: Local filepath specification(s) to process. Can be one of:

            - ``list[pathlib.Path]``: list of specific files
            - ``pathlib.Path``: can be either a file or directory. If it is a directory,
              all files matching the following pattern ``*.parquet`` will be processed.
            - ``str``: representing a filepath which already contains a glob pattern
              (e.g., ``/local_dir/*.parquet``)
        **kwargs:
            Custom params for :func:`pyarrow.parquet.ParquetFile.iter_batches`. This can be used
            to specify what columns should be read and their preferred order.

    Please note that nested or hierarchical column types are not supported.
    """
    from pyexasol.transport.parquet.importer import (
        ensure_no_nested_columns,
        get_parquet_files,
    )

    parquet_files = get_parquet_files(source)
    ensure_no_nested_columns(parquet_files, kwargs.get("columns", None))
    import_from_parquet_files(pipe, parquet_files, **kwargs)


def import_from_parquet_files(pipe, source: list[Path], **kwargs):
    """
    Stream already resolved and validated local parquet files to ``pipe`` as CSV.

    Args:
        source: Local parquet files to process.
        **kwargs:
            Custom params for :func:`pyarrow.parquet.ParquetFile.iter_batches`.
    """
    from pyarrow import (
        csv,
        parquet,
    )

    for file in source:
        parquet_file = parquet.ParquetFile(file, memory_map=True)
        for batch in parquet_file.iter_batches(**kwargs):
            write_options = csv.WriteOptions(include_header=False)
            csv.write_csv(batch, pipe, write_options=write_options)


def import_from_polars(
    pipe, src: Union["polars.LazyFrame", "polars.DataFrame"], **kwargs
):
    """
    Basic example of how to import from :class:`polars.DataFrame` or :class:`polars.LazyFrame`
    Custom params for :func:`polars.DataFrame.write_csv` may be passed in `**kwargs`
    """
    import polars

    if isinstance(src, polars.LazyFrame):
        src = src.collect()
    elif not isinstance(src, polars.DataFrame):
        raise ValueError("Data source is not polars.DataFrame or polars.LazyFrame")

    # LTZ imports interpret offset-free values in the session time zone.
    zone = kwargs.pop("target_time_zone", "UTC")
    timestamps = [
        column for column in src.get_columns() if isinstance(column.dtype, polars.Datetime)
    ]
    zoned = [
        column.dt.convert_time_zone(zone)
        for column in timestamps
        if column.dtype.time_zone
    ]
    if zoned:
        src = src.with_columns(zoned)

    kwargs.setdefault("date_format", "%Y-%m-%d")
    precision = 9 if any(c.dtype.time_unit == "ns" for c in timestamps) else 6
    kwargs.setdefault("datetime_format", f"%Y-%m-%d %H:%M:%S%.{precision}f")
    # Polars' native CSV format (None) includes the offset for zoned columns.
    fmt = kwargs["datetime_format"]
    if zone != "UTC" and fmt is not None:
        for column in zoned:
            wall_time = column.dt.replace_time_zone(None)
            localized = wall_time.dt.replace_time_zone(zone, ambiguous="null")
            if localized.null_count() == column.null_count():
                continue
            repeated = wall_time.filter(localized.is_null() & wall_time.is_not_null())
            early = repeated.dt.replace_time_zone(zone, ambiguous="earliest")
            late = repeated.dt.replace_time_zone(zone, ambiguous="latest")
            if (early.dt.strftime(fmt) == late.dt.strftime(fmt)).any():
                raise ValueError(
                    f"Column {column.name!r} contains an ambiguous timestamp in {zone}. "
                    "Use a UTC session and target_time_zone='UTC' for this import."
                )
    return src.write_csv(pipe, include_header=False, **kwargs)


def check_import_from_file_source(src) -> None:
    """Validate the source accepted by :func:`import_from_file`.

    File paths are opened in binary mode by the callback. File-like sources
    must therefore be binary streams; text streams cannot be copied to the
    binary import pipe. File paths must exist before the import starts.

    Raises:
        TypeError: If ``src`` is a text stream.
        FileNotFoundError: If ``src`` is a path that does not exist.
    """
    if isinstance(src, (str, bytes, os.PathLike)):
        if not os.path.exists(src):
            raise FileNotFoundError(f"Source file does not exist: {src!r}")
        return

    if not isinstance(src, io.IOBase) or isinstance(src, io.TextIOBase):
        raise TypeError(
            "Source must be either a file path or a binary stream "
            "(a file opened in binary mode)."
        )


def import_from_file(pipe, src):
    """
    Basic example of how to import from file-path or file-like object opened in binary mode
    """
    if not hasattr(src, "read"):
        src = open(src, "rb")
    shutil.copyfileobj(src, pipe, 65536)
