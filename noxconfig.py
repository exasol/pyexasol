from __future__ import annotations

from pathlib import Path

from exasol.toolbox.config import BaseConfig
from exasol.toolbox.nox.plugin import hookimpl
from nox import Session
from packaging.version import Version
from pydantic import (
    computed_field,
)

DEFAULT_PORT = 8563
CONTAINER_SUFFIX = "test"
CONTAINER_NAME = f"db_container_{CONTAINER_SUFFIX}"


def start_test_db(
    session: Session,
    port: int = DEFAULT_PORT,
    db_version: str | None = None,
    with_certificate: bool = True,
) -> None:
    if db_version is None:
        db_version = DEFAULT_DB_VERSION

    # For Docker in a VM setup, refer to the ``doc/user_guide/developer_guide.rst``
    command = [
        "itde",
        "spawn-test-environment",
        "--environment-name",
        CONTAINER_SUFFIX,
        "--database-port-forward",
        f"{port}",
        "--bucketfs-port-forward",
        "2580",
        "--docker-db-image-version",
        db_version,
        "--db-mem-size",
        "4GB",
    ]
    if with_certificate:
        command.append(
            "--create-certificates",
        )

    session.run(*command, external=True)


def stop_test_db(session: Session) -> None:
    session.run("docker", "kill", CONTAINER_NAME, external=True)


class StartDB:

    @hookimpl
    def pre_integration_tests_hook(self, session, config, context):
        # Since exasol-toolbox 13.0.0, `context` is an `ArgparseResults` and no longer
        # a dictionary: the parsed session arguments are in `context.known`.
        db_version = getattr(context.known, "db_version", DEFAULT_DB_VERSION)
        start_test_db(session=session, port=DEFAULT_PORT, db_version=db_version)


class StopDB:

    @hookimpl
    def post_integration_tests_hook(self, session, config, context):
        stop_test_db(session=session)


class Config(BaseConfig):
    @computed_field  # type: ignore[misc]
    @property
    def source_code_path(self) -> Path:
        """
        Path to the source code of the project.

        In pyexasol, this needs to be overridden due to a custom directory setup.
        This will be addressed in:
            https://github.com/exasol/pyexasol/issues/295
        """
        return self.root_path / self.project_name

    @computed_field  # type: ignore[misc]
    @property
    def pivot_python_versions(self) -> list[str]:
        """
        Python versions used for workflows that should exercise the version range.

        This keeps the workflow matrix aligned with the configured minimum Python
        version and the maximum supported Python version.
        """
        maximum_python_version = max(self.python_versions, key=Version)
        pivot_python_versions = [self.minimum_python_version]

        if maximum_python_version != self.minimum_python_version:
            pivot_python_versions.append(maximum_python_version)

        return pivot_python_versions


PROJECT_CONFIG = Config(
    root_path=Path(__file__).parent,
    project_name="pyexasol",
    plugins_for_nox_sessions=(StartDB, StopDB),
    python_versions=("3.11", "3.12", "3.13", "3.14", "3.15"),
)

DEFAULT_DB_VERSION = PROJECT_CONFIG.exasol_versions[-1]
