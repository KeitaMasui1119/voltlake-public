"""Shared PyIceberg catalog and table management helpers."""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Protocol
from urllib.parse import urlparse

import yaml
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema

from common.iceberg.rest_connection import KeepAliveAdapter
from common.iceberg.schema import build_partition_spec, build_table_schema
from common.repo_paths import ICEBERG_CATALOG_DIR, ICEBERG_CONFIG_DIR
from common.utils import get_logger

logger = get_logger(__name__)

CATALOG_CONFIG_PATH = ICEBERG_CONFIG_DIR / ".pyiceberg.yaml"
DEFAULT_REGION = "us-east-1"
# How long a read of a data file may receive nothing before it is given up, per
# try (pyarrow tries 3 times). The AWS SDK's own 3 seconds failed a pipeline on a
# short R2 stall (2027-01-01). pyarrow's docs say Linux ignores this setting; it
# does not (measured against a stalling server, pyarrow 26.0.1).
S3_REQUEST_TIMEOUT_SECONDS = 30
SQL_CATALOG_TYPE = "sql"
REST_CATALOG_TYPE = "rest"
# REST catalog property -> the YAML key naming the variable that holds it.
_REST_ENV_KEYS = {"uri": "uri_env", "warehouse": "warehouse_env", "token": "token_env"}
# Read by this module only; PyIceberg is not given them.
_LOCAL_ONLY_KEYS = frozenset({"bucket", *_REST_ENV_KEYS.values()})


def read_catalog_settings(
    catalog_name: str,
    *,
    config_path: Path = CATALOG_CONFIG_PATH,
) -> dict[str, str]:
    """Return one catalog's entry from the YAML file, and nothing derived.

    Unlike build_catalog_properties() this needs no environment, so a caller
    that only wants the warehouse (common/target_env.py, to build a default
    bucket while an argparse parser is being assembled) works without
    AWS_ENDPOINT_URL being set.
    """
    with config_path.open(encoding="utf-8") as handle:
        catalogs = (yaml.safe_load(handle) or {}).get("catalog", {})
    if catalog_name not in catalogs:
        raise ValueError(
            f"Catalog '{catalog_name}' is not defined in {config_path} "
            f"(defined: {', '.join(sorted(catalogs)) or 'none'})"
        )
    return {key: str(value) for key, value in catalogs[catalog_name].items()}


def build_catalog_properties(
    catalog_name: str,
    environ: Mapping[str, str],
    *,
    config_path: Path = CATALOG_CONFIG_PATH,
    catalog_dir: Path = ICEBERG_CATALOG_DIR,
) -> dict[str, str]:
    """Combine a catalog's file settings with the repo root and environment.

    The YAML file keeps only what is the same on every machine (catalog type,
    warehouse bucket). The SQLite path is resolved under the repo, and the S3
    endpoint/region come from the AWS_* variables that boto3 and DuckDB read,
    so one set of environment variables points every client at the same
    S3-compatible store.
    Values derived here win over the file, so an endpoint left in the YAML
    cannot silently override the environment.

    The file is read here rather than through PyIceberg's own lookup, which
    searches PYICEBERG_HOME, then ~, then the working directory -- one more
    machine-specific setting to get right.
    """
    endpoint = environ.get("AWS_ENDPOINT_URL", "").strip()
    if not endpoint:
        raise ValueError(
            "AWS_ENDPOINT_URL is required to load an Iceberg catalog; without it "
            "PyIceberg would fall back to AWS S3 itself"
        )

    settings = read_catalog_settings(catalog_name, config_path=config_path)
    if settings.get("type") == REST_CATALOG_TYPE:
        located = _rest_connection(catalog_name, settings, environ)
    else:
        located = {"uri": f"sqlite:///{catalog_dir / f'{catalog_name}.db'}"}
    return {
        **{k: v for k, v in settings.items() if k not in _LOCAL_ONLY_KEYS},
        **located,
        "s3.endpoint": endpoint,
        "s3.region": environ.get("AWS_REGION", DEFAULT_REGION).strip(),
        "s3.request-timeout": str(S3_REQUEST_TIMEOUT_SECONDS),
    }


def _rest_connection(
    catalog_name: str, settings: Mapping[str, str], environ: Mapping[str, str]
) -> dict[str, str]:
    """uri / warehouse / token of a REST catalog, from the variables it names.

    The YAML names the variables rather than holding the values: they differ by
    machine, and the token is a secret.
    """
    missing_keys = [key for key in _REST_ENV_KEYS.values() if key not in settings]
    if missing_keys:
        raise ValueError(
            f"REST catalog '{catalog_name}' must name its variables: "
            f"{', '.join(missing_keys)} missing in the config"
        )
    values = {
        prop: environ.get(settings[key], "").strip()
        for prop, key in _REST_ENV_KEYS.items()
    }
    unset = [
        settings[_REST_ENV_KEYS[prop]] for prop, value in values.items() if not value
    ]
    if unset:
        raise ValueError(
            f"REST catalog '{catalog_name}' needs these variables set: "
            f"{', '.join(unset)}"
        )
    return values


def _bucket_of(settings: Mapping[str, str]) -> str:
    """The catalog's bucket: its `bucket` key, else the s3:// warehouse's host.

    A REST catalog's warehouse is a name the service gives, not an s3:// URL,
    so it says where its tables live with `bucket`.
    """
    if "bucket" in settings:
        return settings["bucket"]
    return urlparse(settings["warehouse"]).netloc


def is_sql_catalog(
    catalog_name: str, *, config_path: Path = CATALOG_CONFIG_PATH
) -> bool:
    """Whether the catalog is a local SQLite DB (and so has backups to take)."""
    settings = read_catalog_settings(catalog_name, config_path=config_path)
    return settings.get("type", SQL_CATALOG_TYPE) == SQL_CATALOG_TYPE


def configured_warehouse_buckets(
    *, config_path: Path = CATALOG_CONFIG_PATH
) -> list[str]:
    """Return the bucket of every SQL catalog in the config file, sorted, no repeats.

    REST catalogs are left out: this is what bootstrap-storage creates, and a
    REST catalog's bucket is made with the service that hosts the catalog.
    """
    with config_path.open(encoding="utf-8") as handle:
        catalogs = (yaml.safe_load(handle) or {}).get("catalog", {})
    return sorted(
        {
            _bucket_of({key: str(value) for key, value in entry.items()})
            for entry in catalogs.values()
            if str(entry.get("type", SQL_CATALOG_TYPE)) == SQL_CATALOG_TYPE
        }
    )


def warehouse_bucket(
    catalog_name: str,
    environ: Mapping[str, str],
    *,
    config_path: Path = CATALOG_CONFIG_PATH,
) -> str:
    """Return the bucket a catalog's warehouse lives in (s3://<bucket>/...).

    The bucket is a fact of the config file alone, so this needs no
    AWS_ENDPOINT_URL: a default table location can be worked out while a
    parser is built or in a unit test with no storage. `environ` is accepted
    but not read; it stays so that callers did not have to change.
    """
    del environ
    return _bucket_of(read_catalog_settings(catalog_name, config_path=config_path))


_PLAIN_NAME = re.compile(r"[A-Za-z0-9_\-]+")


class _MetadataLocated(Protocol):
    @property
    def metadata_location(self) -> str: ...


class TableLoader(Protocol):
    """The part of a catalog table_location() uses: a PyIceberg Catalog fits."""

    def load_table(self, identifier: str, /) -> _MetadataLocated: ...


def table_location(
    catalog_name: str,
    namespace: str,
    table: str,
    environ: Mapping[str, str],
    *,
    config_path: Path = CATALOG_CONFIG_PATH,
    catalog_loader: Callable[[str], TableLoader] | None = None,
) -> str:
    """Return the s3:// location a query scans for a table of the catalog.

    For a SQL catalog it is built from names, `s3://<bucket>/<namespace>/<table>`:
    the bucket is whatever the catalog's warehouse says, so a module that scans
    `bronze.<table>` names no bucket and runs against dev or prd by the choice
    of catalog alone, and no catalog DB is opened.

    A REST catalog (Basin) puts a table under `__r2_data_catalog/<uuid>/<uuid>/`,
    which no name gives, so the catalog is asked and the table's current
    metadata file is returned (docs/design/basin-catalog-migration.md, P1).
    Naming the file also spares DuckDB from guessing the newest version.
    `catalog_loader` replaces `get_catalog` in tests.

    Either result is what `common.duckdb_utils.iceberg_scan_relation()` accepts.
    `namespace` and `table` end up in a path that a query scans, so anything but
    a plain name (letters, digits, `_`, `-`) is refused rather than escaped.
    """
    for label, value in (("namespace", namespace), ("table", table)):
        if not _PLAIN_NAME.fullmatch(value):
            raise ValueError(f"{label} must be a plain name, got {value!r}")
    if not is_sql_catalog(catalog_name, config_path=config_path):
        catalog = (catalog_loader or get_catalog)(catalog_name)
        return catalog.load_table(f"{namespace}.{table}").metadata_location
    bucket = warehouse_bucket(catalog_name, environ, config_path=config_path)
    return f"s3://{bucket}/{namespace}/{table}"


def get_catalog(catalog_name: str) -> Catalog:
    """Load and return a PyIceberg catalog by name."""
    try:
        # Not in git, so a fresh clone or CI starts without it; SQLite cannot
        # create a DB file in a missing directory.
        ICEBERG_CATALOG_DIR.mkdir(parents=True, exist_ok=True)
        properties = build_catalog_properties(
            catalog_name, os.environ, catalog_dir=ICEBERG_CATALOG_DIR
        )
        catalog = load_catalog(catalog_name, **properties)
        if isinstance(catalog, RestCatalog):
            # PyIceberg offers no setting for this, so its session is reached into.
            catalog._session.mount("https://", KeepAliveAdapter())
        logger.info("Successfully loaded catalog: '%s'", catalog_name)
        return catalog
    except Exception as error:
        raise ValueError(f"Failed to load catalog '{catalog_name}': {error}") from error


def build_namespace(catalog: Catalog, namespace: str) -> None:
    """Create a namespace if it does not exist."""
    try:
        catalog.create_namespace_if_not_exists(namespace)
        logger.info("Succeeded to create namespace: %s", namespace)
    except Exception as error:
        logger.error("Failed to create namespace: %s", error)


def delete_namespace(catalog: Catalog, namespace: str) -> None:
    """Delete a namespace."""
    try:
        catalog.drop_namespace(namespace)
        logger.info("Succeeded to delete namespace: %s", namespace)
    except Exception as error:
        logger.error("Failed to delete namespace: %s", error)


def view_namespace(catalog: Catalog, namespace: str):
    """List namespaces under the given namespace root."""
    try:
        namespaces = catalog.list_namespaces(namespace)
        logger.info("Fetched %s namespaces.", len(namespaces))
        for ns in namespaces:
            logger.info(" - %s", ns)
        return namespaces
    except Exception as error:
        logger.error("Failed to fetch namespaces: %s", error)
        return []


def delete_table(catalog: Catalog, table_name: str, purge: bool = False) -> None:
    """Drop or purge an Iceberg table."""
    try:
        if purge:
            catalog.purge_table(table_name)
            logger.info("Succeeded to purge table: %s", table_name)
        else:
            catalog.drop_table(table_name)
            logger.info("Succeeded to drop table: %s", table_name)
    except NoSuchTableError:
        logger.warning("Table does not exist: %s", table_name)
    except Exception as error:
        logger.error("Failed to drop table: %s", error)


def evolve_partition_spec(
    catalog: Catalog, identifier: str, schema_csv_path: str
) -> list[str]:
    """Add any partition fields the schema CSV declares but the live table lacks.

    provision_table() only applies partition_transform to brand-new tables and
    just warns on drift for existing ones (see docs/tasks/tasks.md §8.1),
    because adding a partition field is a metadata-only change: existing data
    files stay in their old (often unpartitioned) layout, and only files
    written after this call follow the new spec. Repartitioning historical
    data still requires rewriting it, e.g. a full-refresh silver run.

    Returns the list of column names newly added to the partition spec.
    """
    table = catalog.load_table(identifier)
    target_schema = build_table_schema(schema_csv_path)
    target_spec = build_partition_spec(schema_csv_path, target_schema)

    existing_source_ids = {field.source_id for field in table.spec().fields}

    added: list[str] = []
    for target_field in target_spec.fields:
        if target_field.source_id in existing_source_ids:
            continue
        column_name = target_schema.find_field(target_field.source_id).name
        with table.update_spec() as update:
            update.add_field(column_name, target_field.transform)
        table = catalog.load_table(identifier)
        added.append(column_name)

    if added:
        logger.info("Evolved partition spec for '%s': added %s", identifier, added)
    else:
        logger.info("Partition spec for '%s' already matches schema CSV", identifier)

    return added


def provision_table(catalog: Catalog, identifier: str, schema_csv_path: str) -> None:
    """Create or evolve an Iceberg table based on a schema CSV."""
    parts = identifier.split(".")
    namespace_parts = parts[:-1]
    for i in range(1, len(namespace_parts) + 1):
        ns = ".".join(namespace_parts[:i])
        build_namespace(catalog, ns)

    new_schema = build_table_schema(schema_csv_path)
    if new_schema is None:
        raise ValueError(f"Failed to generate schema. Check CSV: {schema_csv_path}")
    if not isinstance(new_schema, Schema):
        raise TypeError(
            f"build_table_schema returned non-Schema type: {type(new_schema)}"
        )

    new_partition_spec = build_partition_spec(schema_csv_path, new_schema)

    try:
        existing_table = catalog.load_table(identifier)
        logger.info("Table '%s' exists. Checking schema diff.", identifier)

        existing_schema = existing_table.schema()
        existing_col_names = {field.name for field in existing_schema.fields}
        new_col_names = {field.name for field in new_schema.fields}

        added_cols = new_col_names - existing_col_names
        removed_cols = existing_col_names - new_col_names

        if removed_cols:
            logger.warning(
                "Columns may be removed or modified in CSV: %s",
                sorted(removed_cols),
            )

        if added_cols:
            with existing_table.update_schema() as update:
                for col_name in added_cols:
                    new_field = new_schema.find_field(col_name)
                    update.add_column(
                        path=new_field.name,
                        field_type=new_field.field_type,
                        doc=new_field.doc,
                    )
            logger.info("Added new columns: %s", sorted(added_cols))
        else:
            logger.info("No schema changes detected")

        # Compare fields only, not the full spec (which includes spec_id):
        # evolve_partition_spec() commits via update_spec(), which bumps
        # spec_id even when the resulting fields match the CSV exactly, so a
        # spec_id-inclusive comparison would warn on every write forever.
        if existing_table.spec().fields != new_partition_spec.fields:
            logger.warning(
                "Partition spec drift for '%s': schema CSV wants %s but table "
                "has %s. provision_table() does not evolve partition specs "
                "automatically; see docs/tasks/tasks.md section 8.1.",
                identifier,
                new_partition_spec,
                existing_table.spec(),
            )
    except NoSuchTableError:
        logger.info("Table '%s' does not exist. Creating.", identifier)
        create_kwargs = {"identifier": identifier, "schema": new_schema}
        if not new_partition_spec.is_unpartitioned():
            create_kwargs["partition_spec"] = new_partition_spec
        catalog.create_table(**create_kwargs)
        logger.info("Table '%s' created successfully.", identifier)
