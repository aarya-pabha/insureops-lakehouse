"""Probe workspace capabilities, bootstrap the dev catalog, and cache results."""

from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError, NotFound

from scripts.deploy_sql import execute_sql
from src.common.databricks_sql import DEFAULT_WAREHOUSE_ID

REQUIRED_ENDPOINTS = (
    "databricks-meta-llama-3-3-70b-instruct",
    "databricks-claude-haiku-5-5",
    "databricks-gte-large-en",
)
CACHE_PATH = Path(".probe_cache.json")

_AI_EXTRACT_PROBE_SQL = (
    "SELECT ai_extract("
    "'Loss Run CLM-100 Paid $500.00', "
    '\'{"claim_id":{"type":"string"},"paid_amount":{"type":"string"}}\', '
    "MAP('version', '2.1', 'enableConfidenceScores', 'true'))"
)
_AI_PREP_SEARCH_PROBE_SQL = (
    "SELECT ai_prep_search('Commercial Property bind limit $1,000,000.', MAP('version', '2.0'))"
)


def _probe_caller(client: WorkspaceClient) -> dict[str, Any]:
    """Return the authenticated user identity and workspace group names."""
    me = client.current_user.me()
    groups = [
        label
        for group in (me.groups or [])
        if (label := getattr(group, "display", None) or getattr(group, "value", None))
    ]
    return {
        "user_name": me.user_name,
        "groups": groups,
    }


def _probe_external_locations(client: WorkspaceClient) -> list[dict[str, Any]]:
    """List external locations visible to the caller in Unity Catalog."""
    return [
        {
            "name": loc.name,
            "url": loc.url,
            "read_only": bool(loc.read_only),
            "owner": loc.owner,
        }
        for loc in client.external_locations.list(max_results=0)
    ]


def _probe_warehouse(client: WorkspaceClient, warehouse_id: str) -> dict[str, Any]:
    """Inspect a SQL warehouse without forcing startup."""
    try:
        wh = client.warehouses.get(warehouse_id)
    except NotFound:
        return {
            "id": warehouse_id,
            "name": None,
            "state": "MISSING",
            "serverless": False,
            "cluster_size": None,
        }

    state_val = wh.state.value if wh.state is not None else "UNKNOWN"
    return {
        "id": wh.id or warehouse_id,
        "name": wh.name,
        "state": state_val,
        "serverless": bool(wh.enable_serverless_compute),
        "cluster_size": wh.cluster_size,
    }


def _probe_serving_endpoints(client: WorkspaceClient) -> dict[str, str | None]:
    """Check availability of required Foundation Model serving endpoints concurrently."""

    def _fetch_one(endpoint_name: str) -> tuple[str, str | None]:
        try:
            endpoint = client.serving_endpoints.get(endpoint_name)
        except NotFound:
            return endpoint_name, None
        ready_state = (
            endpoint.state.ready.value
            if endpoint.state is not None and endpoint.state.ready is not None
            else "UNKNOWN"
        )
        return endpoint_name, ready_state

    with ThreadPoolExecutor(max_workers=len(REQUIRED_ENDPOINTS)) as pool:
        results = dict(pool.map(_fetch_one, REQUIRED_ENDPOINTS))
    return {name: results[name] for name in REQUIRED_ENDPOINTS}


def _ensure_catalog_and_schema(
    client: WorkspaceClient,
    *,
    catalog: str,
    schema: str,
    create_catalog: bool,
    storage_root: str | None,
    external_locations: list[dict[str, Any]],
) -> dict[str, Any]:
    """Inspect or idempotently create the target catalog and check schema existence."""
    created = False
    try:
        client.catalogs.get(catalog)
        exists = True
    except NotFound:
        if not create_catalog:
            return {
                "name": catalog,
                "exists": False,
                "created": False,
                "schema_exists": False,
            }
        kwargs: dict[str, Any] = {"name": catalog, "comment": "InsureOps dev catalog"}
        if storage_root is not None:
            kwargs["storage_root"] = storage_root
        try:
            client.catalogs.create(**kwargs)
        except DatabricksError as exc:
            writable = [
                loc["url"]
                for loc in external_locations
                if not loc["read_only"]
                and loc.get("owner") != "System user"
                and not (loc.get("name") or "").startswith("__databricks_")
            ]
            hint = ", ".join(writable) or "none"
            return {
                "name": catalog,
                "exists": False,
                "created": False,
                "schema_exists": False,
                "error": f"Catalog create failed ({exc}). Writable locations: {hint}",
            }
        exists = True
        created = True

    try:
        client.schemas.get(f"{catalog}.{schema}")
        schema_exists = True
    except NotFound:
        schema_exists = False

    return {
        "name": catalog,
        "exists": exists,
        "created": created,
        "schema_exists": schema_exists,
    }


def _probe_ai_sql(
    client: WorkspaceClient,
    *,
    warehouse_id: str,
    probe_sql: bool,
) -> dict[str, Any]:
    """Run minimal AI SQL smoke checks for ai_extract v2.1 and ai_prep_search v2.0."""
    if not probe_sql:
        return {"ai_extract_v2_1": False, "ai_prep_search_v2_0": False, "errors": {}}

    checks = (
        ("ai_extract_v2_1", _AI_EXTRACT_PROBE_SQL),
        ("ai_prep_search_v2_0", _AI_PREP_SEARCH_PROBE_SQL),
    )

    def _run_one(item: tuple[str, str]) -> tuple[str, bool, str | None]:
        key, statement = item
        try:
            execute_sql(client, warehouse_id, statement, timeout_seconds=180)
            return key, True, None
        except (DatabricksError, RuntimeError, TimeoutError, OSError) as exc:
            return key, False, str(exc)

    results: dict[str, bool] = {}
    errors: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=len(checks)) as pool:
        for key, ok, err in pool.map(_run_one, checks):
            results[key] = ok
            if err is not None:
                errors[key] = err

    return {
        "ai_extract_v2_1": results["ai_extract_v2_1"],
        "ai_prep_search_v2_0": results["ai_prep_search_v2_0"],
        "errors": errors,
    }


def run_workspace_probe(
    client: WorkspaceClient,
    *,
    catalog: str,
    schema: str,
    warehouse_id: str,
    create_catalog: bool = False,
    storage_root: str | None = None,
    probe_sql: bool = True,
) -> dict[str, Any]:
    """Probe workspace capabilities, optionally create dev catalog, and write .probe_cache.json."""
    caller = _probe_caller(client)
    external_locations = _probe_external_locations(client)
    catalog_info = _ensure_catalog_and_schema(
        client,
        catalog=catalog,
        schema=schema,
        create_catalog=create_catalog,
        storage_root=storage_root,
        external_locations=external_locations,
    )
    warehouse = _probe_warehouse(client, warehouse_id)
    serving_endpoints = _probe_serving_endpoints(client)
    ai_sql = (
        _probe_ai_sql(client, warehouse_id=warehouse_id, probe_sql=probe_sql)
        if warehouse["state"] not in {None, "MISSING", "DELETED"}
        else {"ai_extract_v2_1": False, "ai_prep_search_v2_0": False, "errors": {}}
    )

    payload: dict[str, Any] = {
        "checked_at_utc": datetime.now(UTC).isoformat(),
        "caller": caller,
        "catalog": catalog_info,
        "external_locations": external_locations,
        "warehouse": warehouse,
        "serving_endpoints": serving_endpoints,
        "ai_sql": ai_sql,
    }
    CACHE_PATH.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return payload


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for scripts.probe_workspace."""
    parser = argparse.ArgumentParser(
        description="Probe Databricks workspace capabilities and bootstrap dev catalog."
    )
    parser.add_argument("--profile", default=None, help="Databricks CLI profile name")
    parser.add_argument("--catalog", default="insureops_dev", help="Target Unity Catalog name")
    parser.add_argument("--schema", default="underwriting", help="Target Unity Catalog schema")
    parser.add_argument(
        "--warehouse-id",
        default=DEFAULT_WAREHOUSE_ID,
        help="Serverless SQL warehouse ID",
    )
    parser.add_argument(
        "--create-catalog",
        action="store_true",
        help="Create the target catalog if it does not exist",
    )
    parser.add_argument(
        "--storage-root",
        default=None,
        help="Optional managed storage root URL when creating the catalog",
    )
    parser.add_argument(
        "--skip-sql",
        action="store_true",
        help="Skip AI SQL smoke queries so stopped Serverless SQL warehouses stay idle",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint returning 0 only when required capabilities pass."""
    args = build_parser().parse_args(argv)
    try:
        client = WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()
        result = run_workspace_probe(
            client,
            catalog=args.catalog,
            schema=args.schema,
            warehouse_id=args.warehouse_id,
            create_catalog=args.create_catalog,
            storage_root=args.storage_root,
            probe_sql=not args.skip_sql,
        )
    except NotImplementedError:
        raise
    except (DatabricksError, RuntimeError, OSError) as exc:
        print(f"Workspace probe failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(result, indent=2))
    if catalog_error := result["catalog"].get("error"):
        print(catalog_error, file=sys.stderr)
    warehouse_ok = result["warehouse"]["state"] not in {None, "MISSING", "DELETED"}
    endpoints_ok = all(result["serving_endpoints"].get(ep) == "READY" for ep in REQUIRED_ENDPOINTS)
    ai_ok = args.skip_sql or (
        result["ai_sql"]["ai_extract_v2_1"] and result["ai_sql"]["ai_prep_search_v2_0"]
    )
    catalog_ok = (not args.create_catalog) or result["catalog"]["exists"]
    return 0 if (warehouse_ok and endpoints_ok and ai_ok and catalog_ok) else 1


if __name__ == "__main__":
    sys.exit(main())
