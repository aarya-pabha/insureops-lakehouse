"""Idempotent Vector Search lifecycle CLI (up, status, sync, down) for InsureOps RAG."""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, ResourceDoesNotExist
from databricks.sdk.service import vectorsearch as vs

DEFAULT_ENDPOINT_NAME = "insureops-vs-endpoint"
DEFAULT_SOURCE_TABLE = "silver_guideline_chunks"
DEFAULT_INDEX_SUFFIX = "_vs_index"
DEFAULT_PRIMARY_KEY = "chunk_id"
DEFAULT_EMBEDDING_COLUMN = "embedding"
DEFAULT_EMBEDDING_DIMENSION = 1024
DEFAULT_TIMEOUT_SECONDS = 1200
DEFAULT_POLL_INTERVAL_SECONDS = 15.0

_TERMINAL_ENDPOINT_STATES = frozenset({"DELETED", "RED_STATE"})
_INDEX_READY_STATES = frozenset({"ONLINE", "ONLINE_NO_PENDING_UPDATE", "ONLINE_DIRECT_ACCESS"})


def _index_state_name(status: Any) -> str:
    """Extract normalized enum/string token from VectorIndexStatus.detailed_state."""
    raw = getattr(status, "detailed_state", None)
    if raw is None:
        return ""
    val = getattr(raw, "value", raw)
    text = str(val or "").strip().upper()
    return text.rsplit(".", 1)[-1] if "." in text else text


def _is_index_state_pending(detailed_state: str) -> bool:
    """Return True when detailed_state indicates active indexing rather than steady ready."""
    if not detailed_state or detailed_state in _INDEX_READY_STATES:
        return False
    return (
        detailed_state.startswith(("PROVISIONING", "DOWNLOADING", "SYNCING", "UPDATING", "PENDING"))
        or detailed_state.endswith(("_UPDATING", "_UPDATE", "_SYNCING", "_PENDING"))
        or "_UPDATING_" in detailed_state
    )


def resolve_names(
    catalog: str,
    schema: str,
    source_table: str = DEFAULT_SOURCE_TABLE,
) -> tuple[str, str]:
    """Return fully qualified (source_table, index_name) identifiers."""
    qualified_source = f"{catalog}.{schema}.{source_table}"
    return qualified_source, f"{qualified_source}{DEFAULT_INDEX_SUFFIX}"


def _endpoint_state_name(endpoint: Any) -> str:
    """Extract normalized state string from an EndpointInfo response."""
    status = getattr(endpoint, "endpoint_status", None)
    state = getattr(status, "state", None)
    if state is None:
        return "UNKNOWN"
    raw = getattr(state, "value", state)
    return str(raw).upper()


def _endpoint_type_name(endpoint: Any) -> str:
    ep_type = getattr(endpoint, "endpoint_type", None)
    if ep_type is None:
        return "UNKNOWN"
    raw = getattr(ep_type, "value", ep_type)
    return str(raw).upper()


def _is_not_found(exc: Exception) -> bool:
    """Return True for Databricks missing-resource errors."""
    if isinstance(exc, (NotFound, ResourceDoesNotExist)):
        return True
    msg = str(exc).lower()
    return "does not exist" in msg or "not found" in msg or "resource_does_not_exist" in msg


def _is_sync_in_progress(exc: Exception) -> bool:
    """Return True when Vector Search reports a sync is already running."""
    msg = str(exc).lower()
    return "already in progress" in msg or "currently syncing" in msg


_TERMINAL_INDEX_FAILURE_TOKENS = (
    "online_pipeline_failed",
    "offline_failed",
    "provisioning_failed",
    "sync failed",
    "index failed",
    "permanently failed",
    "failed to create",
    "failed to sync",
)


def _is_terminal_index_error(message: str) -> bool:
    """Return True only for explicit terminal index errors, ignoring transient/zero-error text."""
    lowered = message.strip().lower()
    if not lowered:
        return False
    if "retry" in lowered or "retrying" in lowered:
        return False
    if "0 error" in lowered or "0 fail" in lowered or "no error" in lowered:
        return False
    if any(token in lowered for token in _TERMINAL_INDEX_FAILURE_TOKENS):
        return True
    return lowered.startswith("failed") or lowered.startswith("error:")


def _poll_until(
    probe: Callable[[], tuple[bool, Any, str]],
    *,
    timeout_message: str,
    timeout_seconds: int,
    poll_interval: float,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Any:
    """Poll probe() until done=True or timeout expires, backing off up to poll_interval."""
    deadline = time.monotonic() + timeout_seconds
    current_interval = min(3.0, poll_interval) if poll_interval > 0 else poll_interval
    while True:
        done, payload, status_detail = probe()
        if done:
            return payload
        if time.monotonic() >= deadline:
            detail_suffix = f" ({status_detail})" if status_detail else ""
            raise TimeoutError(f"{timeout_message}{detail_suffix}")
        sleep_fn(current_interval)
        if poll_interval > 0:
            current_interval = min(poll_interval, current_interval * 2.0)


def _wait_for_endpoint_online(
    client: WorkspaceClient,
    endpoint_name: str,
    *,
    timeout_seconds: int,
    poll_interval: float,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Any:
    """Poll a Vector Search endpoint until ONLINE, terminal failure, or timeout."""

    def _probe() -> tuple[bool, Any, str]:
        endpoint = client.vector_search_endpoints.get_endpoint(endpoint_name=endpoint_name)
        state = _endpoint_state_name(endpoint)
        if state == "ONLINE":
            return True, endpoint, state
        if state in _TERMINAL_ENDPOINT_STATES:
            status = getattr(endpoint, "endpoint_status", None)
            msg = getattr(status, "message", "") or state
            raise RuntimeError(f"Endpoint {endpoint_name} entered {state}: {msg}")
        return False, None, f"last state: {state}"

    return _poll_until(
        _probe,
        timeout_message=f"Timed out after {timeout_seconds}s waiting for endpoint {endpoint_name}",
        timeout_seconds=timeout_seconds,
        poll_interval=poll_interval,
        sleep_fn=sleep_fn,
    )


def _fetch_index_for_wait(client: WorkspaceClient, index_name: str) -> Any:
    """Read raw Vector Search index JSON when available so detailed_state is preserved."""
    api_client = getattr(client, "api_client", None)
    do_fn = getattr(api_client, "do", None)
    if callable(do_fn):
        headers: dict[str, str] = {"Accept": "application/json"}
        workspace_id = getattr(getattr(client, "config", None), "workspace_id", None)
        if workspace_id:
            headers["X-Databricks-Workspace-Id"] = str(workspace_id)
        raw = do_fn(
            "GET",
            f"/api/2.0/vector-search/indexes/{quote(index_name, safe='')}",
            headers=headers,
        )
        if isinstance(raw, dict):
            status_raw = raw.get("status")
            status_map = status_raw if isinstance(status_raw, dict) else {}
            return SimpleNamespace(
                name=raw.get("name", index_name),
                status=SimpleNamespace(
                    ready=status_map.get("ready"),
                    detailed_state=status_map.get("detailed_state"),
                    message=status_map.get("message"),
                    indexed_row_count=status_map.get("indexed_row_count"),
                    index_url=status_map.get("index_url"),
                ),
            )
    return client.vector_search_indexes.get_index(index_name=index_name)


def _wait_for_index_ready(
    client: WorkspaceClient,
    index_name: str,
    *,
    timeout_seconds: int,
    poll_interval: float,
    initial_delay_seconds: float = 0.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Any:
    """Poll a Vector Search index until status.ready is True and no sync is pending."""
    if initial_delay_seconds > 0:
        sleep_fn(initial_delay_seconds)

    def _probe() -> tuple[bool, Any, str]:
        index = _fetch_index_for_wait(client, index_name)
        status = getattr(index, "status", None)
        detailed_state = _index_state_name(status)
        message = str(getattr(status, "message", "") or "")
        if _is_terminal_index_error(message) or _is_terminal_index_error(detailed_state):
            raise RuntimeError(
                f"Index {index_name} failed to become ready: {message or detailed_state}"
            )
        if bool(getattr(status, "ready", False)) and not _is_index_state_pending(detailed_state):
            return True, index, detailed_state or "ready"
        detail = detailed_state or message or "not ready"
        return False, None, f"state: {detail}"

    return _poll_until(
        _probe,
        timeout_message=f"Timed out after {timeout_seconds}s waiting for index {index_name}",
        timeout_seconds=timeout_seconds,
        poll_interval=poll_interval,
        sleep_fn=sleep_fn,
    )


def _wait_for_index_deleted(
    client: WorkspaceClient,
    index_name: str,
    *,
    timeout_seconds: int,
    poll_interval: float,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    """Poll until a deleted Vector Search index stops resolving."""

    def _probe() -> tuple[bool, Any, str]:
        try:
            client.vector_search_indexes.get_index(index_name=index_name)
        except Exception as exc:
            if _is_not_found(exc):
                return True, None, "deleted"
            raise
        return False, None, ""

    _poll_until(
        _probe,
        timeout_message=(
            f"Timed out after {timeout_seconds}s waiting for index {index_name} deletion"
        ),
        timeout_seconds=timeout_seconds,
        poll_interval=poll_interval,
        sleep_fn=sleep_fn,
    )


def _wait_for_endpoint_deleted(
    client: WorkspaceClient,
    endpoint_name: str,
    *,
    timeout_seconds: int,
    poll_interval: float,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    """Poll until a deleted Vector Search endpoint is removed or DELETED."""

    def _probe() -> tuple[bool, Any, str]:
        try:
            endpoint = client.vector_search_endpoints.get_endpoint(endpoint_name=endpoint_name)
        except Exception as exc:
            if _is_not_found(exc):
                return True, None, "deleted"
            raise
        if _endpoint_state_name(endpoint) == "DELETED":
            return True, None, "DELETED"
        return False, None, ""

    _poll_until(
        _probe,
        timeout_message=(
            f"Timed out after {timeout_seconds}s waiting for endpoint {endpoint_name} deletion"
        ),
        timeout_seconds=timeout_seconds,
        poll_interval=poll_interval,
        sleep_fn=sleep_fn,
    )


def _trigger_sync_idempotently(client: WorkspaceClient, index_name: str) -> bool:
    """Start a Delta Sync refresh unless one is already running; return True if started."""
    try:
        client.vector_search_indexes.sync_index(index_name=index_name)
        return True
    except Exception as exc:
        if _is_sync_in_progress(exc):
            return False
        raise


def ensure_rag_up(
    client: WorkspaceClient,
    *,
    catalog: str,
    schema: str,
    endpoint_name: str = DEFAULT_ENDPOINT_NAME,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Ensure STORAGE_OPTIMIZED endpoint and self-managed DELTA_SYNC index are online/synced."""
    source_table, index_name = resolve_names(catalog, schema)

    try:
        client.vector_search_endpoints.get_endpoint(endpoint_name=endpoint_name)
        endpoint_created = False
    except Exception as exc:
        if not _is_not_found(exc):
            raise
        client.vector_search_endpoints.create_endpoint(
            name=endpoint_name,
            endpoint_type=vs.EndpointType.STORAGE_OPTIMIZED,
        )
        endpoint_created = True

    endpoint = _wait_for_endpoint_online(
        client,
        endpoint_name,
        timeout_seconds=timeout_seconds,
        poll_interval=poll_interval,
        sleep_fn=sleep_fn,
    )

    try:
        client.vector_search_indexes.get_index(index_name=index_name)
        index_created = False
    except Exception as exc:
        if not _is_not_found(exc):
            raise
        client.vector_search_indexes.create_index(
            name=index_name,
            endpoint_name=endpoint_name,
            primary_key=DEFAULT_PRIMARY_KEY,
            index_type=vs.VectorIndexType.DELTA_SYNC,
            delta_sync_index_spec=vs.DeltaSyncVectorIndexSpecRequest(
                source_table=source_table,
                pipeline_type=vs.PipelineType.TRIGGERED,
                embedding_vector_columns=[
                    vs.EmbeddingVectorColumn(
                        name=DEFAULT_EMBEDDING_COLUMN,
                        embedding_dimension=DEFAULT_EMBEDDING_DIMENSION,
                    )
                ],
            ),
        )
        index_created = True

    sync_started = False
    if not index_created:
        sync_started = _trigger_sync_idempotently(client, index_name)

    index = _wait_for_index_ready(
        client,
        index_name,
        timeout_seconds=timeout_seconds,
        poll_interval=poll_interval,
        initial_delay_seconds=(
            min(5.0, poll_interval) if sync_started and poll_interval > 0 else 0.0
        ),
        sleep_fn=sleep_fn,
    )
    idx_status = getattr(index, "status", None)
    return {
        "action": "up",
        "endpoint_name": endpoint_name,
        "endpoint_created": endpoint_created,
        "endpoint_state": _endpoint_state_name(endpoint),
        "index_name": index_name,
        "index_created": index_created,
        "source_table": source_table,
        "index_ready": bool(getattr(idx_status, "ready", False)),
        "indexed_row_count": getattr(idx_status, "indexed_row_count", None),
    }


def _list_active_endpoints(client: WorkspaceClient) -> list[dict[str, str]]:
    """Return active (non-DELETED) Vector Search endpoints in the workspace."""
    active: list[dict[str, str]] = []
    for ep in client.vector_search_endpoints.list_endpoints():
        state = _endpoint_state_name(ep)
        if state != "DELETED":
            active.append(
                {
                    "name": str(getattr(ep, "name", "")),
                    "type": _endpoint_type_name(ep),
                    "state": state,
                }
            )
    return active


def get_rag_status(
    client: WorkspaceClient,
    *,
    catalog: str,
    schema: str,
    endpoint_name: str = DEFAULT_ENDPOINT_NAME,
) -> dict[str, Any]:
    """Inspect endpoint/index state and enumerate active workspace endpoints."""
    source_table, index_name = resolve_names(catalog, schema)

    try:
        endpoint = client.vector_search_endpoints.get_endpoint(endpoint_name=endpoint_name)
        endpoint_state = _endpoint_state_name(endpoint)
        endpoint_type = _endpoint_type_name(endpoint)
    except Exception as exc:
        if not _is_not_found(exc):
            raise
        endpoint_state = "ABSENT"
        endpoint_type = None

    try:
        index = _fetch_index_for_wait(client, index_name)
        idx_status = getattr(index, "status", None)
        index_exists = True
        index_ready = bool(getattr(idx_status, "ready", False))
        index_detailed_state = _index_state_name(idx_status) or None
        indexed_row_count = getattr(idx_status, "indexed_row_count", None)
    except Exception as exc:
        if not _is_not_found(exc):
            raise
        index_exists = False
        index_ready = False
        index_detailed_state = None
        indexed_row_count = None

    active_endpoints = _list_active_endpoints(client)
    return {
        "action": "status",
        "endpoint_name": endpoint_name,
        "endpoint_type": endpoint_type,
        "endpoint_state": endpoint_state,
        "index_name": index_name,
        "source_table": source_table,
        "index_exists": index_exists,
        "index_ready": index_ready,
        "index_detailed_state": index_detailed_state,
        "indexed_row_count": indexed_row_count,
        "active_workspace_endpoints": active_endpoints,
        "active_endpoint_count": len(active_endpoints),
    }


def sync_rag_index(
    client: WorkspaceClient,
    *,
    catalog: str,
    schema: str,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Trigger an incremental Delta Sync update and wait until the index is ready."""
    source_table, index_name = resolve_names(catalog, schema)
    sync_started = _trigger_sync_idempotently(client, index_name)
    index = _wait_for_index_ready(
        client,
        index_name,
        timeout_seconds=timeout_seconds,
        poll_interval=poll_interval,
        initial_delay_seconds=(
            min(5.0, poll_interval) if sync_started and poll_interval > 0 else 0.0
        ),
        sleep_fn=sleep_fn,
    )
    idx_status = getattr(index, "status", None)
    return {
        "action": "sync",
        "index_name": index_name,
        "source_table": source_table,
        "sync_started": sync_started,
        "index_ready": bool(getattr(idx_status, "ready", False)),
        "indexed_row_count": getattr(idx_status, "indexed_row_count", None),
    }


def tear_down_rag(
    client: WorkspaceClient,
    *,
    catalog: str,
    schema: str,
    endpoint_name: str = DEFAULT_ENDPOINT_NAME,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    poll_interval: float = DEFAULT_POLL_INTERVAL_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Idempotently delete the Vector Search index first, then the endpoint."""
    _, index_name = resolve_names(catalog, schema)

    index_deleted = False
    try:
        client.vector_search_indexes.delete_index(index_name=index_name)
        index_deleted = True
    except Exception as exc:
        if not _is_not_found(exc):
            raise
    if index_deleted:
        _wait_for_index_deleted(
            client,
            index_name,
            timeout_seconds=timeout_seconds,
            poll_interval=poll_interval,
            sleep_fn=sleep_fn,
        )

    endpoint_deleted = False
    try:
        client.vector_search_endpoints.delete_endpoint(endpoint_name=endpoint_name)
        endpoint_deleted = True
    except Exception as exc:
        if not _is_not_found(exc):
            raise
    if endpoint_deleted:
        _wait_for_endpoint_deleted(
            client,
            endpoint_name,
            timeout_seconds=timeout_seconds,
            poll_interval=poll_interval,
            sleep_fn=sleep_fn,
        )

    remaining = _list_active_endpoints(client)
    if any(ep["name"] == endpoint_name for ep in remaining):
        raise RuntimeError(f"Endpoint {endpoint_name} still active after teardown.")

    return {
        "action": "down",
        "endpoint_name": endpoint_name,
        "index_name": index_name,
        "index_deleted": index_deleted,
        "endpoint_deleted": endpoint_deleted,
        "remaining_active_endpoints": remaining,
        "remaining_active_count": len(remaining),
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Manage ephemeral InsureOps Vector Search endpoint and DELTA_SYNC index",
    )
    parser.add_argument(
        "--action",
        choices=("up", "status", "sync", "down"),
        required=True,
        help="Lifecycle operation to run",
    )
    parser.add_argument("--catalog", required=True, help="Unity Catalog catalog name")
    parser.add_argument("--schema", required=True, help="Unity Catalog schema name")
    parser.add_argument("--endpoint-name", default=DEFAULT_ENDPOINT_NAME)
    parser.add_argument("--timeout-seconds", type=int, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--profile", default=None, help="Databricks CLI profile name")
    parser.add_argument(
        "--assert-zero-endpoints",
        action="store_true",
        help="With --action status, exit non-zero if any active Vector Search endpoint exists",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for Vector Search lifecycle actions."""
    args = _parse_args(argv)
    client = WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()

    if args.action == "up":
        result = ensure_rag_up(
            client,
            catalog=args.catalog,
            schema=args.schema,
            endpoint_name=args.endpoint_name,
            timeout_seconds=args.timeout_seconds,
        )
    elif args.action == "status":
        result = get_rag_status(
            client,
            catalog=args.catalog,
            schema=args.schema,
            endpoint_name=args.endpoint_name,
        )
    elif args.action == "sync":
        result = sync_rag_index(
            client,
            catalog=args.catalog,
            schema=args.schema,
            timeout_seconds=args.timeout_seconds,
        )
    else:
        result = tear_down_rag(
            client,
            catalog=args.catalog,
            schema=args.schema,
            endpoint_name=args.endpoint_name,
            timeout_seconds=args.timeout_seconds,
        )

    print(json.dumps(result, indent=2))
    if (
        args.action == "status"
        and args.assert_zero_endpoints
        and result["active_endpoint_count"] > 0
    ):
        return 1
    return 0


if __name__ == "__main__":
    rc = main()
    if rc != 0:
        raise SystemExit(rc)
