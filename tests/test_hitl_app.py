"""Offline unit and security contract tests for the Milestone 5 HITL Databricks App."""

from __future__ import annotations

import importlib
import os
import re
import subprocess
import sys
from collections.abc import Generator
from pathlib import Path
from typing import Any

import pytest
import yaml
from databricks.sdk.errors import PermissionDenied
from fastapi.testclient import TestClient
from mlflow.types.responses import (
    ResponsesAgentRequest,
    ResponsesAgentResponse,
    ResponsesAgentStreamEvent,
)

from src.agents.underwriting_agent import (
    OBO_USER_TOKEN,
    UnderwritingAgent,
    resolve_workspace_client,
)
from src.app.app import AppSettings, create_app, load_settings

_APP_MODULE = importlib.import_module("src.app.app")


def _dev_settings(*, require_obo: bool = True) -> AppSettings:
    return AppSettings(
        catalog="insureops_dev",
        schema="underwriting",
        warehouse_id="66112ab93958d237",
        llm_endpoint="databricks-meta-llama-3-3-70b-instruct",
        embedding_endpoint="databricks-gte-large-en",
        require_obo=require_obo,
        prefer_vector_search=False,
        profile=None,
    )


class _StubCurrentUser:
    def __init__(self, user_name: str = "sdk_user@insureops.com") -> None:
        self._user_name = user_name

    def me(self) -> Any:
        return type("Me", (), {"user_name": self._user_name})()


class _StubWorkspaceClient:
    def __init__(
        self, user_name: str = "sdk_user@insureops.com", *, host: str = "https://adb.test"
    ) -> None:
        self.current_user = _StubCurrentUser(user_name=user_name)
        self.config = type("Cfg", (), {"host": host})()
        self.closed = False
        self.api_client = type("ApiClient", (), {"_sessions": []})()


class _StubAgent:
    def __init__(self) -> None:
        self.predict_tokens: list[str | None] = []
        self.stream_tokens: list[str | None] = []
        self.quarantine_calls = 0
        self.closed = False

    def query_quarantine_queue(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        self.quarantine_calls += 1
        return []

    def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
        self.predict_tokens.append(OBO_USER_TOKEN.get())
        return ResponsesAgentResponse(
            output=[
                UnderwritingAgent.create_text_output_item(
                    text="POL-1001 is ACTIVE and within frontline bind limits.",
                    id="msg_sync_1",
                )
            ],
            custom_outputs={
                "retrieval_backend": "delta_cosine",
                "bind_refused": False,
                "pii_redacted": False,
                "tools_invoked": ["get_policy_claims(POL-1001)"],
            },
        )

    def predict_stream(
        self, request: ResponsesAgentRequest
    ) -> Generator[ResponsesAgentStreamEvent, None, None]:
        self.stream_tokens.append(OBO_USER_TOKEN.get())
        yield ResponsesAgentStreamEvent(
            **UnderwritingAgent.create_text_delta(delta="CLM-9004 ", item_id="msg_stream_1")
        )
        self.stream_tokens.append(OBO_USER_TOKEN.get())
        yield ResponsesAgentStreamEvent(
            **UnderwritingAgent.create_text_delta(delta="is QUARANTINED.", item_id="msg_stream_1")
        )
        self.stream_tokens.append(OBO_USER_TOKEN.get())
        yield ResponsesAgentStreamEvent(
            type="response.output_item.done",
            item=UnderwritingAgent.create_text_output_item(
                text="CLM-9004 is QUARANTINED.",
                id="msg_stream_1",
            ),
            custom_outputs={
                "retrieval_backend": "delta_cosine",
                "bind_refused": False,
                "pii_redacted": False,
                "tools_invoked": ["get_quarantine_queue(20, CLM-9004)"],
            },
        )

    def close(self) -> None:
        self.closed = True


def test_health_and_root_html_security_headers() -> None:
    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(app) as client:
        health_resp = client.get("/health")
        assert health_resp.status_code == 200
        assert health_resp.json() == {
            "status": "ok",
            "catalog": "insureops_dev",
            "schema": "underwriting",
            "require_obo": True,
        }

        root_resp = client.get("/")
        assert root_resp.status_code == 200
        assert "no-store" in root_resp.headers["cache-control"]
        assert "require-trusted-types-for 'script'" in root_resp.headers["content-security-policy"]
        assert root_resp.headers["x-content-type-options"] == "nosniff"
        assert root_resp.headers["x-frame-options"] == "DENY"
        assert root_resp.headers["referrer-policy"] == "strict-origin-when-cross-origin"
        assert root_resp.headers["cross-origin-opener-policy"] == "same-origin-allow-popups"
        assert root_resp.headers["cross-origin-resource-policy"] == "same-origin"
        assert "camera=()" in root_resp.headers["permissions-policy"]
        assert "HITL Quarantine &amp; Underwriting Workbench" in root_resp.text

        assert client.get("/static/styles.css").status_code == 200
        assert client.get("/static/app.js").status_code == 200


def test_fetch_metadata_blocks_cross_site_post_and_allows_same_origin() -> None:
    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(app) as client:
        blocked_decision = client.post(
            "/hitl/decision",
            headers={"Sec-Fetch-Site": "cross-site"},
            json={"claim_id": "CLM-9004", "decision": "APPROVE", "rationale": "Looks valid."},
        )
        assert blocked_decision.status_code == 403
        assert blocked_decision.headers["x-frame-options"] == "DENY"

        blocked_chat = client.post(
            "/api/invocations",
            headers={"Sec-Fetch-Site": "cross-site"},
            json={"input": [{"role": "user", "content": "hi"}], "stream": False},
        )
        assert blocked_chat.status_code == 403

        same_origin_no_token = client.post(
            "/hitl/decision",
            headers={"Sec-Fetch-Site": "same-origin"},
            json={"claim_id": "CLM-9004", "decision": "APPROVE", "rationale": "Looks valid."},
        )
        assert same_origin_no_token.status_code == 401


def test_obo_missing_token_returns_401_across_protected_routes() -> None:
    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(app) as client:
        assert client.get("/hitl/quarantine").status_code == 401
        assert (
            client.get("/hitl/quarantine", headers={"x-forwarded-access-token": "   "}).status_code
            == 401
        )
        assert (
            client.post(
                "/hitl/decision",
                json={"claim_id": "CLM-9004", "decision": "APPROVE", "rationale": "Looks valid."},
            ).status_code
            == 401
        )
        assert (
            client.post(
                "/api/invocations",
                json={"input": [{"role": "user", "content": "POL-1001"}], "stream": False},
            ).status_code
            == 401
        )
        assert (
            client.post(
                "/api/invocations",
                json={"input": [{"role": "user", "content": "POL-1001"}], "stream": True},
            ).status_code
            == 401
        )


def test_quarantine_queue_executes_parameterized_sql_and_enriches_math_variance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = _StubAgent()
    observed_tokens: list[str | None] = []
    executed: list[tuple[str, list[Any]]] = []
    closed_clients: list[Any] = []

    def fake_resolve(
        fallback_ws: Any = None, *, profile: str | None = None, default_host: str | None = None
    ) -> Any:
        observed_tokens.append(OBO_USER_TOKEN.get())
        return _StubWorkspaceClient()

    def fake_close(ws: Any) -> None:
        closed_clients.append(ws)

    def fake_execute_sql(
        ws: Any, warehouse_id: str, statement: str, *, params: list[Any] | None = None, **_: Any
    ):
        executed.append((statement, params or []))
        cols = [
            "claim_id",
            "policy_id",
            "region",
            "paid_amount",
            "reserve_amount",
            "incurred_amount",
            "validation_status",
            "effective_status",
            "quarantine_reason",
            "min_confidence",
            "loss_description",
        ]
        rows = [
            [
                "CLM-9004",
                "POL-1001",
                "US_EAST",
                "15000.00",
                "10000.00",
                "29500.00",
                "QUARANTINED",
                "QUARANTINED",
                "MATH_RECONCILIATION_MISMATCH",
                "0.91",
                "Roof storm repair",
            ]
        ]
        return cols, rows

    monkeypatch.setattr(_APP_MODULE, "resolve_workspace_client", fake_resolve)
    monkeypatch.setattr(_APP_MODULE, "close_workspace_session", fake_close)
    monkeypatch.setattr(_APP_MODULE, "execute_sql_statement", fake_execute_sql)

    app = create_app(settings=_dev_settings(require_obo=True), agent=agent)
    with TestClient(app) as client:
        resp = client.get(
            "/hitl/quarantine?limit=15&claim_id=clm-9004",
            headers={"x-forwarded-access-token": "obo_tok_queue"},
        )
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 1
    assert body["items"][0]["claim_id"] == "CLM-9004"
    assert body["items"][0]["reconciliation_variance"] == "4500.00"
    assert observed_tokens == ["obo_tok_queue"]
    assert OBO_USER_TOKEN.get() is None
    assert len(closed_clients) == 1
    assert agent.quarantine_calls == 0
    assert "get_quarantine_queue(:p_limit, :p_claim_id)" in executed[0][0]
    assert [(p.name, p.value) for p in executed[0][1]] == [
        ("p_limit", "15"),
        ("p_claim_id", "CLM-9004"),
    ]


def test_hitl_decision_validation_422_on_math_mismatch_and_negative_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sql_calls = 0

    def fake_execute_sql(*args: Any, **kwargs: Any):
        nonlocal sql_calls
        sql_calls += 1
        return [], []

    monkeypatch.setattr(_APP_MODULE, "execute_sql_statement", fake_execute_sql)
    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())

    with TestClient(app) as client:
        headers = {"x-forwarded-access-token": "obo_tok_1", "x-forwarded-email": "uw@insureops.com"}

        mismatch_resp = client.post(
            "/hitl/decision",
            headers=headers,
            json={
                "claim_id": "CLM-9004",
                "decision": "OVERRIDE_VALUES",
                "override_paid": "10000.00",
                "override_reserve": "5000.00",
                "override_incurred": "19500.00",
                "rationale": "Testing math failure",
            },
        )
        assert mismatch_resp.status_code == 422

        negative_resp = client.post(
            "/hitl/decision",
            headers=headers,
            json={
                "claim_id": "CLM-9009",
                "decision": "OVERRIDE_VALUES",
                "override_paid": "-100.00",
                "override_reserve": "200.00",
                "override_incurred": "100.00",
                "rationale": "Negative override should fail",
            },
        )
        assert negative_resp.status_code == 422

        missing_override_resp = client.post(
            "/hitl/decision",
            headers=headers,
            json={
                "claim_id": "CLM-9004",
                "decision": "OVERRIDE_VALUES",
                "override_paid": "10000.00",
                "rationale": "Missing fields",
            },
        )
        assert missing_override_resp.status_code == 422
    assert sql_calls == 0


def test_hitl_decision_404_when_claim_missing_and_409_when_already_valid_or_reviewed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lookup_responses: list[tuple[list[str], list[list[Any]]]] = [
        (["claim_id", "validation_status", "effective_status", "source_extracted_at"], []),
        (
            ["claim_id", "validation_status", "effective_status", "source_extracted_at"],
            [["CLM-1001", "VALID", "VALID", "2026-11-20 10:00:00"]],
        ),
        (
            ["claim_id", "validation_status", "effective_status", "source_extracted_at"],
            [["CLM-9004", "QUARANTINED", "OVERRIDDEN", "2026-11-20 10:00:00"]],
        ),
    ]

    monkeypatch.setattr(
        _APP_MODULE, "resolve_workspace_client", lambda *a, **k: _StubWorkspaceClient()
    )
    monkeypatch.setattr(_APP_MODULE, "close_workspace_session", lambda *_: None)
    monkeypatch.setattr(
        _APP_MODULE, "execute_sql_statement", lambda *a, **k: lookup_responses.pop(0)
    )

    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    headers = {"x-forwarded-access-token": "obo_tok_1", "x-forwarded-email": "uw@insureops.com"}
    with TestClient(app) as client:
        r_404 = client.post(
            "/hitl/decision",
            headers=headers,
            json={"claim_id": "CLM-404", "decision": "APPROVE", "rationale": "Approve test"},
        )
        assert r_404.status_code == 404

        r_valid = client.post(
            "/hitl/decision",
            headers=headers,
            json={"claim_id": "CLM-1001", "decision": "APPROVE", "rationale": "Approve valid"},
        )
        assert r_valid.status_code == 409
        assert "already VALID" in r_valid.json()["detail"]

        r_reviewed = client.post(
            "/hitl/decision",
            headers=headers,
            json={"claim_id": "CLM-9004", "decision": "REJECT", "rationale": "Reject duplicate"},
        )
        assert r_reviewed.status_code == 409
        assert "already been reviewed" in r_reviewed.json()["detail"]


def test_hitl_decision_canonical_claim_id_and_string_zero_inserted_rows_returns_409(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, dict[str, str]]] = []
    inserted_values = ["1", "0"]

    def fake_execute_sql(
        ws: Any, warehouse_id: str, statement: str, *, params: list[Any] | None = None, **_: Any
    ):
        param_map = {p.name: p.value for p in (params or [])}
        calls.append((statement, param_map))
        if "FROM insureops_dev.underwriting.v_effective_claims" in statement:
            return (
                ["claim_id", "validation_status", "effective_status", "source_extracted_at"],
                [["CLM-9004", "QUARANTINED", "QUARANTINED", "2026-11-20 12:30:00"]],
            )
        return (
            ["num_affected_rows", "num_updated_rows", "num_deleted_rows", "num_inserted_rows"],
            [["1", "0", "0", inserted_values.pop(0)]],
        )

    monkeypatch.setattr(
        _APP_MODULE, "resolve_workspace_client", lambda *a, **k: _StubWorkspaceClient()
    )
    monkeypatch.setattr(_APP_MODULE, "close_workspace_session", lambda *_: None)
    monkeypatch.setattr(_APP_MODULE, "execute_sql_statement", fake_execute_sql)

    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    headers = {"x-forwarded-access-token": "obo_tok_1", "x-forwarded-email": "uw@insureops.com"}
    with TestClient(app) as client:
        ok_resp = client.post(
            "/hitl/decision",
            headers=headers,
            json={
                "claim_id": " clm-9004 ",
                "decision": "OVERRIDE_VALUES",
                "override_paid": "$10,000",
                "override_reserve": 5000,
                "override_incurred": "15000.00",
                "rationale": "Corrected incurred to Paid + Reserve.",
            },
        )
        assert ok_resp.status_code == 200
        body = ok_resp.json()
        assert body["claim_id"] == "CLM-9004"
        assert body["effective_status"] == "OVERRIDDEN"
        assert body["override_paid"] == "10000.00"
        assert body["override_reserve"] == "5000.00"
        assert body["override_incurred"] == "15000.00"
        assert body["reviewer_principal"] == "uw@insureops.com"

        merge_params = calls[1][1]
        assert merge_params["p_claim_id"] == "CLM-9004"
        assert merge_params["p_override_paid"] == "10000.00"
        assert merge_params["p_override_reserve"] == "5000.00"
        assert merge_params["p_override_incurred"] == "15000.00"

        approve_zero_resp = client.post(
            "/hitl/decision",
            headers=headers,
            json={
                "claim_id": "CLM-9004",
                "decision": "APPROVE",
                "override_paid": "999.00",
                "rationale": "Raced duplicate submission.",
            },
        )
        assert approve_zero_resp.status_code == 409


@pytest.mark.parametrize(
    "error_message",
    [
        "Databricks SQL failed (FAILED): ConcurrentAppendException: Files added to table",
        "DELTA_CONCURRENT_APPEND: concurrent modification on silver_claim_reviews",
    ],
)
def test_hitl_decision_maps_delta_concurrent_append_exception_to_409(
    monkeypatch: pytest.MonkeyPatch,
    error_message: str,
) -> None:
    def fake_execute_sql(ws: Any, warehouse_id: str, statement: str, **_: Any):
        if "FROM insureops_dev.underwriting.v_effective_claims" in statement:
            return (
                ["claim_id", "validation_status", "effective_status", "source_extracted_at"],
                [["CLM-9009", "QUARANTINED", "QUARANTINED", "2026-11-20 12:30:00"]],
            )
        raise RuntimeError(error_message)

    monkeypatch.setattr(
        _APP_MODULE, "resolve_workspace_client", lambda *a, **k: _StubWorkspaceClient()
    )
    monkeypatch.setattr(_APP_MODULE, "close_workspace_session", lambda *_: None)
    monkeypatch.setattr(_APP_MODULE, "execute_sql_statement", fake_execute_sql)

    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(app) as client:
        resp = client.post(
            "/hitl/decision",
            headers={
                "x-forwarded-access-token": "obo_tok_1",
                "x-forwarded-email": "uw@insureops.com",
            },
            json={
                "claim_id": "CLM-9009",
                "decision": "REJECT",
                "rationale": "Reject negative claim.",
            },
        )
    assert resp.status_code == 409
    assert "Concurrent HITL review conflict" in resp.json()["detail"]


def test_hitl_decision_fail_closed_reviewer_principal(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_execute_sql(ws: Any, warehouse_id: str, statement: str, **_: Any):
        if "FROM insureops_dev.underwriting.v_effective_claims" in statement:
            return (
                ["claim_id", "validation_status", "effective_status", "source_extracted_at"],
                [["CLM-9004", "QUARANTINED", "QUARANTINED", "2026-11-20 12:30:00"]],
            )
        return (["num_inserted_rows"], [["1"]])

    monkeypatch.setattr(_APP_MODULE, "execute_sql_statement", fake_execute_sql)
    monkeypatch.setattr(_APP_MODULE, "close_workspace_session", lambda *_: None)

    monkeypatch.setattr(
        _APP_MODULE,
        "resolve_workspace_client",
        lambda *a, **k: _StubWorkspaceClient(user_name="me_fallback@insureops.com"),
    )
    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(app) as client:
        ok_resp = client.post(
            "/hitl/decision",
            headers={"x-forwarded-access-token": "obo_tok_1"},
            json={
                "claim_id": "CLM-9004",
                "decision": "APPROVE",
                "rationale": "Fallback identity test.",
            },
        )
    assert ok_resp.status_code == 200
    assert ok_resp.json()["reviewer_principal"] == "me_fallback@insureops.com"

    monkeypatch.setattr(
        _APP_MODULE,
        "resolve_workspace_client",
        lambda *a, **k: _StubWorkspaceClient(user_name=""),
    )
    with TestClient(app) as client:
        fail_resp = client.post(
            "/hitl/decision",
            headers={"x-forwarded-access-token": "obo_tok_1"},
            json={
                "claim_id": "CLM-9004",
                "decision": "APPROVE",
                "rationale": "Should fail closed.",
            },
        )
    assert fail_resp.status_code == 401


def test_invocations_sync_and_sse_stream_preserve_obo_token_across_chunks() -> None:
    agent = _StubAgent()
    app = create_app(settings=_dev_settings(require_obo=True), agent=agent)
    with TestClient(app) as client:
        sync_resp = client.post(
            "/api/invocations",
            headers={"x-forwarded-access-token": "obo_sync_secret"},
            json={"input": [{"role": "user", "content": "Inspect POL-1001"}], "stream": False},
        )
        assert sync_resp.status_code == 200
        assert agent.predict_tokens == ["obo_sync_secret"]
        assert sync_resp.json()["custom_outputs"]["retrieval_backend"] == "delta_cosine"
        assert OBO_USER_TOKEN.get() is None

        with client.stream(
            "POST",
            "/api/invocations",
            headers={"x-forwarded-access-token": "obo_stream_secret"},
            json={"input": [{"role": "user", "content": "Inspect CLM-9004"}], "stream": True},
        ) as stream_resp:
            assert stream_resp.status_code == 200
            assert "text/event-stream" in stream_resp.headers["content-type"]
            assert stream_resp.headers["x-accel-buffering"] == "no"
            raw_body = "".join(stream_resp.iter_text())

        assert raw_body.startswith(": stream-open\n\n")
        assert '"delta": "CLM-9004 "' in raw_body
        assert '"delta": "is QUARANTINED."' in raw_body
        assert '"type": "response.output_item.done"' in raw_body
        assert raw_body.rstrip().endswith("data: [DONE]")
        expected_tokens = ["obo_stream_secret"] * 3
        assert agent.stream_tokens == expected_tokens
        assert OBO_USER_TOKEN.get() is None


def test_bare_databricks_host_normalized_in_resolve_workspace_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    class _FakeOboWorkspaceClient:
        def __init__(self, *, host: str, token: str, auth_type: str) -> None:
            captured["host"] = host
            captured["token"] = token
            captured["auth_type"] = auth_type
            self.config = type("Cfg", (), {"host": host})()

    agent_mod = importlib.import_module("src.agents.underwriting_agent")
    monkeypatch.setattr(agent_mod, "WorkspaceClient", _FakeOboWorkspaceClient)
    monkeypatch.setenv("DATABRICKS_HOST", "adb-example.17.azuredatabricks.net")
    token = OBO_USER_TOKEN.set("obo_tok_host_check")
    try:
        ws = resolve_workspace_client()
        assert ws.config.host == "https://adb-example.17.azuredatabricks.net"
        assert captured == {
            "host": "https://adb-example.17.azuredatabricks.net",
            "token": "obo_tok_host_check",
            "auth_type": "pat",
        }

        monkeypatch.setenv("DATABRICKS_HOST", "http://adb-example.17.azuredatabricks.net")
        with pytest.raises(RuntimeError, match="https://"):
            resolve_workspace_client()
    finally:
        OBO_USER_TOKEN.reset(token)


def test_structured_logs_exclude_tokens_and_pii(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def failing_execute_sql(*args: Any, **kwargs: Any):
        raise PermissionDenied(
            "Forbidden for user secret@broker.com with SSN 123-45-6789 using obo_top_secret_token"
        )

    monkeypatch.setattr(
        _APP_MODULE, "resolve_workspace_client", lambda *a, **k: _StubWorkspaceClient()
    )
    monkeypatch.setattr(_APP_MODULE, "close_workspace_session", lambda *_: None)
    monkeypatch.setattr(_APP_MODULE, "execute_sql_statement", failing_execute_sql)

    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(app) as client:
        resp = client.get(
            "/hitl/quarantine",
            headers={
                "x-forwarded-access-token": "obo_top_secret_token",
                "x-forwarded-email": "secret@broker.com",
            },
        )
    assert resp.status_code == 403
    captured_stdout = capsys.readouterr().out
    assert "obo_top_secret_token" not in captured_stdout
    assert "secret@broker.com" not in captured_stdout
    assert "123-45-6789" not in captured_stdout
    assert "[REDACTED_SSN]" in captured_stdout


def test_pyspark_absent_import_of_financials_and_app() -> None:
    script = """
import importlib.abc, sys
class _BlockPySpark(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if fullname == "pyspark" or fullname.startswith("pyspark."):
            raise ModuleNotFoundError("No module named 'pyspark'")
        return None
sys.meta_path.insert(0, _BlockPySpark())
from decimal import Decimal
from src.common.financials import (
    DECIMAL_MONEY_TYPE,
    parse_currency_columns,
    parse_decimal,
    reconcile_amounts,
)
from src.app.app import create_app
assert DECIMAL_MONEY_TYPE is None
assert parse_decimal("$10,000.00") == Decimal("10000.00")
ok, diff = reconcile_amounts(Decimal("100.00"), Decimal("50.00"), Decimal("150.00"))
assert ok and diff == Decimal("0.00")
assert create_app() is not None
try:
    parse_currency_columns(None, ["paid_amount"])
except ModuleNotFoundError:
    pass
else:
    raise AssertionError("parse_currency_columns must raise ModuleNotFoundError without pyspark")
"""
    repo_root = Path(__file__).resolve().parents[1]
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stderr: {proc.stderr}"


def test_bundle_app_yaml_and_static_assets_contract() -> None:
    repo_root = Path(__file__).resolve().parents[1]

    app_yaml = yaml.safe_load((repo_root / "app.yaml").read_text(encoding="utf-8"))
    app_bundle = yaml.safe_load(
        (repo_root / "resources" / "underwriting_app.app.yml").read_text(encoding="utf-8")
    )
    experiments_bundle = yaml.safe_load(
        (repo_root / "resources" / "experiments.yml").read_text(encoding="utf-8")
    )
    databricks_yaml = yaml.safe_load((repo_root / "databricks.yml").read_text(encoding="utf-8"))
    databricks_ignore = (repo_root / ".databricksignore").read_text(encoding="utf-8")

    assert "experiments" not in app_bundle["resources"]
    app_def = app_bundle["resources"]["apps"]["insureops_hitl_app"]
    resource_names = {entry["name"] for entry in app_def["resources"]}
    env_value_froms = {entry["valueFrom"] for entry in app_yaml["env"] if "valueFrom" in entry}
    assert env_value_froms <= resource_names
    assert "telemetry_export_destinations" not in app_def
    assert "iam.current-user:read" not in app_def["user_api_scopes"]
    assert "sql" in app_def["user_api_scopes"]
    assert "model-serving" in app_def["user_api_scopes"]
    exp_def = experiments_bundle["resources"]["experiments"]["insureops_hitl_experiment"]
    assert "description" not in exp_def

    assert "*.md" not in databricks_yaml["sync"]["exclude"]
    assert "README.md" not in databricks_yaml["sync"]["exclude"]
    assert "README.md" not in databricks_ignore.splitlines()
    assert any("experiments.yml" in item for item in databricks_yaml["include"])
    assert any("underwriting_app.app.yml" in item for item in databricks_yaml["include"])

    index_html = (repo_root / "src" / "app" / "static" / "index.html").read_text(encoding="utf-8")
    assert "onclick=" not in index_html.lower()
    assert "style=" not in index_html.lower()
    assert "<style" not in index_html.lower()
    assert not re.search(r"<script(?![^>]*\bsrc=)", index_html, re.IGNORECASE)
    assert 'closedby="any"' in index_html

    app_js = (repo_root / "src" / "app" / "static" / "app.js").read_text(encoding="utf-8")
    for forbidden_sink in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
        assert forbidden_sink not in app_js
    for required_symbol in ("isComposing", "closedBy", "showModal", "aria-invalid"):
        assert required_symbol in app_js

    guideline_ref = "`insureops`.`underwriting`.`silver_guideline_chunks`"
    settings = load_settings({"INSUREOPS_GUIDELINE_TABLE": guideline_ref})
    assert settings.catalog == "insureops"
    assert settings.schema == "underwriting"
    assert settings.require_obo is False

    app_env_settings = load_settings(
        {"DATABRICKS_APP_NAME": "insureops-uw-app", "DATABRICKS_HOST": "adb.test"}
    )
    assert app_env_settings.require_obo is True
    assert os.environ.get("REQUIREMENTS_TXT_UNUSED", "1") == "1"


def test_endorsement_folio_root_and_static_csp_invariants() -> None:
    import importlib

    from fastapi.testclient import TestClient

    app_mod = importlib.import_module("src.app.app")
    settings = app_mod.load_settings(
        {
            "DATABRICKS_HOST": "https://adb.test",
            "DATABRICKS_WAREHOUSE_ID": "wh-test",
            "INSUREOPS_CATALOG": "insureops_dev",
            "INSUREOPS_SCHEMA": "underwriting",
            "INSUREOPS_REQUIRE_OBO": "false",
        }
    )
    client = TestClient(app_mod.create_app(settings=settings, workspace_client=object()))

    resp = client.get("/")
    assert resp.status_code == 200
    csp = resp.headers.get("content-security-policy", "")
    assert "font-src 'self'" in csp
    assert "require-trusted-types-for 'script'" in csp
    assert "Endorsement Folio" in resp.text

    for retired in ("/v/1", "/v/2", "/v/3", "/v/99"):
        assert client.get(retired).status_code == 404

    assert client.get("/static/fonts/fonts.css").status_code == 200
    assert client.get("/static/shared/workbench_core.js").status_code == 200

    repo_root = Path(__file__).resolve().parents[1]
    static_dir = repo_root / "src" / "app" / "static"

    for retired_dir in ("v1", "v2", "v3"):
        assert not (static_dir / retired_dir).exists()

    html_src = (static_dir / "index.html").read_text(encoding="utf-8")
    assert 'closedby="any"' in html_src
    assert "onclick=" not in html_src.lower()
    assert "style=" not in html_src.lower()
    assert "<style" not in html_src.lower()
    assert "/static/fonts/fonts.css" in html_src
    assert "/static/shared/workbench_core.js" in html_src
    for removed in (
        'href="/v/1"',
        'href="/v/2"',
        'href="/v/3"',
        "auth-mode-badge",
        "Dev Bypass",
        "$1M Bind Cap",
    ):
        assert removed not in html_src

    css_src = (static_dir / "styles.css").read_text(encoding="utf-8")
    assert '[hidden]:not([hidden="until-found"])' in css_src
    assert "#faf7f2" not in css_src.lower()
    assert client.get("/static/styles.css").status_code == 200

    for rel_js in ("shared/workbench_core.js", "app.js"):
        js_src = (static_dir / rel_js).read_text(encoding="utf-8")
        for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
            assert banned not in js_src
        assert client.get(f"/static/{rel_js}").status_code == 200

    fonts_css = (static_dir / "fonts" / "fonts.css").read_text(encoding="utf-8")
    for dead_font in ("Public Sans", "Hanken Grotesk", "JetBrains Mono"):
        assert dead_font not in fonts_css
    core_js = (static_dir / "shared" / "workbench_core.js").read_text(encoding="utf-8")
    for dead_helper in ("wireDialogDismiss", "bindEnterSubmit", "fetchHealth"):
        assert dead_helper not in core_js


def test_policy_history_portfolio_routes_and_obo_401(monkeypatch) -> None:
    import importlib

    from fastapi.testclient import TestClient

    app_mod = importlib.import_module("src.app.app")

    obo_settings = app_mod.load_settings(
        {
            "DATABRICKS_HOST": "https://adb.test",
            "DATABRICKS_WAREHOUSE_ID": "wh-test",
            "INSUREOPS_CATALOG": "insureops_dev",
            "INSUREOPS_SCHEMA": "underwriting",
            "INSUREOPS_REQUIRE_OBO": "true",
        }
    )
    obo_client = TestClient(app_mod.create_app(settings=obo_settings, workspace_client=object()))
    for route in ("/hitl/policy/POL-1001", "/hitl/history", "/hitl/portfolio"):
        assert obo_client.get(route).status_code == 401

    sql_queries: list[str] = []

    def _fake_sql(_ws, _wid, sql, params=None):
        q = sql.strip()
        sql_queries.append(q)
        if "get_policy_claims" in q:
            pid = params[0].value if params else ""
            if pid == "POL-MISSING":
                return (["policy_id"], [])
            return (
                [
                    "policy_id",
                    "insured_name",
                    "broker_name",
                    "region",
                    "policy_year",
                    "coverage_line",
                    "written_premium",
                    "tiv_amount",
                    "limit_amount",
                    "policy_status",
                    "claim_id",
                    "paid_amount",
                    "reserve_amount",
                    "incurred_amount",
                    "validation_status",
                    "effective_status",
                ],
                [
                    [
                        pid,
                        "Harbor Logistics LLC",
                        "Willis",
                        "US-NE",
                        2026,
                        "Commercial Property",
                        "42000.00",
                        "3200000.00",
                        "750000.00",
                        "ACTIVE",
                        "CLM-9003",
                        "5000.00",
                        "2500.00",
                        "8000.00",
                        "QUARANTINED",
                        "QUARANTINED",
                    ]
                ],
            )
        if "WHERE review_decision IS NOT NULL" in q:
            return (
                [
                    "claim_id",
                    "policy_id",
                    "incurred_amount",
                    "effective_incurred_amount",
                    "effective_status",
                    "review_decision",
                    "reviewer_principal",
                    "review_rationale",
                ],
                [
                    [
                        "CLM-9004",
                        "POL-1001",
                        "14000.00",
                        "14500.00",
                        "OVERRIDDEN",
                        "OVERRIDE_VALUES",
                        "uw@example.com",
                        "Reconciled reserve.",
                    ]
                ],
            )
        if "GROUP BY g.region, g.policy_status, g.currency" in q:
            return (
                [
                    "region",
                    "policy_status",
                    "currency",
                    "policy_count",
                    "total_premium",
                    "total_tiv",
                    "total_incurred",
                    "claim_count",
                ],
                [["US-NE", "ACTIVE", "USD", 2, "80000.00", "5000000.00", "20000.00", 3]],
            )
        return (
            [
                "policy_id",
                "region",
                "policy_year",
                "coverage_line",
                "currency",
                "written_premium",
                "tiv_amount",
                "sov_total_insured",
                "total_incurred",
                "claim_count",
                "policy_status",
            ],
            [
                [
                    "POL-1001",
                    "US-NE",
                    2026,
                    "Commercial Property",
                    "USD",
                    "42000.00",
                    "3200000.00",
                    "3200000.00",
                    "14500.00",
                    2,
                    "ACTIVE",
                ]
            ],
        )

    monkeypatch.setattr(app_mod, "execute_sql_statement", _fake_sql)
    dev_settings = app_mod.load_settings(
        {
            "DATABRICKS_HOST": "https://adb.test",
            "DATABRICKS_WAREHOUSE_ID": "wh-test",
            "INSUREOPS_CATALOG": "insureops_dev",
            "INSUREOPS_SCHEMA": "underwriting",
            "INSUREOPS_REQUIRE_OBO": "false",
        }
    )
    client = TestClient(app_mod.create_app(settings=dev_settings, workspace_client=object()))

    pol_ok = client.get("/hitl/policy/POL-1001")
    assert pol_ok.status_code == 200
    assert pol_ok.json()["policy"]["insured_name"] == "Harbor Logistics LLC"
    assert pol_ok.json()["count"] == 1

    pol_missing = client.get("/hitl/policy/POL-MISSING")
    assert pol_missing.status_code == 200
    assert pol_missing.json()["policy"] is None
    assert pol_missing.json()["count"] == 0

    hist_resp = client.get("/hitl/history")
    assert hist_resp.status_code == 200
    assert hist_resp.json()["count"] == 1
    assert hist_resp.json()["items"][0]["claim_id"] == "CLM-9004"

    # Single-query path when len(policies) < limit computes live totals in Python
    sql_queries.clear()
    port_resp = client.get("/hitl/portfolio?limit=25")
    assert port_resp.status_code == 200
    assert len(sql_queries) == 1
    assert "v_effective_claims" in sql_queries[0]
    assert "FULL OUTER JOIN live_claims_agg" in sql_queries[0]
    assert "ORPHAN_CLAIM" in sql_queries[0]
    port_json = port_resp.json()
    assert port_json["totals"]["policy_count"] == 1
    assert port_json["totals"]["total_premium"] == "42000.00"
    assert port_json["totals"]["total_incurred"] == "14500.00"
    assert port_json["totals"]["claim_count"] == 2
    assert port_json["policies"][0]["policy_id"] == "POL-1001"

    # Truncated page path (len(policies) == limit) runs full-table agg_sql fallback
    sql_queries.clear()
    trunc_resp = client.get("/hitl/portfolio?limit=1")
    assert trunc_resp.status_code == 200
    assert len(sql_queries) == 2
    assert trunc_resp.json()["totals"]["policy_count"] == 2
    assert trunc_resp.json()["totals"]["total_premium"] == "80000.00"


def test_non_obo_reuses_agent_default_workspace_client(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib

    from databricks.sdk import WorkspaceClient
    from fastapi.testclient import TestClient

    app_mod = importlib.import_module("src.app.app")
    pooled_ws = object.__new__(WorkspaceClient)
    closed_clients: list[Any] = []

    class _AgentWithDefaultClient(_StubAgent):
        def __init__(self) -> None:
            super().__init__()
            self._default_workspace = pooled_ws

    seen_fallbacks: list[Any] = []

    def _fake_resolve(fallback_ws: Any = None, **_: Any) -> Any:
        seen_fallbacks.append(fallback_ws)
        return fallback_ws

    def _fake_sql(ws: Any, wid: str, sql: str, **_: Any):
        return (["claim_id"], [])

    monkeypatch.setattr(app_mod, "resolve_workspace_client", _fake_resolve)
    monkeypatch.setattr(app_mod, "close_workspace_session", closed_clients.append)
    monkeypatch.setattr(app_mod, "execute_sql_statement", _fake_sql)

    agent = _AgentWithDefaultClient()
    app = app_mod.create_app(settings=_dev_settings(require_obo=False), agent=agent)
    with TestClient(app) as client:
        resp = client.get("/hitl/quarantine")
    assert resp.status_code == 200
    assert seen_fallbacks == [pooled_ws]
    assert closed_clients == []
    assert agent.closed is False


def test_portfolio_separates_eur_and_usd_totals_without_mixing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import importlib

    from fastapi.testclient import TestClient

    app_mod = importlib.import_module("src.app.app")

    pol_cols = [
        "policy_id",
        "region",
        "policy_year",
        "coverage_line",
        "currency",
        "written_premium",
        "tiv_amount",
        "sov_total_insured",
        "total_incurred",
        "claim_count",
        "policy_status",
    ]
    pol_rows = [
        [
            "POL-1002",
            "EU-FR",
            2025,
            "Commercial Property",
            "EUR",
            "104500.00",
            "5000000.00",
            "4250000.00",
            "25000.00",
            1,
            "ACTIVE",
        ],
        [
            "POL-1004",
            "US-NY",
            2026,
            "General Liability",
            "USD",
            "84250.00",
            "3000000.00",
            "3000000.00",
            "28500.00",
            2,
            "ACTIVE",
        ],
    ]

    def _fake_sql(_ws: Any, _wid: str, sql: str, params: Any = None):
        if "GROUP BY g.region, g.policy_status, g.currency" in sql:
            return (
                [
                    "region",
                    "policy_status",
                    "currency",
                    "policy_count",
                    "total_premium",
                    "total_tiv",
                    "total_incurred",
                    "claim_count",
                ],
                [
                    ["EU-FR", "ACTIVE", "EUR", 1, "104500.00", "5000000.00", "25000.00", 1],
                    ["US-NY", "ACTIVE", "USD", 1, "84250.00", "3000000.00", "28500.00", 2],
                ],
            )
        lim = int(params[0].value) if params else 25
        return (pol_cols, pol_rows[:lim])

    monkeypatch.setattr(app_mod, "execute_sql_statement", _fake_sql)
    client = TestClient(
        app_mod.create_app(settings=_dev_settings(require_obo=False), workspace_client=object())
    )

    for url in ("/hitl/portfolio?limit=25", "/hitl/portfolio?limit=1"):
        resp = client.get(url)
        assert resp.status_code == 200
        body = resp.json()
        assert body["totals"]["is_mixed_currency"] is True
        assert body["totals"]["currency"] == "MIXED"
        assert body["totals"]["total_premium"] is None
        assert body["totals"]["total_incurred"] is None
        assert body["totals"]["loss_ratio_pct"] is None
        assert body["totals"]["policy_count"] == 2
        assert body["totals"]["claim_count"] == 3
        by_cur = {entry["currency"]: entry for entry in body["totals_by_currency"]}
        assert by_cur["EUR"]["total_premium"] == "104500.00"
        assert by_cur["EUR"]["total_incurred"] == "25000.00"
        assert by_cur["USD"]["total_premium"] == "84250.00"
        assert by_cur["USD"]["total_incurred"] == "28500.00"


def test_workbench_core_js_currency_null_and_markdown_override_parser() -> None:
    import json
    import shutil

    node_bin = shutil.which("node")
    assert node_bin is not None, "node executable must be available for static JS contract tests"

    repo_root = Path(__file__).resolve().parents[1]
    core_js_path = repo_root / "src" / "app" / "static" / "shared" / "workbench_core.js"
    app_js = (repo_root / "src" / "app" / "static" / "app.js").read_text(encoding="utf-8")

    assert "NULL_OR_MALFORMED_AMOUNT" in app_js
    assert "Missing Amount" in app_js
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write"):
        assert banned not in app_js

    script = f"""
global.window = global;
global.document = {{
  querySelectorAll: () => [],
  addEventListener: () => {{}},
  body: {{}},
}};
global.CSS = {{ supports: () => false }};
require({json.dumps(str(core_js_path))});
const C = global.window.InsureOpsCore;
const eur = C.formatMoney("98400.00", "EUR");
if (!eur.startsWith("€") || !eur.includes("98,400.00")) {{
  throw new Error("Unexpected EUR format: " + eur);
}}
const missing = C.formatMoney(null, "USD", {{ nullLabel: "Missing (NULL)" }});
if (missing !== "Missing (NULL)") {{
  throw new Error("Unexpected null format: " + missing);
}}
const promptText = [
  "Reported Paid: $15,000.00, Reserve: $10,000.00, Incurred: $30,000.00.",
  "Recommended override: **Paid Amount:** $15,000.00, " +
    "**Reserve Amount:** $10,000.00, **Incurred Amount:** $25,000.00."
].join("\\n");
const sugg = C.extractAgentOverrideSuggestion(promptText);
if (
  !sugg ||
  sugg.paid !== "15000.00" ||
  sugg.reserve !== "10000.00" ||
  sugg.incurred !== "25000.00"
) {{
  throw new Error("Unexpected override parse: " + JSON.stringify(sugg));
}}
"""
    proc = subprocess.run([node_bin, "-e", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"stderr: {proc.stderr}"


def test_obo_sql_workspace_cache_reuses_same_token_isolates_users_and_closes_on_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created: list[Any] = []
    closed: list[Any] = []

    def _fake_resolve(*_args: Any, **_kwargs: Any) -> Any:
        client = _StubWorkspaceClient(user_name=f"user_{len(created)}@insureops.com")
        created.append(client)
        return client

    def _fake_sql(_ws: Any, _wid: str, _sql: str, **_kwargs: Any):
        return (["claim_id"], [])

    monkeypatch.setattr(_APP_MODULE, "resolve_workspace_client", _fake_resolve)
    monkeypatch.setattr(_APP_MODULE, "close_workspace_session", closed.append)
    monkeypatch.setattr(_APP_MODULE, "execute_sql_statement", _fake_sql)

    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(app) as client:
        r1 = client.get("/hitl/quarantine", headers={"x-forwarded-access-token": "obo_user_a"})
        r2 = client.get("/hitl/quarantine", headers={"x-forwarded-access-token": "obo_user_a"})
        r3 = client.get("/hitl/quarantine", headers={"x-forwarded-access-token": "obo_user_b"})
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r3.status_code == 200
        assert len(created) == 2
        assert closed == []

    assert len(closed) == 2
    assert set(closed) == set(created)


def test_request_schemas_forbid_extra_fields_and_openapi_gated_by_obo() -> None:
    obo_app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(obo_app) as client:
        assert client.get("/openapi.json").status_code == 404
        assert client.get("/docs").status_code == 404
        assert client.get("/redoc").status_code == 404

        extra_decision = client.post(
            "/hitl/decision",
            headers={"x-forwarded-access-token": "obo_user_tok"},
            json={
                "claim_id": "CLM-9004",
                "decision": "APPROVE",
                "rationale": "Looks valid.",
                "unexpected_admin_flag": True,
            },
        )
        assert extra_decision.status_code == 422

        extra_chat = client.post(
            "/api/invocations",
            headers={"x-forwarded-access-token": "obo_user_tok"},
            json={
                "input": [{"role": "user", "content": "hi"}],
                "stream": False,
                "custom_inputs": {"obo_token": "smuggled"},
            },
        )
        assert extra_chat.status_code == 422

    open_app = create_app(settings=_dev_settings(require_obo=False), agent=_StubAgent())
    with TestClient(open_app) as client:
        assert client.get("/openapi.json").status_code == 200


def test_fetch_metadata_mutating_methods_and_vary_header_and_health_check() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    app_yaml = yaml.safe_load((repo_root / "app.yaml").read_text(encoding="utf-8"))
    assert app_yaml["health_check"] == {"path": "/health", "timeout_seconds": 60}

    app = create_app(settings=_dev_settings(require_obo=True), agent=_StubAgent())
    with TestClient(app) as client:
        for method in ("put", "patch", "delete"):
            blocked = getattr(client, method)(
                "/hitl/decision",
                headers={"Sec-Fetch-Site": "cross-site"},
            )
            assert blocked.status_code == 403
            assert "Sec-Fetch-Site" in blocked.headers.get("vary", "")

        health_resp = client.get("/health")
        assert health_resp.status_code == 200
        assert "Sec-Fetch-Site" in health_resp.headers.get("vary", "")
