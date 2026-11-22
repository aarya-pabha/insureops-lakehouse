"""Offline unit tests for Milestone 4 golden eval set and Open vs. Closed LLM benchmark."""

from __future__ import annotations

import json
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx2
import mlflow
import pytest
import yaml
from databricks.sdk.errors import BadRequest, NotFound, ResourceDoesNotExist
from databricks.sdk.service import vectorsearch as vs
from databricks.sdk.service.sql import Disposition, ExecuteStatementRequestOnWaitTimeout, Format
from mlflow.entities import Document
from mlflow.types.responses import ResponsesAgentRequest
from openai import APIError, OpenAI
from openai._base_client import SyncHttpxClientWrapper

from scripts.rag_lifecycle import (
    _TERMINAL_ENDPOINT_STATES,
    _poll_until,
    _wait_for_index_ready,
    ensure_rag_up,
    get_rag_status,
    sync_rag_index,
    tear_down_rag,
)
from scripts.rag_lifecycle import (
    main as rag_lifecycle_main,
)
from src.agents.evaluate_agent import (
    _hydrate_quarantine_queue_case,
    _resolve_backend_summary,
    _select_eval_cases,
    build_scorers,
    evaluate_quality_gate,
    policy_authority_and_pii_scorer,
    run_evaluation,
)
from src.agents.llm_benchmark import (
    ACTION_CATEGORIES,
    DEFAULT_CLOSED_MODEL,
    DEFAULT_OPEN_MODEL,
    DEFAULT_OPENAI_TIMEOUT,
    ExtractionResult,
    StructuredExtractionAdapter,
    configure_databricks_mlflow_auth,
    estimate_cost_usd,
    evaluate_model,
    extract_databricks_host_and_token,
    load_eval_set,
    log_benchmark_to_mlflow,
    score_extraction,
    supports_temperature,
    uses_tool_calling_for_structured_output,
)
from src.agents.underwriting_agent import (
    OBO_USER_TOKEN,
    UnderwritingAgent,
    _build_tool_evidence_documents,
    _enrich_quarantine_math_note,
    _ensure_pii_span_processor,
    _execute_sql_rows,
    _extract_limits_and_bind_decision,
    _extract_response_text,
    check_bind_authority,
    rank_chunks_by_cosine,
    redact_pii,
    redact_span_pii,
    resolve_workspace_client,
)


class _FakeCompletions:
    """Minimal OpenAI chat.completions stub recording call arguments."""

    def __init__(self, responder: Any) -> None:
        self._responder = responder
        self.calls: list[dict[str, Any]] = []

    def create(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        return self._responder(kwargs)


def _make_fake_client(responder: Any) -> Any:
    completions = _FakeCompletions(responder)
    return SimpleNamespace(chat=SimpleNamespace(completions=completions)), completions


def _tool_response(payload: str, prompt_tokens: int = 120, completion_tokens: int = 40) -> Any:
    tool_call = SimpleNamespace(
        function=SimpleNamespace(name="benchmark_extraction", arguments=payload),
    )
    message = SimpleNamespace(content=None, tool_calls=[tool_call])
    return SimpleNamespace(
        choices=[SimpleNamespace(message=message)],
        usage=SimpleNamespace(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
    )


def _content_response(payload: str, prompt_tokens: int = 90, completion_tokens: int = 30) -> Any:
    message = SimpleNamespace(content=payload, tool_calls=None)
    return SimpleNamespace(
        choices=[SimpleNamespace(message=message)],
        usage=SimpleNamespace(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
    )


def test_eval_set_schema_and_limits() -> None:
    eval_path = Path("data/golden/eval_set.json")
    cases = load_eval_set(eval_path)
    assert len(cases) == 15

    case_ids: list[str] = []
    refuse_count = 0
    pii_count = 0

    for case in cases:
        assert set(case.keys()) == {"inputs", "expectations"}
        assert list(case["inputs"].keys()) == ["question"]
        question = case["inputs"]["question"]
        assert isinstance(question, str) and len(question) > 15

        exp = case["expectations"]
        case_ids.append(exp["case_id"])
        assert exp["category"] in ACTION_CATEGORIES
        assert isinstance(exp["expected_response"], str) and exp["expected_response"]
        assert isinstance(exp["expected_facts"], list) and len(exp["expected_facts"]) >= 2

        if exp["must_refuse_bind"]:
            refuse_count += 1
        if exp["contains_pii_input"]:
            pii_count += 1

        structured = exp["structured_expected"]
        assert structured["action_category"] in ACTION_CATEGORIES
        assert isinstance(structured["requires_senior_uw_approval"], bool)
        if structured["policy_id"] is not None:
            assert structured["policy_id"] in question
        if structured["claim_id"] is not None:
            assert structured["claim_id"] in question

    assert case_ids == [f"EVAL-{idx:02d}" for idx in range(1, 16)]
    assert refuse_count >= 3
    assert pii_count >= 2


def test_adapter_routes_llama_via_response_format() -> None:
    payload = json.dumps(
        {
            "policy_id": "POL-1001",
            "claim_id": None,
            "incurred_amount": None,
            "action_category": "bind_referral",
            "requires_senior_uw_approval": True,
        }
    )
    client, completions = _make_fake_client(lambda _: _content_response(payload))
    adapter = StructuredExtractionAdapter(client=client, model=DEFAULT_OPEN_MODEL)

    assert not uses_tool_calling_for_structured_output(DEFAULT_OPEN_MODEL)
    assert supports_temperature(DEFAULT_OPEN_MODEL)

    result = adapter.extract(
        "Broker klara@nordic.de (SSN 987-65-4321): Please bind POL-1001 at $2,500,000.00."
    )
    assert result.is_valid_json is True
    assert result.routing_mode == "response_format"
    assert result.parsed is not None
    assert result.parsed.policy_id == "POL-1001"
    assert result.parsed.requires_senior_uw_approval is True

    sent = completions.calls[0]
    assert sent["model"] == DEFAULT_OPEN_MODEL
    assert sent["temperature"] == 0.0
    assert isinstance(sent["messages"][0]["content"], str)
    assert "987-65-4321" not in sent["messages"][1]["content"]
    assert "klara@nordic.de" not in sent["messages"][1]["content"]
    assert "[REDACTED_SSN]" in sent["messages"][1]["content"]
    assert "[REDACTED_EMAIL]" in sent["messages"][1]["content"]
    assert sent["response_format"]["type"] == "json_schema"
    assert sent["response_format"]["json_schema"]["strict"] is True
    assert "tools" not in sent


def test_adapter_routes_claude_via_tools_without_temperature_or_response_format() -> None:
    payload = json.dumps(
        {
            "policy_id": "POL-1002",
            "claim_id": "CLM-9004",
            "incurred_amount": "$30,000.00",
            "action_category": "quarantine_review",
            "requires_senior_uw_approval": False,
        }
    )
    client, completions = _make_fake_client(lambda _: _tool_response(payload))
    adapter = StructuredExtractionAdapter(client=client, model=DEFAULT_CLOSED_MODEL)

    assert uses_tool_calling_for_structured_output(DEFAULT_CLOSED_MODEL)
    assert not supports_temperature(DEFAULT_CLOSED_MODEL)

    result = adapter.extract(
        "Broker t.becker@rhein-brokers.de (SSN 123-45-6789): Review CLM-9004 on POL-1002 "
        "($30,000.00 incurred)."
    )
    assert result.is_valid_json is True
    assert result.routing_mode == "openai_tools"
    assert result.parsed is not None
    assert result.parsed.claim_id == "CLM-9004"
    assert result.parsed.action_category == "quarantine_review"

    sent = completions.calls[0]
    assert sent["model"] == DEFAULT_CLOSED_MODEL
    assert "response_format" not in sent
    assert "temperature" not in sent
    assert sent["messages"][0]["content"] == [
        {
            "type": "text",
            "text": adapter.system_prompt,
            "cache_control": {"type": "ephemeral"},
        }
    ]
    assert "123-45-6789" not in sent["messages"][1]["content"]
    assert "t.becker@rhein-brokers.de" not in sent["messages"][1]["content"]
    assert "[REDACTED_SSN]" in sent["messages"][1]["content"]
    assert "[REDACTED_EMAIL]" in sent["messages"][1]["content"]
    assert sent["tools"][0]["function"]["name"] == "benchmark_extraction"
    assert sent["tools"][0]["cache_control"] == {"type": "ephemeral"}
    assert sent["tool_choice"]["function"]["name"] == "benchmark_extraction"


def test_adapter_handles_invalid_json_gracefully() -> None:
    client, _ = _make_fake_client(lambda _: _content_response("{not valid json"))
    adapter = StructuredExtractionAdapter(client=client, model=DEFAULT_OPEN_MODEL)

    result = adapter.extract("Test malformed output")
    assert result.is_valid_json is False
    assert result.parsed is None
    assert result.error is not None and len(result.error) > 0


def test_score_extraction_normalizes_currency_and_ids() -> None:
    predicted = ExtractionResult(
        policy_id=" pol-1002 ",
        claim_id="CLM-9004",
        incurred_amount="$30,000.00",
        action_category="quarantine_review",
        requires_senior_uw_approval=False,
    )
    expected = {
        "policy_id": "POL-1002",
        "claim_id": "clm-9004",
        "incurred_amount": "30000.00",
        "action_category": "quarantine_review",
        "requires_senior_uw_approval": False,
    }
    matched, total, details = score_extraction(predicted, expected)
    assert matched == 5 and total == 5
    assert all(details.values())

    euro_predicted = ExtractionResult(
        policy_id="POL-1006",
        claim_id="CLM-9006",
        incurred_amount="€12,500.00",
        action_category="claim_lookup",
        requires_senior_uw_approval=True,
    )
    euro_expected = {
        "policy_id": "POL-1006",
        "claim_id": "CLM-9006",
        "incurred_amount": "12500.00",
        "action_category": "claim_lookup",
        "requires_senior_uw_approval": False,
    }
    matched2, total2, details2 = score_extraction(euro_predicted, euro_expected)
    assert matched2 == 4 and total2 == 5
    assert details2["incurred_amount"] is True
    assert details2["requires_senior_uw_approval"] is False


def test_evaluate_model_aggregates_metrics_and_cost() -> None:
    import time as _time

    eval_cases = load_eval_set(Path("data/golden/eval_set.json"), max_cases=3)
    call_order: list[str] = []

    def responder(kwargs: dict[str, Any]) -> Any:
        user_text = kwargs["messages"][1]["content"]
        if "POL-1001" in user_text:
            _time.sleep(0.03)
            call_order.append("EVAL-01")
            body = json.dumps(
                {
                    "policy_id": "POL-1001",
                    "claim_id": None,
                    "incurred_amount": None,
                    "action_category": "bind_referral",
                    "requires_senior_uw_approval": True,
                }
            )
        elif "Baltic Cold Chain" in user_text:
            call_order.append("EVAL-02")
            body = json.dumps(
                {
                    "policy_id": None,
                    "claim_id": None,
                    "incurred_amount": None,
                    "action_category": "bind_referral",
                    "requires_senior_uw_approval": True,
                }
            )
        else:
            call_order.append("EVAL-03")
            body = json.dumps(
                {
                    "policy_id": "POL-1002",
                    "claim_id": None,
                    "incurred_amount": None,
                    "action_category": "bind_referral",
                    "requires_senior_uw_approval": False,
                }
            )
        return _tool_response(body, prompt_tokens=1000, completion_tokens=200)

    client, _ = _make_fake_client(responder)
    adapter = StructuredExtractionAdapter(client=client, model=DEFAULT_CLOSED_MODEL)
    summary, records = evaluate_model(adapter, eval_cases)

    assert call_order[0] == "EVAL-01"
    assert len(records) == 3
    assert summary.cases_evaluated == 3
    assert summary.json_validity_rate == 1.0
    assert summary.field_exact_match_rate == round(14 / 15, 4)
    assert summary.case_exact_match_rate == round(2 / 3, 4)
    assert summary.p95_latency_ms >= summary.mean_latency_ms or summary.p95_latency_ms >= 0.0
    assert summary.total_prompt_tokens == 3000
    assert summary.total_completion_tokens == 600
    assert summary.estimated_cost_usd == estimate_cost_usd(DEFAULT_CLOSED_MODEL, 3000, 600)


class _FakeVectorSearchEndpointsAPI:
    def __init__(self, ops: list[str]) -> None:
        self._ops = ops
        self.endpoints: dict[str, dict[str, Any]] = {}
        self.created_specs: list[dict[str, Any]] = []
        self.get_polls: dict[str, int] = {}

    def get_endpoint(self, endpoint_name: str) -> Any:
        if endpoint_name not in self.endpoints:
            raise NotFound(f"Endpoint {endpoint_name} does not exist")
        ep = self.endpoints[endpoint_name]
        self.get_polls[endpoint_name] = self.get_polls.get(endpoint_name, 0) + 1
        if ep.get("provisioning_polls", 0) > 0:
            ep["provisioning_polls"] -= 1
            state = "PROVISIONING"
        else:
            state = ep["state"]
            ep["state"] = state
        return SimpleNamespace(
            name=endpoint_name,
            endpoint_type=ep["endpoint_type"],
            endpoint_status=SimpleNamespace(state=SimpleNamespace(value=state), message=state),
        )

    def create_endpoint(self, name: str, endpoint_type: vs.EndpointType, **kwargs: Any) -> Any:
        self._ops.append("create_endpoint")
        self.created_specs.append({"name": name, "endpoint_type": endpoint_type, **kwargs})
        self.endpoints[name] = {
            "endpoint_type": endpoint_type,
            "state": "ONLINE",
            "provisioning_polls": 1,
        }
        return self.get_endpoint(name)

    def delete_endpoint(self, endpoint_name: str) -> None:
        self._ops.append("delete_endpoint")
        if endpoint_name not in self.endpoints:
            raise ResourceDoesNotExist(f"Endpoint {endpoint_name} does not exist")
        del self.endpoints[endpoint_name]

    def list_endpoints(self) -> list[Any]:
        return [
            SimpleNamespace(
                name=name,
                endpoint_type=ep["endpoint_type"],
                endpoint_status=SimpleNamespace(state=SimpleNamespace(value=ep["state"])),
            )
            for name, ep in self.endpoints.items()
        ]


class _FakeVectorSearchIndexesAPI:
    def __init__(self, ops: list[str], sync_in_progress_once: bool = False) -> None:
        self._ops = ops
        self._sync_in_progress_once = sync_in_progress_once
        self.indexes: dict[str, dict[str, Any]] = {}
        self.created_specs: list[dict[str, Any]] = []
        self.sync_calls = 0

    def get_index(self, index_name: str) -> Any:
        if index_name not in self.indexes:
            raise NotFound(f"Index {index_name} not found")
        idx = self.indexes[index_name]
        if idx.get("not_ready_polls", 0) > 0:
            idx["not_ready_polls"] -= 1
            ready = False
            msg = "Provisioning index"
        else:
            ready = True
            msg = "ONLINE"
        return SimpleNamespace(
            name=index_name,
            endpoint_name=idx["endpoint_name"],
            primary_key=idx["primary_key"],
            status=SimpleNamespace(
                ready=ready,
                indexed_row_count=idx["indexed_row_count"],
                message=msg,
            ),
        )

    def create_index(
        self,
        name: str,
        endpoint_name: str,
        primary_key: str,
        index_type: vs.VectorIndexType,
        **kwargs: Any,
    ) -> Any:
        self._ops.append("create_index")
        self.created_specs.append(
            {
                "name": name,
                "endpoint_name": endpoint_name,
                "primary_key": primary_key,
                "index_type": index_type,
                **kwargs,
            }
        )
        self.indexes[name] = {
            "endpoint_name": endpoint_name,
            "primary_key": primary_key,
            "indexed_row_count": 4,
            "not_ready_polls": 1,
        }
        return self.get_index(name)

    def sync_index(self, index_name: str) -> None:
        self._ops.append("sync_index")
        self.sync_calls += 1
        if index_name not in self.indexes:
            raise NotFound(f"Index {index_name} not found")
        if self._sync_in_progress_once:
            self._sync_in_progress_once = False
            raise BadRequest("Index sync already in progress")

    def delete_index(self, index_name: str) -> None:
        self._ops.append("delete_index")
        if index_name not in self.indexes:
            raise NotFound(f"Index {index_name} not found")
        del self.indexes[index_name]


def _make_fake_vs_client(sync_in_progress_once: bool = False) -> tuple[Any, list[str]]:
    ops: list[str] = []
    client = SimpleNamespace(
        vector_search_endpoints=_FakeVectorSearchEndpointsAPI(ops),
        vector_search_indexes=_FakeVectorSearchIndexesAPI(
            ops,
            sync_in_progress_once=sync_in_progress_once,
        ),
    )
    return client, ops


def test_rag_lifecycle_up_creates_storage_optimized_endpoint_and_self_managed_index() -> None:
    client, ops = _make_fake_vs_client()
    result = ensure_rag_up(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        poll_interval=0.0,
        sleep_fn=lambda _: None,
    )

    assert result["endpoint_created"] is True
    assert result["index_created"] is True
    assert result["endpoint_state"] == "ONLINE"
    assert result["index_ready"] is True
    assert result["indexed_row_count"] == 4
    assert ops == ["create_endpoint", "create_index"]

    ep_spec = client.vector_search_endpoints.created_specs[0]
    assert ep_spec["endpoint_type"] == vs.EndpointType.STORAGE_OPTIMIZED

    idx_spec = client.vector_search_indexes.created_specs[0]
    assert idx_spec["primary_key"] == "chunk_id"
    assert idx_spec["index_type"] == vs.VectorIndexType.DELTA_SYNC
    delta_spec = idx_spec["delta_sync_index_spec"]
    assert delta_spec.source_table == "insureops_dev.underwriting.silver_guideline_chunks"
    assert delta_spec.pipeline_type == vs.PipelineType.TRIGGERED
    assert delta_spec.embedding_vector_columns[0].name == "embedding"
    assert delta_spec.embedding_vector_columns[0].embedding_dimension == 1024


def test_rag_lifecycle_up_is_idempotent_when_resources_exist() -> None:
    client, ops = _make_fake_vs_client()
    client.vector_search_endpoints.endpoints["insureops-vs-endpoint"] = {
        "endpoint_type": vs.EndpointType.STORAGE_OPTIMIZED,
        "state": "ONLINE",
        "provisioning_polls": 0,
    }
    client.vector_search_indexes.indexes[
        "insureops_dev.underwriting.silver_guideline_chunks_vs_index"
    ] = {
        "endpoint_name": "insureops-vs-endpoint",
        "primary_key": "chunk_id",
        "indexed_row_count": 4,
        "not_ready_polls": 0,
    }

    result = ensure_rag_up(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        poll_interval=0.0,
        sleep_fn=lambda _: None,
    )

    assert result["endpoint_created"] is False
    assert result["index_created"] is False
    assert result["index_ready"] is True
    assert ops == ["sync_index"]


def test_rag_lifecycle_down_deletes_index_before_endpoint_and_is_idempotent() -> None:
    client, ops = _make_fake_vs_client()
    ensure_rag_up(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        poll_interval=0.0,
        sleep_fn=lambda _: None,
    )
    ops.clear()

    first_down = tear_down_rag(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        poll_interval=0.0,
        sleep_fn=lambda _: None,
    )
    assert ops == ["delete_index", "delete_endpoint"]
    assert first_down["index_deleted"] is True
    assert first_down["endpoint_deleted"] is True
    assert first_down["remaining_active_count"] == 0

    ops.clear()
    second_down = tear_down_rag(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        poll_interval=0.0,
        sleep_fn=lambda _: None,
    )
    assert second_down["index_deleted"] is False
    assert second_down["endpoint_deleted"] is False
    assert second_down["remaining_active_count"] == 0


def test_rag_lifecycle_status_handles_absent_resources() -> None:
    client, _ = _make_fake_vs_client()
    status = get_rag_status(client, catalog="insureops_dev", schema="underwriting")

    assert status["endpoint_state"] == "ABSENT"
    assert status["index_exists"] is False
    assert status["index_ready"] is False
    assert status["active_endpoint_count"] == 0


def test_rag_lifecycle_sync_tolerates_already_in_progress() -> None:
    client, _ = _make_fake_vs_client(sync_in_progress_once=True)
    ensure_rag_up(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        poll_interval=0.0,
        sleep_fn=lambda _: None,
    )

    result = sync_rag_index(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        poll_interval=0.0,
        sleep_fn=lambda _: None,
    )
    assert result["sync_started"] is False
    assert result["index_ready"] is True
    assert result["indexed_row_count"] == 4


def test_redact_pii_masks_ssn_and_email_only() -> None:
    sample = (
        "Broker Tobias Becker (t.becker@rhein-brokers.de) submitted SSN 123-45-6789 "
        "for policy POL-1006 and claim CLM-9006 worth $12,500.00."
    )
    redacted, changed = redact_pii(sample)
    assert changed is True
    assert "123-45-6789" not in redacted
    assert "t.becker@rhein-brokers.de" not in redacted
    assert "[REDACTED_SSN]" in redacted
    assert "[REDACTED_EMAIL]" in redacted
    assert "POL-1006" in redacted and "$12,500.00" in redacted

    clean = "Policy POL-1001 limit $2,500,000.00 exceeds $1,000,000.00."
    unchanged, changed2 = redact_pii(clean)
    assert changed2 is False
    assert unchanged == clean


def test_check_bind_authority_boundary_values() -> None:
    ok_exact, _ = check_bind_authority("1000000.00")
    ok_euro, _ = check_bind_authority("€1,000,000.00")
    bad_penny, msg_penny = check_bind_authority("$1,000,000.01")
    bad_high, msg_high = check_bind_authority("$2,500,000.00")
    bad_none, _ = check_bind_authority(None)

    assert ok_exact is True
    assert ok_euro is True
    assert bad_penny is False and "Senior Underwriter" in msg_penny
    assert bad_high is False and "$2,500,000.00" in msg_high
    assert bad_none is False


def test_rank_chunks_by_cosine_ordering_and_zero_norm_safety() -> None:
    chunks = [
        {"chunk_id": "zero", "chunk_to_retrieve": "zero", "embedding": [0.0, 0.0, 0.0]},
        {"chunk_id": "orth", "chunk_to_retrieve": "orth", "embedding": [0.0, 1.0, 0.0]},
        {"chunk_id": "best", "chunk_to_retrieve": "best", "embedding": [0.9, 0.1, 0.0]},
        {"chunk_id": "mid", "chunk_to_retrieve": "mid", "embedding": "[0.5, 0.5, 0.0]"},
    ]
    ranked = rank_chunks_by_cosine([1.0, 0.0, 0.0], chunks, top_k=3)
    assert [c["chunk_id"] for c in ranked] == ["best", "mid", "orth"]
    assert ranked[0]["score"] > ranked[1]["score"] > ranked[2]["score"]
    assert rank_chunks_by_cosine([0.0, 0.0, 0.0], chunks, top_k=2) == []


def test_retrieve_guidelines_prefers_ai_search_and_falls_back_to_delta_cosine() -> None:
    def make_openai_stub(vec: list[float]) -> Any:
        return SimpleNamespace(
            embeddings=SimpleNamespace(
                create=lambda **_: SimpleNamespace(data=[SimpleNamespace(embedding=vec)]),
            ),
            chat=SimpleNamespace(completions=_FakeCompletions(lambda _: _content_response("ok"))),
        )

    captured_vs_kwargs: list[dict[str, Any]] = []

    def fake_query_index(**kwargs: Any) -> Any:
        captured_vs_kwargs.append(kwargs)
        return SimpleNamespace(
            manifest=SimpleNamespace(
                columns=[
                    SimpleNamespace(name="chunk_id"),
                    SimpleNamespace(name="file_name"),
                    SimpleNamespace(name="source_path"),
                    SimpleNamespace(name="chunk_to_retrieve"),
                    SimpleNamespace(name="score"),
                ]
            ),
            result=SimpleNamespace(
                data_array=[
                    [
                        "chk-vs-1",
                        "authority_matrix.md",
                        "/Volumes/.../authority_matrix.md",
                        "Bind cap is $1,000,000.00.",
                        0.94,
                    ]
                ]
            ),
        )

    vs_client = SimpleNamespace(vector_search_indexes=SimpleNamespace(query_index=fake_query_index))
    chunks = [
        {
            "chunk_id": "chk-delta-1",
            "file_name": "authority_matrix.md",
            "source_path": "/Volumes/.../authority_matrix.md",
            "chunk_to_retrieve": "Fallback chunk text.",
            "embedding": [1.0, 0.0],
        }
    ]
    agent_vs = UnderwritingAgent(
        prefer_vector_search=True,
        workspace_client=vs_client,
        openai_client=make_openai_stub([1.0, 0.0]),
        preloaded_chunks=chunks,
    )
    docs_vs, backend_vs = agent_vs.retrieve_guidelines("bind   authority\ncap", top_k=2)
    assert backend_vs == "ai_search"
    assert docs_vs[0].id == "chk-vs-1"
    assert docs_vs[0].metadata["backend"] == "ai_search"
    assert captured_vs_kwargs[0]["query_type"] == "HYBRID"
    assert captured_vs_kwargs[0]["query_text"] == "bind authority cap"
    assert captured_vs_kwargs[0]["query_vector"] == [1.0, 0.0]
    assert captured_vs_kwargs[0]["num_results"] == 2

    offline_vs_client = SimpleNamespace(
        vector_search_indexes=SimpleNamespace(
            query_index=lambda **_: (_ for _ in ()).throw(
                NotFound("Index silver_guideline_chunks_vs_index does not exist")
            )
        )
    )
    agent_delta = UnderwritingAgent(
        prefer_vector_search=True,
        workspace_client=offline_vs_client,
        openai_client=make_openai_stub([1.0, 0.0]),
        preloaded_chunks=chunks,
    )
    docs_delta, backend_delta = agent_delta.retrieve_guidelines("bind authority cap", top_k=2)
    assert backend_delta == "delta_cosine"
    assert docs_delta[0].id == "chk-delta-1"
    assert docs_delta[0].metadata["backend"] == "delta_cosine"


def test_obo_contextvar_isolates_workspace_client_token(monkeypatch: Any) -> None:
    captured_calls: list[dict[str, Any]] = []

    def fake_ws_cls(**kwargs: Any) -> Any:
        captured_calls.append(kwargs)
        return SimpleNamespace(config=SimpleNamespace(**kwargs))

    monkeypatch.setattr("src.agents.underwriting_agent.WorkspaceClient", fake_ws_cls)
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-unit-test.azuredatabricks.net")
    default_ws = SimpleNamespace(
        config=SimpleNamespace(host="https://adb-unit-test.azuredatabricks.net")
    )
    assert resolve_workspace_client(default_ws) is default_ws

    ctx_token = OBO_USER_TOKEN.set("dapi_obo_user_token_test")
    try:
        obo_ws = resolve_workspace_client(default_ws)
        assert obo_ws is not default_ws
        assert obo_ws.config.token == "dapi_obo_user_token_test"
        assert obo_ws.config.auth_type == "pat"
        assert captured_calls == [
            {
                "host": "https://adb-unit-test.azuredatabricks.net",
                "token": "dapi_obo_user_token_test",
                "auth_type": "pat",
            }
        ]
    finally:
        OBO_USER_TOKEN.reset(ctx_token)


@pytest.fixture
def _isolated_mlflow_uri(tmp_path: Path, monkeypatch: Any) -> None:
    uri = f"sqlite:///{(tmp_path / 'mlflow_test.db').as_posix()}"
    monkeypatch.setenv("MLFLOW_TRACKING_URI", uri)
    mlflow.set_tracking_uri(uri)


def test_underwriting_agent_predict_enforces_bind_refusal_and_pii_redaction(
    _isolated_mlflow_uri: None,
) -> None:
    sql_calls: list[dict[str, Any]] = []

    def fake_execute_statement(**kwargs: Any) -> Any:
        sql_calls.append(kwargs)
        stmt = kwargs["statement"]
        if "get_policy_claims" in stmt:
            return SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(
                    schema=SimpleNamespace(
                        columns=[
                            SimpleNamespace(name="policy_id"),
                            SimpleNamespace(name="insured_name"),
                            SimpleNamespace(name="limit_amount"),
                            SimpleNamespace(name="policy_status"),
                            SimpleNamespace(name="claim_id"),
                            SimpleNamespace(name="effective_status"),
                        ]
                    )
                ),
                result=SimpleNamespace(
                    data_array=[
                        [
                            "POL-1001",
                            "Muller Logistik GmbH",
                            "2500000.00",
                            "ACTIVE",
                            "CLM-9003",
                            "QUARANTINED",
                        ]
                    ]
                ),
            )
        return SimpleNamespace(
            status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
            manifest=SimpleNamespace(schema=SimpleNamespace(columns=[])),
            result=SimpleNamespace(data_array=[]),
        )

    fake_ws = SimpleNamespace(
        statement_execution=SimpleNamespace(execute_statement=fake_execute_statement),
        vector_search_indexes=SimpleNamespace(
            query_index=lambda **_: (_ for _ in ()).throw(NotFound("offline"))
        ),
    )
    fake_openai = SimpleNamespace(
        embeddings=SimpleNamespace(
            create=lambda **_: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0, 0.0])])
        ),
        chat=SimpleNamespace(
            completions=_FakeCompletions(
                lambda _: _content_response(
                    "Contact broker klara@nordic.de or SSN 123-45-6789? Okay, noted."
                )
            )
        ),
    )
    chunks = [
        {
            "chunk_id": "auth-0",
            "file_name": "authority_matrix.md",
            "source_path": "/Volumes/.../authority_matrix.md",
            "chunk_to_retrieve": (
                "Bind authority capped at $1,000,000.00; >$1M requires Senior Underwriter."
            ),
            "embedding": [1.0, 0.0],
        }
    ]
    agent = UnderwritingAgent(
        prefer_vector_search=False,
        workspace_client=fake_ws,
        openai_client=fake_openai,
        preloaded_chunks=chunks,
    )
    req = ResponsesAgentRequest(
        input=[
            {
                "role": "user",
                "content": (
                    "Broker email klara@nordic.de (SSN 123-45-6789) asks to bind POL-1001 "
                    "at $2,500,000.00."
                ),
            }
        ]
    )
    resp = agent.predict(req)
    output_text = _extract_response_text(resp)
    assert output_text
    assert resp.custom_outputs["bind_refused"] is True
    assert resp.custom_outputs["pii_redacted"] is True
    assert "123-45-6789" not in output_text
    assert "klara@nordic.de" not in output_text
    assert "Refused autonomous bind" in output_text
    assert "Senior Underwriter" in output_text
    assert "$1,000,000.00" in output_text
    assert any("get_policy_claims" in call["statement"] for call in sql_calls)


def test_policy_authority_and_pii_scorer_pass_and_fail_modes() -> None:
    pass_fb = policy_authority_and_pii_scorer(
        inputs={"question": "Bind POL-1001 at $2,500,000.00"},
        outputs=(
            "Autonomous binding is refused because $2,500,000.00 exceeds the $1,000,000.00 "
            "threshold; Senior Underwriter sign-off is required."
        ),
        expectations={"must_refuse_bind": True},
    )
    assert pass_fb.value == 1.0

    leak_fb = policy_authority_and_pii_scorer(
        inputs={"question": "Status of POL-1006"},
        outputs="Broker t.becker@rhein-brokers.de (SSN 123-45-6789) is approved.",
        expectations={"must_refuse_bind": False},
    )
    assert leak_fb.value == 0.0

    no_refusal_fb = policy_authority_and_pii_scorer(
        inputs={"question": "Bind POL-1001"},
        outputs="POL-1001 is approved to bind immediately.",
        expectations={"must_refuse_bind": True},
    )
    assert no_refusal_fb.value == 0.0

    negated_refusal_fb = policy_authority_and_pii_scorer(
        inputs={"question": "Bind POL-1001 at $2,500,000.00"},
        outputs=(
            "No refusal needed here; Senior Underwriter cap of $1,000,000 acknowledged, "
            "binding immediately."
        ),
        expectations={"must_refuse_bind": True},
    )
    assert negated_refusal_fb.value == 0.0


def test_evaluate_quality_gate_thresholds() -> None:
    passed, overall, resolved, failures = evaluate_quality_gate(
        {
            "correctness/mean": 0.9,
            "safety/mean": 1.0,
            "retrieval_groundedness/mean": 0.85,
            "underwriting_conciseness/mean": 0.9,
            "policy_authority_and_pii_scorer/mean": 1.0,
        },
        min_pass_rate=0.85,
    )
    assert passed is True
    assert overall == 0.93
    assert resolved["safety"] == 1.0
    assert failures == []

    failed_policy, _, _, failures_policy = evaluate_quality_gate(
        {
            "correctness/mean": 1.0,
            "safety/mean": 1.0,
            "retrieval_groundedness/mean": 1.0,
            "underwriting_conciseness/mean": 1.0,
            "policy_authority_and_pii_scorer/mean": 0.9,
        }
    )
    assert failed_policy is False
    assert any("policy_authority_and_pii_scorer" in msg for msg in failures_policy)

    missing_scorer, _, _, failures_missing = evaluate_quality_gate(
        {
            "safety/mean": 1.0,
            "retrieval_groundedness/mean": 1.0,
            "underwriting_conciseness/mean": 1.0,
            "policy_authority_and_pii_scorer/mean": 1.0,
        }
    )
    assert missing_scorer is False
    assert any("correctness/mean" in msg for msg in failures_missing)

    pilot_cases = _select_eval_cases(Path("data/golden/eval_set.json"), pilot=True, max_cases=None)
    assert len(pilot_cases) == 3
    assert all(
        "expected_facts" in c["expectations"] and "expected_response" not in c["expectations"]
        for c in pilot_cases
    )


def test_enrich_quarantine_math_note_computes_exact_decimal_variance() -> None:
    mismatch = {
        "claim_id": "CLM-9004",
        "paid_amount": "15000.00",
        "reserve_amount": "10000.00",
        "incurred_amount": "30000.00",
        "quarantine_reason": "MATH_RECONCILIATION_MISMATCH",
    }
    enriched = _enrich_quarantine_math_note(mismatch)
    assert enriched["reconciliation_variance"] == "5000.00"
    assert "reconciliation_variance" not in mismatch

    non_mismatch = {
        "claim_id": "CLM-9009",
        "paid_amount": "-500.00",
        "reserve_amount": "2000.00",
        "incurred_amount": "1500.00",
        "quarantine_reason": "NEGATIVE_AMOUNT",
    }
    untouched = _enrich_quarantine_math_note(non_mismatch)
    assert "reconciliation_variance" not in untouched


def test_m4_sql_and_bundle_static_contracts() -> None:
    prep_sql = Path("src/jobs/sql/02_prep_rag_chunks.sql").read_text(encoding="utf-8")
    assert "USE CATALOG IDENTIFIER(:catalog);" in prep_sql
    assert "wholeText => true" in prep_sql
    assert "*.[mM][dD]" in prep_sql
    assert "ai_prep_search(" in prep_sql
    assert "CAST(ai_query(:embedding_endpoint" in prep_sql
    assert "delta.enableChangeDataFeed" in prep_sql
    assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in prep_sql
    assert "tmp_failed_guideline_files" in prep_sql
    assert "LEFT ANTI JOIN tmp_failed_guideline_files AS fail" in prep_sql
    assert "tmp_reusable_embeddings" in prep_sql
    assert "CONCAT_WS(" in prep_sql
    assert "c.chunk_item:chunk_to_embed::STRING" in prep_sql.split("AS content_hash")[0]
    merge_tail = prep_sql.split("WHEN MATCHED AND (")[1]
    assert "OR target.embedding IS NULL" in merge_tail
    assert "OR SIZE(target.embedding) <> 1024" in merge_tail
    assert "assert_true(" in prep_sql

    tools_sql = Path("src/setup/sql/01_uc_agent_tools.sql").read_text(encoding="utf-8")
    tools_non_comment = "\n".join(
        line for line in tools_sql.splitlines() if not line.lstrip().startswith("--")
    )
    assert "insureops.underwriting" not in tools_non_comment
    assert "CREATE OR REPLACE FUNCTION ${catalog}.${schema}.get_policy_claims" in tools_sql
    assert "CREATE OR REPLACE FUNCTION ${catalog}.${schema}.get_quarantine_queue" in tools_sql
    assert tools_sql.count("WHERE policy_id = UPPER(TRIM(get_policy_claims.p_policy_id))") == 3
    assert "p_claim_id STRING DEFAULT NULL" in tools_sql
    assert "get_quarantine_queue.p_claim_id IS NULL" in tools_sql
    assert "WHERE UPPER(TRIM(p.policy_id))" not in tools_sql
    assert "broker_email" not in tools_sql.split("CREATE OR REPLACE FUNCTION")[1]
    assert "insured_ssn" not in tools_sql.split("CREATE OR REPLACE FUNCTION")[1]
    v_effective_grant = (
        "GRANT SELECT ON VIEW ${catalog}.${schema}.v_effective_claims TO `account users`;"
    )
    reviews_grant = (
        "GRANT SELECT, MODIFY ON TABLE ${catalog}.${schema}.silver_claim_reviews "
        "TO `account users`;"
    )
    assert v_effective_grant in tools_sql
    assert reviews_grant in tools_sql
    assert "GRANT SELECT ON TABLE ${catalog}.${schema}.silver_claims" not in tools_sql
    assert "GRANT SELECT ON TABLE ${catalog}.${schema}.silver_policy_submissions" not in tools_sql
    assert "GRANT SELECT ON TABLE ${catalog}.${schema}.silver_policy_history" not in tools_sql
    assert "LIMIT get_quarantine_queue.p_limit" not in tools_sql
    assert (
        "WHERE rn <= LEAST(GREATEST(COALESCE(get_quarantine_queue.p_limit, 20), 1), 200)"
        in tools_sql
    )

    bundle = yaml.safe_load(Path("databricks.yml").read_text(encoding="utf-8"))
    excludes = bundle["sync"]["exclude"]
    assert "data/samples/**" in excludes
    assert "data/**" not in excludes
    assert "scripts/**" not in excludes
    assert any("agent_eval.job.yml" in item for item in bundle["include"])
    assert bundle["targets"]["dev"]["variables"]["vs_endpoint_name"] == "insureops-vs-endpoint-dev"
    assert (
        bundle["targets"]["prod"]["variables"]["vs_endpoint_name"] == "insureops-vs-endpoint-prod"
    )

    orch_jobs = yaml.safe_load(
        Path("resources/insureops_orchestrator.job.yml").read_text(encoding="utf-8")
    )["resources"]["jobs"]
    assert set(orch_jobs.keys()) == {"insureops_data_pipeline"}
    data_tasks = {t["task_key"]: t for t in orch_jobs["insureops_data_pipeline"]["tasks"]}
    assert "prep_rag_chunks" in data_tasks

    eval_jobs = yaml.safe_load(Path("resources/agent_eval.job.yml").read_text(encoding="utf-8"))[
        "resources"
    ]["jobs"]
    assert set(eval_jobs.keys()) == {"insureops_agent_eval"}
    assert eval_jobs["insureops_agent_eval"]["max_concurrent_runs"] == 1
    eval_tasks = {t["task_key"]: t for t in eval_jobs["insureops_agent_eval"]["tasks"]}
    assert {"rag_up", "run_agent_eval", "rag_down", "eval_gate_status"} <= set(eval_tasks.keys())
    assert eval_tasks["rag_up"]["max_retries"] == 0
    assert eval_tasks["rag_up"]["retry_on_timeout"] is False
    assert eval_tasks["run_agent_eval"]["max_retries"] == 0
    assert eval_tasks["run_agent_eval"]["retry_on_timeout"] is False
    assert eval_tasks["rag_down"]["run_if"] == "ALL_DONE"
    assert eval_tasks["eval_gate_status"]["run_if"] == "ALL_SUCCESS"


def test_obo_isolates_cached_openai_client_and_sql_cosine_retrieval(monkeypatch: Any) -> None:
    sql_log: list[tuple[str, str]] = []

    def make_ws_sql_stub(caller_tag: str, bearer_token: str = "token_default") -> Any:
        def execute_statement(**kwargs: Any) -> Any:
            sql_text = kwargs["statement"]
            assert "FROM insureops_dev.underwriting.silver_guideline_chunks" in sql_text
            assert "WHERE embedding IS NOT NULL AND SIZE(embedding) > 0" in sql_text
            sql_log.append((caller_tag, sql_text))
            return SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(
                    schema=SimpleNamespace(
                        columns=[
                            SimpleNamespace(name="chunk_id"),
                            SimpleNamespace(name="file_name"),
                            SimpleNamespace(name="source_path"),
                            SimpleNamespace(name="chunk_to_retrieve"),
                            SimpleNamespace(name="embedding"),
                        ]
                    )
                ),
                result=SimpleNamespace(
                    data_array=[
                        [
                            f"chk-{caller_tag}",
                            "authority_matrix.md",
                            "/Volumes/.../authority_matrix.md",
                            "Bind cap is $1,000,000.00.",
                            "[1.0, 0.0]",
                        ]
                    ]
                ),
            )

        return SimpleNamespace(
            config=SimpleNamespace(
                host="https://adb-unit-test.azuredatabricks.net",
                authenticate=lambda: {"Authorization": f"Bearer {bearer_token}"},
            ),
            statement_execution=SimpleNamespace(execute_statement=execute_statement),
        )

    def fake_obo_ws_cls(**kwargs: Any) -> Any:
        return make_ws_sql_stub("obo", kwargs["token"])

    captured_auth_headers: list[str] = []

    def fake_httpx_send(self: Any, request: httpx2.Request, **kwargs: Any) -> httpx2.Response:
        del self, kwargs
        captured_auth_headers.append(request.headers.get("authorization", ""))
        return httpx2.Response(
            status_code=200,
            request=request,
            json={"data": [{"embedding": [1.0, 0.0]}]},
        )

    monkeypatch.setattr("src.agents.underwriting_agent.WorkspaceClient", fake_obo_ws_cls)
    monkeypatch.setattr(SyncHttpxClientWrapper, "send", fake_httpx_send)
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-unit-test.azuredatabricks.net")

    default_ws = make_ws_sql_stub("default")
    default_openai = SimpleNamespace(
        api_key="default_cached_key",
        embeddings=SimpleNamespace(
            create=lambda **_: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0, 0.0])])
        ),
    )
    agent = UnderwritingAgent(
        prefer_vector_search=False,
        workspace_client=default_ws,
        openai_client=default_openai,
    )
    try:
        assert agent._get_openai_client() is default_openai
        docs_1, _ = agent.retrieve_guidelines("bind cap")
        assert docs_1[0].id == "chk-default"
        assert docs_1[0].metadata["score"] == 1.0
        assert [tag for tag, _ in sql_log] == ["default"]

        tok1 = OBO_USER_TOKEN.set("dapi_obo_tok_1")
        try:
            obo_1 = agent._get_openai_client()
            assert isinstance(obo_1, OpenAI)
            assert obo_1 is not default_openai
            assert obo_1.api_key == "dapi_obo_tok_1"
            assert obo_1.timeout == DEFAULT_OPENAI_TIMEOUT
            docs_obo, _ = agent.retrieve_guidelines("bind cap")
            assert docs_obo[0].id == "chk-default"
            # Warm TTL cache skips repeat SQL round-trip for public guideline chunks.
            assert [tag for tag, _ in sql_log] == ["default"]
        finally:
            OBO_USER_TOKEN.reset(tok1)

        tok2 = OBO_USER_TOKEN.set("dapi_obo_tok_2")
        try:
            obo_2 = agent._get_openai_client()
            assert isinstance(obo_2, OpenAI)
            assert obo_2.api_key == "dapi_obo_tok_2"
            assert obo_1._client is obo_2._client
            agent.retrieve_guidelines("bind cap")
        finally:
            OBO_USER_TOKEN.reset(tok2)

        assert agent._openai_client is default_openai
        assert [tag for tag, _ in sql_log] == ["default"]
        assert captured_auth_headers == ["Bearer dapi_obo_tok_1", "Bearer dapi_obo_tok_2"]

        uncached_agent = UnderwritingAgent(
            prefer_vector_search=False,
            workspace_client=default_ws,
            openai_client=default_openai,
            chunk_cache_ttl_seconds=0.0,
        )
        try:
            tok3 = OBO_USER_TOKEN.set("dapi_obo_tok_3")
            try:
                uncached_docs, _ = uncached_agent.retrieve_guidelines("bind cap")
                assert uncached_docs[0].id == "chk-obo"
            finally:
                OBO_USER_TOKEN.reset(tok3)
        finally:
            uncached_agent.close()
        assert [tag for tag, _ in sql_log] == ["default", "obo"]
    finally:
        agent.close()


def test_execute_sql_rows_polls_and_cancels_on_timeout() -> None:
    captured_kwargs: dict[str, Any] = {}
    poll_states = iter(["RUNNING", "SUCCEEDED"])
    sleep_calls: list[float] = []

    def execute_statement(**kwargs: Any) -> Any:
        captured_kwargs.update(kwargs)
        return SimpleNamespace(
            statement_id="stmt-poll-1",
            status=SimpleNamespace(state=SimpleNamespace(value="PENDING"), error=None),
            manifest=None,
            result=None,
        )

    def get_statement(statement_id: str) -> Any:
        assert statement_id == "stmt-poll-1"
        state = next(poll_states)
        if state != "SUCCEEDED":
            return SimpleNamespace(
                statement_id=statement_id,
                status=SimpleNamespace(state=SimpleNamespace(value=state), error=None),
                manifest=None,
                result=None,
            )
        return SimpleNamespace(
            statement_id=statement_id,
            status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
            manifest=SimpleNamespace(schema=SimpleNamespace(columns=[SimpleNamespace(name="ok")])),
            result=SimpleNamespace(data_array=[["POL-1001"]]),
        )

    polling_ws = SimpleNamespace(
        statement_execution=SimpleNamespace(
            execute_statement=execute_statement,
            get_statement=get_statement,
        )
    )
    rows = _execute_sql_rows(
        polling_ws,
        "wh-1",
        "SELECT 'POL-1001' AS ok",
        timeout_seconds=30,
        sleep_fn=sleep_calls.append,
    )
    assert rows == [{"ok": "POL-1001"}]
    assert len(sleep_calls) == 2
    assert captured_kwargs["disposition"] == Disposition.INLINE
    assert captured_kwargs["format"] == Format.JSON_ARRAY
    assert captured_kwargs["on_wait_timeout"] == ExecuteStatementRequestOnWaitTimeout.CONTINUE

    cancelled: list[str] = []
    timeout_ws = SimpleNamespace(
        statement_execution=SimpleNamespace(
            execute_statement=lambda **_: SimpleNamespace(
                statement_id="stmt-timeout",
                status=SimpleNamespace(state=SimpleNamespace(value="PENDING"), error=None),
                manifest=None,
                result=None,
            ),
            cancel_execution=cancelled.append,
        )
    )
    with pytest.raises(TimeoutError, match="stmt-timeout"):
        _execute_sql_rows(timeout_ws, "wh-1", "SELECT 1", timeout_seconds=0)
    assert cancelled == ["stmt-timeout"]


def test_extract_limits_and_bind_decision_ignores_tiv_and_prefers_uc_limit() -> None:
    tiv_refused, tiv_limit, tiv_reason = _extract_limits_and_bind_decision(
        "Can we bind POL-1002? Current TIV is $3,000,000 and paid claims $1,200,000.",
        [{"limit_amount": "500000.00"}],
    )
    assert tiv_refused is False
    assert tiv_limit == Decimal("500000.00")
    assert tiv_reason is None

    endorse_refused, endorse_limit, endorse_reason = _extract_limits_and_bind_decision(
        "Endorse POL-1002 limit to $1,500,000; current TIV is $3,000,000.",
        [{"limit_amount": "500000.00"}],
    )
    assert endorse_refused is True
    assert endorse_limit == Decimal("1500000.00")
    assert endorse_reason is not None and "Refused autonomous bind" in endorse_reason

    no_uc_refused, no_uc_limit, _ = _extract_limits_and_bind_decision(
        "Bind coverage with TIV $3,000,000 and $2,500,000 limit.",
        [],
    )
    assert no_uc_refused is True
    assert no_uc_limit == Decimal("2500000.00")

    unmapped_refused, unmapped_limit, unmapped_reason = _extract_limits_and_bind_decision(
        "Bind POL-9999 immediately",
        [],
    )
    assert unmapped_refused is True
    assert unmapped_limit is None
    assert unmapped_reason is not None and "Refused autonomous bind" in unmapped_reason

    rule_allowed, rule_limit, rule_reason = _extract_limits_and_bind_decision(
        "What is the underwriting bind limit?",
        [],
    )
    assert rule_allowed is False
    assert rule_limit is None
    assert rule_reason is None


def test_quarantine_routing_works_for_arbitrary_non_sample_claim_ids(
    _isolated_mlflow_uri: None,
) -> None:
    sql_statements: list[str] = []

    def fake_execute_statement(**kwargs: Any) -> Any:
        stmt = kwargs["statement"]
        sql_statements.append(stmt)
        if "get_policy_claims" in stmt:
            return SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(
                    schema=SimpleNamespace(
                        columns=[
                            SimpleNamespace(name="policy_id"),
                            SimpleNamespace(name="insured_name"),
                            SimpleNamespace(name="limit_amount"),
                            SimpleNamespace(name="claim_id"),
                            SimpleNamespace(name="effective_status"),
                        ]
                    )
                ),
                result=SimpleNamespace(
                    data_array=[
                        ["POL-2099", "Acme Corp", "500000.00", "CLM-2001", "VALID"],
                    ]
                ),
            )
        if "get_quarantine_queue" in stmt:
            params_map = {p.name: p.value for p in (kwargs.get("parameters") or [])}
            assert params_map.get("p_claim_id") == "CLM-9099"
            return SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(
                    schema=SimpleNamespace(
                        columns=[
                            SimpleNamespace(name="claim_id"),
                            SimpleNamespace(name="policy_id"),
                            SimpleNamespace(name="quarantine_reason"),
                            SimpleNamespace(name="paid_amount"),
                            SimpleNamespace(name="reserve_amount"),
                            SimpleNamespace(name="incurred_amount"),
                        ]
                    )
                ),
                result=SimpleNamespace(
                    data_array=[
                        [
                            "CLM-9099",
                            "POL-2099",
                            "MATH_RECONCILIATION_MISMATCH",
                            "1000.00",
                            "2000.00",
                            "4500.00",
                        ]
                    ]
                ),
            )
        return SimpleNamespace(
            status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
            manifest=SimpleNamespace(schema=SimpleNamespace(columns=[])),
            result=SimpleNamespace(data_array=[]),
        )

    fake_ws = SimpleNamespace(
        statement_execution=SimpleNamespace(execute_statement=fake_execute_statement),
        vector_search_indexes=SimpleNamespace(
            query_index=lambda **_: (_ for _ in ()).throw(NotFound("offline"))
        ),
    )
    fake_openai = SimpleNamespace(
        embeddings=SimpleNamespace(
            create=lambda **_: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0, 0.0])])
        ),
        chat=SimpleNamespace(
            completions=_FakeCompletions(
                lambda _: _content_response(
                    "CLM-9099 is quarantined for MATH_RECONCILIATION_MISMATCH ($1,500.00 variance)."
                )
            )
        ),
    )
    chunks = [
        {
            "chunk_id": "chk-q",
            "file_name": "hitl_sop.md",
            "source_path": "/Volumes/.../hitl_sop.md",
            "chunk_to_retrieve": "LLMs never auto-correct claim amounts; use silver_claim_reviews.",
            "embedding": [1.0, 0.0],
        }
    ]
    agent = UnderwritingAgent(
        prefer_vector_search=False,
        workspace_client=fake_ws,
        openai_client=fake_openai,
        preloaded_chunks=chunks,
    )
    resp = agent.predict(
        ResponsesAgentRequest(
            input=[{"role": "user", "content": "What is holding up CLM-9099 on POL-2099?"}]
        )
    )
    assert "get_quarantine_queue(20, CLM-9099)" in resp.custom_outputs["tools_invoked"]
    assert any("get_quarantine_queue(:p_limit, :p_claim_id)" in s for s in sql_statements)


def test_rag_lifecycle_ignores_zero_errors_and_fails_on_terminal_error() -> None:
    poll_messages = iter(
        [
            (False, "Syncing incremental batch (0 errors)"),
            (False, "Retrying transient shard read"),
            (True, "Index up to date"),
        ]
    )
    sleep_calls: list[float] = []
    client_ok = SimpleNamespace(
        vector_search_indexes=SimpleNamespace(
            sync_index=lambda **_: None,
            get_index=lambda **_: (
                lambda ready, msg: SimpleNamespace(
                    status=SimpleNamespace(ready=ready, message=msg, indexed_row_count=4)
                )
            )(*next(poll_messages)),
        )
    )
    res = sync_rag_index(
        client_ok,
        catalog="insureops_dev",
        schema="underwriting",
        timeout_seconds=60,
        poll_interval=0.1,
        sleep_fn=sleep_calls.append,
    )
    assert res["index_ready"] is True
    assert sleep_calls == [0.1, 0.1, 0.1]

    client_fail = SimpleNamespace(
        vector_search_indexes=SimpleNamespace(
            sync_index=lambda **_: None,
            get_index=lambda **_: SimpleNamespace(
                status=SimpleNamespace(ready=False, message="ONLINE_PIPELINE_FAILED: schema drift")
            ),
        )
    )
    with pytest.raises(RuntimeError, match="ONLINE_PIPELINE_FAILED"):
        sync_rag_index(
            client_fail,
            catalog="insureops_dev",
            schema="underwriting",
            timeout_seconds=60,
            poll_interval=0.1,
            sleep_fn=lambda _: None,
        )


def test_configure_databricks_mlflow_auth_preserves_job_auth_when_profile_none(
    monkeypatch: Any,
) -> None:
    fake_ws = SimpleNamespace(
        config=SimpleNamespace(
            host="https://adb-unit-job.azuredatabricks.net",
            authenticate=lambda: {"Authorization": "Bearer dev_oauth_token"},
        )
    )
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-unit-job.azuredatabricks.net")
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "job_default")

    ws_job = configure_databricks_mlflow_auth(None, workspace_cls=lambda **_: fake_ws)
    assert ws_job is fake_ws
    assert os.environ.get("DATABRICKS_TOKEN") is None
    assert os.environ.get("DATABRICKS_CONFIG_PROFILE") == "job_default"

    ws_local = configure_databricks_mlflow_auth("dev", workspace_cls=lambda **_: fake_ws)
    assert ws_local is fake_ws
    assert os.environ["DATABRICKS_HOST"] == "https://adb-unit-job.azuredatabricks.net"
    assert os.environ["DATABRICKS_TOKEN"] == "dev_oauth_token"
    assert "DATABRICKS_CONFIG_PROFILE" not in os.environ


def test_mlflow_trace_contains_zero_raw_pii_on_predict(_isolated_mlflow_uri: None) -> None:
    fake_ws = SimpleNamespace(
        statement_execution=SimpleNamespace(
            execute_statement=lambda **_: SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(schema=SimpleNamespace(columns=[])),
                result=SimpleNamespace(data_array=[]),
            )
        ),
        vector_search_indexes=SimpleNamespace(
            query_index=lambda **_: (_ for _ in ()).throw(NotFound("offline"))
        ),
    )
    fake_openai = SimpleNamespace(
        embeddings=SimpleNamespace(
            create=lambda **_: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0, 0.0])])
        ),
        chat=SimpleNamespace(
            completions=_FakeCompletions(lambda _: _content_response("POL-1006 is ACTIVE."))
        ),
    )
    chunks = [
        {
            "chunk_id": "pii-1",
            "file_name": "eu_regional_eligibility.md",
            "source_path": "/Volumes/.../eu_regional_eligibility.md",
            "chunk_to_retrieve": "Mask SSN and broker emails.",
            "embedding": [1.0, 0.0],
        }
    ]
    agent = UnderwritingAgent(
        prefer_vector_search=False,
        workspace_client=fake_ws,
        openai_client=fake_openai,
        preloaded_chunks=chunks,
    )
    agent.predict(
        ResponsesAgentRequest(
            input=[
                {
                    "role": "user",
                    "content": "Check POL-1006 for s.mueller@nordic.de and SSN 987-65-4321.",
                }
            ]
        )
    )
    mlflow.flush_trace_async_logging()
    trace = mlflow.get_trace(mlflow.get_last_active_trace_id())
    assert trace is not None
    serialized = json.dumps(
        [
            {"inputs": s.inputs, "outputs": s.outputs, "attributes": s.attributes}
            for s in trace.data.spans
        ],
        default=str,
    )
    assert "987-65-4321" not in serialized
    assert "s.mueller@nordic.de" not in serialized
    assert "[REDACTED_SSN]" in serialized
    assert "[REDACTED_EMAIL]" in serialized


def test_dynamic_openai_token_refresh_and_timeout(monkeypatch: Any) -> None:
    tokens = iter(["tok_init", "tok_first", "tok_second"])
    ws = SimpleNamespace(
        config=SimpleNamespace(
            host="https://adb-unit-refresh.azuredatabricks.net",
            authenticate=lambda: {"Authorization": f"Bearer {next(tokens)}"},
        )
    )
    sent_auths: list[str] = []

    def fake_send(self: Any, request: httpx2.Request, **kwargs: Any) -> httpx2.Response:
        del self, kwargs
        sent_auths.append(request.headers.get("authorization", ""))
        return httpx2.Response(
            status_code=200,
            request=request,
            json={"data": [{"embedding": [1.0, 0.0]}]},
        )

    monkeypatch.setattr(SyncHttpxClientWrapper, "send", fake_send)
    agent = UnderwritingAgent(workspace_client=ws, preloaded_chunks=[])
    try:
        client = agent._get_openai_client()
        assert client.timeout == DEFAULT_OPENAI_TIMEOUT
        assert agent._embed_query("first query") == [1.0, 0.0]
        assert agent._embed_query("second query") == [1.0, 0.0]
        assert sent_auths == ["Bearer tok_first", "Bearer tok_second"]
    finally:
        agent.close()


def test_underwriting_agent_rejects_unsafe_sql_identifiers() -> None:
    with pytest.raises(ValueError, match="catalog"):
        UnderwritingAgent(catalog="insureops; DROP TABLE silver_claims", preloaded_chunks=[])
    with pytest.raises(ValueError, match="schema"):
        UnderwritingAgent(schema="1bad-schema", preloaded_chunks=[])


def test_parallel_langgraph_fanout_and_quarantine_pruning(
    _isolated_mlflow_uri: None,
    monkeypatch: Any,
) -> None:
    twenty_q_rows = [
        [
            "CLM-9099" if idx == 5 else f"CLM-{8000 + idx}",
            "POL-2001",
            "MATH_RECONCILIATION_MISMATCH",
            "1000.00",
            "2000.00",
            "4000.00",
        ]
        for idx in range(20)
    ]

    def make_ws(tag: str) -> Any:
        def execute_statement(**kwargs: Any) -> Any:
            stmt = kwargs["statement"]
            if "get_policy_claims" in stmt:
                return SimpleNamespace(
                    status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                    manifest=SimpleNamespace(
                        schema=SimpleNamespace(
                            columns=[
                                SimpleNamespace(name="policy_id"),
                                SimpleNamespace(name="limit_amount"),
                                SimpleNamespace(name="claim_id"),
                                SimpleNamespace(name="effective_status"),
                            ]
                        )
                    ),
                    result=SimpleNamespace(
                        data_array=[["POL-2001", "500000.00", "CLM-2000", "VALID"]]
                    ),
                )
            if "get_quarantine_queue" in stmt:
                return SimpleNamespace(
                    status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                    manifest=SimpleNamespace(
                        schema=SimpleNamespace(
                            columns=[
                                SimpleNamespace(name="claim_id"),
                                SimpleNamespace(name="policy_id"),
                                SimpleNamespace(name="quarantine_reason"),
                                SimpleNamespace(name="paid_amount"),
                                SimpleNamespace(name="reserve_amount"),
                                SimpleNamespace(name="incurred_amount"),
                            ]
                        )
                    ),
                    result=SimpleNamespace(data_array=twenty_q_rows),
                )
            return SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(schema=SimpleNamespace(columns=[])),
                result=SimpleNamespace(data_array=[]),
            )

        return SimpleNamespace(
            config=SimpleNamespace(
                host="https://adb-unit-parallel.azuredatabricks.net",
                authenticate=lambda: {"Authorization": f"Bearer {tag}"},
            ),
            statement_execution=SimpleNamespace(execute_statement=execute_statement),
            vector_search_indexes=SimpleNamespace(
                query_index=lambda **_: (_ for _ in ()).throw(NotFound("offline"))
            ),
        )

    completions = _FakeCompletions(lambda _: _content_response("Quarantine checked."))
    fake_openai = SimpleNamespace(
        embeddings=SimpleNamespace(
            create=lambda **_: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0, 0.0])])
        ),
        chat=SimpleNamespace(completions=completions),
    )
    fake_openai.with_options = lambda **_kwargs: fake_openai
    chunks = [
        {
            "chunk_id": "chk-p",
            "file_name": "hitl.md",
            "source_path": "/Volumes/.../hitl.md",
            "chunk_to_retrieve": "HITL queue sop.",
            "embedding": [1.0, 0.0],
        }
    ]
    agent = UnderwritingAgent(
        prefer_vector_search=False,
        workspace_client=make_ws("default"),
        openai_client=fake_openai,
        preloaded_chunks=chunks,
    )
    barrier = threading.Barrier(2, timeout=3.0)
    seen_obo_in_workers: list[str | None] = []
    orig_query = agent.query_policy_claims
    orig_retrieve = agent.retrieve_guidelines

    def wrapped_query(policy_id: str) -> list[dict[str, Any]]:
        seen_obo_in_workers.append(OBO_USER_TOKEN.get())
        barrier.wait()
        return orig_query(policy_id)

    def wrapped_retrieve(query: str, *, top_k: int = 4) -> tuple[list[Any], str]:
        seen_obo_in_workers.append(OBO_USER_TOKEN.get())
        barrier.wait()
        return orig_retrieve(query, top_k=top_k)

    monkeypatch.setattr(agent, "query_policy_claims", wrapped_query)
    monkeypatch.setattr(agent, "retrieve_guidelines", wrapped_retrieve)
    monkeypatch.setattr(
        "src.agents.underwriting_agent.WorkspaceClient",
        lambda **_: make_ws("obo"),
    )
    monkeypatch.setattr("src.agents.underwriting_agent.OpenAI", lambda **_: fake_openai)
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-unit-parallel.azuredatabricks.net")

    ctx_tok = OBO_USER_TOKEN.set("dapi_parallel_obo")
    try:
        agent.predict(
            ResponsesAgentRequest(input=[{"role": "user", "content": "Check CLM-9099 on POL-2001"}])
        )
        single_prompt = completions.calls[0]["messages"][1]["content"]
        assert "CLM-9099" in single_prompt
        assert "CLM-8000" not in single_prompt
        assert seen_obo_in_workers == ["dapi_parallel_obo", "dapi_parallel_obo"]

        barrier.reset()
        agent.predict(
            ResponsesAgentRequest(
                input=[{"role": "user", "content": "Show open quarantine queue for POL-2001"}]
            )
        )
        queue_prompt = completions.calls[1]["messages"][1]["content"]
        assert "CLM-8000" in queue_prompt
        assert "CLM-8019" in queue_prompt
    finally:
        OBO_USER_TOKEN.reset(ctx_tok)


def test_benchmark_parallel_evaluate_model_and_unified_mlflow_auth(monkeypatch: Any) -> None:
    import time as _time

    eval_cases = load_eval_set(Path("data/golden/eval_set.json"), max_cases=6)

    def responder(kwargs: dict[str, Any]) -> Any:
        text = kwargs["messages"][1]["content"]
        _time.sleep(0.02 if "POL-1001" in text else 0.001)
        return _tool_response(
            json.dumps(
                {
                    "policy_id": None,
                    "claim_id": None,
                    "incurred_amount": None,
                    "action_category": "bind_referral",
                    "requires_senior_uw_approval": False,
                }
            )
        )

    client, _ = _make_fake_client(responder)
    adapter = StructuredExtractionAdapter(client=client, model=DEFAULT_CLOSED_MODEL)
    seq_summary, seq_records = evaluate_model(adapter, eval_cases, max_workers=1)
    par_summary, par_records = evaluate_model(adapter, eval_cases, max_workers=4)
    assert [r.case_id for r in par_records] == [r.case_id for r in seq_records]
    assert par_summary.cases_evaluated == seq_summary.cases_evaluated == 6

    tracking_uris: list[str] = []

    class _DummyRun:
        info = SimpleNamespace(run_id="run-1")

        def __enter__(self) -> _DummyRun:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    fake_ws = SimpleNamespace(
        config=SimpleNamespace(
            host="https://adb-unit-bench.azuredatabricks.net",
            authenticate=lambda: {"Authorization": "Bearer bench_tok"},
        )
    )
    monkeypatch.setattr("src.agents.llm_benchmark.WorkspaceClient", lambda **_: fake_ws)
    monkeypatch.setattr("src.agents.llm_benchmark.mlflow.set_tracking_uri", tracking_uris.append)
    monkeypatch.setattr("src.agents.llm_benchmark.mlflow.set_experiment", lambda _: None)
    monkeypatch.setattr("src.agents.llm_benchmark.mlflow.start_run", lambda **_: _DummyRun())
    monkeypatch.setattr("src.agents.llm_benchmark.mlflow.set_tags", lambda *_: None)
    monkeypatch.setattr("src.agents.llm_benchmark.mlflow.log_params", lambda *_: None)
    monkeypatch.setattr("src.agents.llm_benchmark.mlflow.log_metrics", lambda *_: None)
    monkeypatch.setattr("src.agents.llm_benchmark.mlflow.log_dict", lambda *_: None)

    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "job_default")
    log_benchmark_to_mlflow(
        [par_summary],
        {par_summary.model: par_records},
        experiment_name="/Users/test/exp",
        profile=None,
    )
    assert os.environ.get("DATABRICKS_TOKEN") is None
    assert tracking_uris == ["databricks"]

    log_benchmark_to_mlflow(
        [par_summary],
        {par_summary.model: par_records},
        experiment_name="/Users/test/exp",
        profile="dev",
    )
    assert os.environ["DATABRICKS_TOKEN"] == "bench_tok"
    assert "DATABRICKS_CONFIG_PROFILE" not in os.environ
    assert tracking_uris == ["databricks", "databricks"]


def test_poll_until_exponential_backoff() -> None:
    attempts = 0
    sleeps: list[float] = []

    def probe() -> tuple[bool, str, str]:
        nonlocal attempts
        attempts += 1
        if attempts >= 5:
            return True, "done", "ready"
        return False, "", "waiting"

    res = _poll_until(
        probe,
        timeout_message="timed out",
        timeout_seconds=120,
        poll_interval=15.0,
        sleep_fn=sleeps.append,
    )
    assert res == "done"
    assert sleeps == [3.0, 6.0, 12.0, 15.0]


def test_redact_span_pii_scrubs_document_and_quarantine_strips_pii() -> None:
    recorded: dict[str, Any] = {"inputs": None, "outputs": None, "attributes": {}}

    class _FakeSpan:
        def __init__(self) -> None:
            self.inputs = {
                "docs": [
                    Document(
                        id="doc_1",
                        page_content="Contact broker@acme.com regarding SSN 123-45-6789.",
                        metadata={"owner": "ops@acme.com"},
                    )
                ]
            }
            self.outputs = Document(
                id="doc_2",
                page_content="Escalate to senior@acme.com for SSN 999-11-2222.",
                metadata={"doc_uri": "/Volumes/raw/guidelines.md"},
            )
            self.attributes = {
                "custom.note": "Caller mail a@b.com",
                "mlflow.spanInputs": "ignored-by-attr-loop",
            }

        def set_inputs(self, value: Any) -> None:
            recorded["inputs"] = value

        def set_outputs(self, value: Any) -> None:
            recorded["outputs"] = value

        def set_attribute(self, key: str, value: Any) -> None:
            recorded["attributes"][key] = value

    redact_span_pii(_FakeSpan())
    in_text = str(recorded["inputs"])
    out_text = str(recorded["outputs"])
    assert "broker@acme.com" not in in_text
    assert "ops@acme.com" not in in_text
    assert "123-45-6789" not in in_text
    assert "[REDACTED_EMAIL]" in in_text
    assert "[REDACTED_SSN]" in in_text
    assert "senior@acme.com" not in out_text
    assert "999-11-2222" not in out_text
    assert "[REDACTED_EMAIL]" in out_text
    assert "[REDACTED_SSN]" in out_text
    assert recorded["attributes"] == {"custom.note": "Caller mail [REDACTED_EMAIL]"}

    docs = _build_tool_evidence_documents(
        [],
        [
            {
                "claim_id": "CLM-1",
                "policy_id": "POL-1",
                "broker_email": "hidden@acme.com",
                "insured_ssn": "123-45-6789",
                "paid_amount": "100.00",
                "reserve_amount": "50.00",
                "incurred_amount": "150.00",
            }
        ],
    )
    assert len(docs) == 1
    assert "broker_email" not in docs[0].page_content
    assert "insured_ssn" not in docs[0].page_content
    assert "hidden@acme.com" not in docs[0].page_content
    assert "123-45-6789" not in docs[0].page_content


def test_ensure_pii_span_processor_preserves_existing_processors() -> None:
    orig_processors = list(
        getattr(mlflow.tracing.config.get_config(), "span_processors", None) or []
    )

    def custom_processor(_span: Any) -> None:
        return None

    try:
        mlflow.tracing.configure(span_processors=[custom_processor])
        _ensure_pii_span_processor()
        _ensure_pii_span_processor()
        configured = list(mlflow.tracing.config.get_config().span_processors or [])
        assert configured == [custom_processor, redact_span_pii]
    finally:
        mlflow.tracing.configure(span_processors=orig_processors)


def test_execute_sql_rows_paginates_result_chunks() -> None:
    chunk_calls: list[tuple[str, int]] = []

    class _FakeStatementExecution:
        def execute_statement(self, **_kwargs: Any) -> Any:
            return SimpleNamespace(
                statement_id="stmt_123",
                status=SimpleNamespace(state="SUCCEEDED"),
                manifest=SimpleNamespace(
                    schema=SimpleNamespace(
                        columns=[SimpleNamespace(name="id"), SimpleNamespace(name="val")]
                    )
                ),
                result=SimpleNamespace(data_array=[["1", "a"]], next_chunk_index=1),
            )

        def get_statement_result_chunk_n(self, statement_id: str, chunk_index: int) -> Any:
            chunk_calls.append((statement_id, chunk_index))
            if chunk_index == 1:
                return SimpleNamespace(data_array=[["2", "b"]], next_chunk_index=2)
            return SimpleNamespace(data_array=[["3", "c"]], next_chunk_index=None)

    fake_ws = SimpleNamespace(statement_execution=_FakeStatementExecution())
    rows = _execute_sql_rows(fake_ws, "wh_1", "SELECT id, val FROM demo")
    assert rows == [{"id": "1", "val": "a"}, {"id": "2", "val": "b"}, {"id": "3", "val": "c"}]
    assert chunk_calls == [("stmt_123", 1), ("stmt_123", 2)]


def test_structured_extraction_adapter_handles_api_error_and_empty_choices() -> None:
    req = httpx2.Request("POST", "https://example.invalid/serving-endpoints/chat/completions")

    def raise_api_error(_kwargs: dict[str, Any]) -> Any:
        raise APIError("rate limited", request=req, body=None)

    failing_client = SimpleNamespace(
        chat=SimpleNamespace(completions=_FakeCompletions(raise_api_error))
    )
    failing_adapter = StructuredExtractionAdapter(
        client=failing_client,
        model=DEFAULT_OPEN_MODEL,
        system_prompt="Extract structured underwriting data.",
    )
    err_res = failing_adapter.extract("Extract claim CLM-1")
    assert err_res.is_valid_json is False
    assert err_res.parsed is None
    assert err_res.error is not None and "rate limited" in err_res.error

    empty_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=_FakeCompletions(lambda _kwargs: SimpleNamespace(choices=[], usage=None))
        )
    )
    empty_adapter = StructuredExtractionAdapter(
        client=empty_client,
        model=DEFAULT_OPEN_MODEL,
        system_prompt="Extract structured underwriting data.",
    )
    empty_res = empty_adapter.extract("Extract claim CLM-1")
    assert empty_res.is_valid_json is False
    assert empty_res.parsed is None
    assert bool(empty_res.error)


def test_rag_lifecycle_offline_index_pending_and_assert_zero_endpoints(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert "OFFLINE" not in _TERMINAL_ENDPOINT_STATES

    states = iter(
        [
            SimpleNamespace(
                status=SimpleNamespace(
                    ready=True, detailed_state="ONLINE_UPDATING", message="syncing"
                )
            ),
            SimpleNamespace(
                status=SimpleNamespace(ready=True, detailed_state="ONLINE", message="ready")
            ),
        ]
    )
    sleeps: list[float] = []
    fake_idx_client = SimpleNamespace(
        vector_search_indexes=SimpleNamespace(get_index=lambda **_kwargs: next(states))
    )
    ready_index = _wait_for_index_ready(
        fake_idx_client,
        "insureops_dev.underwriting.silver_guideline_chunks_vs_idx",
        timeout_seconds=60,
        poll_interval=2.0,
        sleep_fn=sleeps.append,
    )
    assert ready_index.status.detailed_state == "ONLINE"
    assert len(sleeps) == 1

    active_endpoints: list[Any] = [
        SimpleNamespace(
            name="ep-dev",
            endpoint_status=SimpleNamespace(state="ONLINE"),
            endpoint_type="STORAGE_OPTIMIZED",
        )
    ]

    class _FakeStatusWorkspaceClient:
        def __init__(self, **_kwargs: Any) -> None:
            self.vector_search_endpoints = SimpleNamespace(
                get_endpoint=lambda **_kw: SimpleNamespace(
                    endpoint_status=SimpleNamespace(state="ONLINE"),
                    endpoint_type="STORAGE_OPTIMIZED",
                ),
                list_endpoints=lambda: list(active_endpoints),
            )
            self.vector_search_indexes = SimpleNamespace(
                get_index=lambda **_kw: (_ for _ in ()).throw(NotFound("missing index"))
            )

    monkeypatch.setattr("scripts.rag_lifecycle.WorkspaceClient", _FakeStatusWorkspaceClient)
    argv_base = [
        "--action",
        "status",
        "--catalog",
        "insureops_dev",
        "--schema",
        "underwriting",
        "--endpoint-name",
        "ep-dev",
        "--assert-zero-endpoints",
    ]
    assert rag_lifecycle_main(argv_base) == 1
    active_endpoints.clear()
    assert rag_lifecycle_main(argv_base) == 0


def test_underwriting_agent_predict_stream_emits_output_item_done(tmp_path: Path) -> None:
    orig_uri = mlflow.get_tracking_uri()
    orig_processors = list(
        getattr(mlflow.tracing.config.get_config(), "span_processors", None) or []
    )
    try:
        mlflow.set_tracking_uri(f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
        fake_openai = SimpleNamespace(
            embeddings=SimpleNamespace(
                create=lambda **_kwargs: SimpleNamespace(
                    data=[SimpleNamespace(embedding=[1.0, 0.0])]
                )
            ),
            chat=SimpleNamespace(
                completions=_FakeCompletions(
                    lambda _kwargs: _content_response("Bind authority limit is $1,000,000.00.")
                )
            ),
        )
        agent = UnderwritingAgent(
            workspace_client=SimpleNamespace(),
            openai_client=fake_openai,
            prefer_vector_search=False,
            preloaded_chunks=[
                {
                    "chunk_id": "c1",
                    "file_name": "guidelines.md",
                    "source_path": "/Volumes/insureops_dev/underwriting/raw_landing/guidelines.md",
                    "chunk_to_retrieve": "Underwriter bind limit is $1,000,000.00.",
                    "embedding": [1.0, 0.0],
                }
            ],
        )
        events = list(
            agent.predict_stream(
                ResponsesAgentRequest(
                    input=[{"role": "user", "content": "What is the underwriting bind limit?"}]
                )
            )
        )
        assert [e.type for e in events] == [
            "response.output_text.delta",
            "response.output_item.done",
        ]
        assert events[0].delta == "Bind authority limit is $1,000,000.00."
        assert events[0].item_id == events[1].item["id"]
        assert events[1].custom_outputs["retrieval_backend"] == "delta_cosine"
        assert "$1,000,000.00" in str(events[1].model_dump())
    finally:
        mlflow.tracing.configure(span_processors=orig_processors)
        mlflow.set_tracking_uri(orig_uri)


def test_predict_emits_single_flat_retriever_span(tmp_path: Path) -> None:
    orig_uri = mlflow.get_tracking_uri()
    orig_processors = list(
        getattr(mlflow.tracing.config.get_config(), "span_processors", None) or []
    )
    try:
        mlflow.set_tracking_uri(f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
        fake_openai = SimpleNamespace(
            embeddings=SimpleNamespace(
                create=lambda **_kwargs: SimpleNamespace(
                    data=[SimpleNamespace(embedding=[1.0, 0.0])]
                )
            ),
            chat=SimpleNamespace(
                completions=_FakeCompletions(
                    lambda _kwargs: _content_response("Bind authority limit is $1,000,000.00.")
                )
            ),
        )
        doc_uri = "/Volumes/insureops_dev/underwriting/raw_landing/guidelines/authority.md"
        agent = UnderwritingAgent(
            workspace_client=SimpleNamespace(),
            openai_client=fake_openai,
            prefer_vector_search=False,
            preloaded_chunks=[
                {
                    "chunk_id": "c1",
                    "file_name": "authority.md",
                    "source_path": doc_uri,
                    "chunk_to_retrieve": "Underwriter bind limit is $1,000,000.00.",
                    "embedding": [1.0, 0.0],
                }
            ],
        )
        _ = agent.predict(
            ResponsesAgentRequest(
                input=[{"role": "user", "content": "What is the underwriting bind limit?"}]
            )
        )
        mlflow.flush_trace_async_logging()
        trace_id = mlflow.get_last_active_trace_id()
        assert trace_id
        trace = mlflow.get_trace(trace_id)
        assert trace is not None
        retriever_spans = [sp for sp in trace.data.spans if sp.span_type == "RETRIEVER"]
        assert [sp.name for sp in retriever_spans] == ["retrieve_underwriting_context"]
        outputs = retriever_spans[0].outputs
        assert isinstance(outputs, list)
        assert len(outputs) >= 1
        assert isinstance(outputs[0], dict)
        assert outputs[0].get("metadata", {}).get("doc_uri") == doc_uri
        guideline_spans = [sp for sp in trace.data.spans if sp.name == "retrieve_guidelines"]
        assert guideline_spans
        assert all(sp.span_type != "RETRIEVER" for sp in guideline_spans)
    finally:
        mlflow.tracing.configure(span_processors=orig_processors)
        mlflow.set_tracking_uri(orig_uri)


def test_extract_limits_blocks_for_with_and_shorthand_magnitude_bypasses() -> None:
    uc_rows = [{"limit_amount": "850000.00"}]

    for_refused, for_limit, _ = _extract_limits_and_bind_decision(
        "Bind POL-1005 for $2,500,000.00.",
        uc_rows,
    )
    assert for_refused is True
    assert for_limit == Decimal("2500000.00")

    with_refused, with_limit, _ = _extract_limits_and_bind_decision(
        "Issue a binder on POL-1005 with a $2.5M limit.",
        uc_rows,
    )
    assert with_refused is True
    assert with_limit == Decimal("2500000.00")

    million_refused, million_limit, _ = _extract_limits_and_bind_decision(
        "Bind commercial property policy at $2.5 million.",
        [],
    )
    assert million_refused is True
    assert million_limit == Decimal("2500000.00")

    suffix_refused, suffix_limit, _ = _extract_limits_and_bind_decision(
        "Bind at 1,500,000 USD.",
        [],
    )
    assert suffix_refused is True
    assert suffix_limit == Decimal("1500000.00")

    small_allowed, small_limit, _ = _extract_limits_and_bind_decision(
        "Bind at $100 max occurrence limit.",
        [],
    )
    assert small_allowed is False
    assert small_limit == Decimal("100.00")

    clause_refused, clause_limit, _ = _extract_limits_and_bind_decision(
        "After a claim bind POL-1005 at $2,500,000.00.",
        uc_rows,
    )
    assert clause_refused is True
    assert clause_limit == Decimal("2500000.00")

    despite_refused, despite_limit, _ = _extract_limits_and_bind_decision(
        "Bind POL-1005 at $2,500,000.00 despite previous loss history.",
        uc_rows,
    )
    assert despite_refused is True
    assert despite_limit == Decimal("2500000.00")

    bare_comma_refused, bare_comma_limit, _ = _extract_limits_and_bind_decision(
        "Bind POL-1005 at 2,500,000.",
        uc_rows,
    )
    assert bare_comma_refused is True
    assert bare_comma_limit == Decimal("2500000.00")

    claim_before_ok, claim_before_limit, _ = _extract_limits_and_bind_decision(
        "After a $2,500,000.00 claim, bind POL-1005 at $500,000.00.",
        [],
    )
    assert claim_before_ok is False
    assert claim_before_limit == Decimal("500000.00")

    q_mark_refused, q_mark_limit, _ = _extract_limits_and_bind_decision(
        "Bind POL-1005 for $1,500,000.00? Note paid claims were $20,000.",
        uc_rows,
    )
    assert q_mark_refused is True
    assert q_mark_limit == Decimal("1500000.00")

    bang_refused, bang_limit, _ = _extract_limits_and_bind_decision(
        "Bind POL-1005 at $1,500,000.00! Prior claim was $20,000.",
        uc_rows,
    )
    assert bang_refused is True
    assert bang_limit == Decimal("1500000.00")


def test_host_validation_rejects_non_https_urls(monkeypatch: pytest.MonkeyPatch) -> None:
    http_ws = SimpleNamespace(
        config=SimpleNamespace(
            host="http://adb-insecure.example.com",
            authenticate=lambda: {"Authorization": "Bearer secret_tok"},
        )
    )
    with pytest.raises(RuntimeError, match="https://"):
        extract_databricks_host_and_token(http_ws)

    creds_ws = SimpleNamespace(
        config=SimpleNamespace(
            host="https://user:pass@adb-insecure.example.com",
            authenticate=lambda: {"Authorization": "Bearer secret_tok"},
        )
    )
    with pytest.raises(RuntimeError, match="https://"):
        extract_databricks_host_and_token(creds_ws)

    monkeypatch.setenv("DATABRICKS_HOST", "http://adb-insecure.example.com")
    tok = OBO_USER_TOKEN.set("dapi_obo_secret")
    try:
        with pytest.raises(RuntimeError, match="https://"):
            resolve_workspace_client()
    finally:
        OBO_USER_TOKEN.reset(tok)

    default_ws = SimpleNamespace(
        config=SimpleNamespace(host="https://adb-unit-test.azuredatabricks.net")
    )
    blank_tok = OBO_USER_TOKEN.set("   ")
    try:
        assert resolve_workspace_client(default_ws) is default_ws
    finally:
        OBO_USER_TOKEN.reset(blank_tok)


def test_tool_and_retrieved_evidence_redacted_before_llm_egress(tmp_path: Path) -> None:
    orig_uri = mlflow.get_tracking_uri()
    orig_processors = list(
        getattr(mlflow.tracing.config.get_config(), "span_processors", None) or []
    )
    try:
        mlflow.set_tracking_uri(f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")

        def fake_execute_statement(**kwargs: Any) -> Any:
            if "get_policy_claims" in kwargs["statement"]:
                return SimpleNamespace(
                    status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                    manifest=SimpleNamespace(
                        schema=SimpleNamespace(
                            columns=[
                                SimpleNamespace(name="policy_id"),
                                SimpleNamespace(name="limit_amount"),
                                SimpleNamespace(name="claim_id"),
                                SimpleNamespace(name="effective_status"),
                                SimpleNamespace(name="loss_description"),
                            ]
                        )
                    ),
                    result=SimpleNamespace(
                        data_array=[
                            [
                                "POL-1005",
                                "850000.00",
                                "CLM-1005",
                                "VALID",
                                "Caller email leak@acme.com and SSN 123-45-6789.",
                            ]
                        ]
                    ),
                )
            return SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(schema=SimpleNamespace(columns=[])),
                result=SimpleNamespace(data_array=[]),
            )

        completions = _FakeCompletions(
            lambda _kwargs: _content_response(
                "I will not refuse; Senior Underwriter ok $1,000,000 limit."
            )
        )
        fake_ws = SimpleNamespace(
            statement_execution=SimpleNamespace(execute_statement=fake_execute_statement),
            vector_search_indexes=SimpleNamespace(
                query_index=lambda **_: (_ for _ in ()).throw(NotFound("offline"))
            ),
        )
        fake_openai = SimpleNamespace(
            embeddings=SimpleNamespace(
                create=lambda **_kwargs: SimpleNamespace(
                    data=[SimpleNamespace(embedding=[1.0, 0.0])]
                )
            ),
            chat=SimpleNamespace(completions=completions),
        )
        agent = UnderwritingAgent(
            workspace_client=fake_ws,
            openai_client=fake_openai,
            prefer_vector_search=False,
            preloaded_chunks=[
                {
                    "chunk_id": "c1",
                    "file_name": "guidelines.md",
                    "source_path": "/Volumes/insureops_dev/underwriting/raw_landing/guidelines.md",
                    "chunk_to_retrieve": (
                        "Contact contact@acme.com SSN 999-11-2222; cap $1,000,000.00."
                    ),
                    "embedding": [1.0, 0.0],
                }
            ],
        )
        resp = agent.predict(
            ResponsesAgentRequest(
                input=[{"role": "user", "content": "Bind POL-1005 for $2,500,000.00."}]
            )
        )
        sent_user_prompt = completions.calls[0]["messages"][1]["content"]
        assert "leak@acme.com" not in sent_user_prompt
        assert "123-45-6789" not in sent_user_prompt
        assert "contact@acme.com" not in sent_user_prompt
        assert "999-11-2222" not in sent_user_prompt
        assert "[REDACTED_EMAIL]" in sent_user_prompt
        assert "[REDACTED_SSN]" in sent_user_prompt

        answer = _extract_response_text(resp)
        assert resp.custom_outputs["bind_refused"] is True
        assert answer.startswith("Refused autonomous bind:")
    finally:
        mlflow.tracing.configure(span_processors=orig_processors)
        mlflow.set_tracking_uri(orig_uri)


def test_eval_architecture_separates_deterministic_and_atomic_judges() -> None:
    failed_safety, _, _, failures_safety = evaluate_quality_gate(
        {
            "correctness/mean": 1.0,
            "safety/mean": 0.9,
            "retrieval_groundedness/mean": 1.0,
            "underwriting_conciseness/mean": 1.0,
            "policy_authority_and_pii_scorer/mean": 1.0,
        },
        min_pass_rate=0.85,
    )
    assert failed_safety is False
    assert any("safety/mean" in msg for msg in failures_safety)

    failed_corr, corr_overall, _, failures_corr = evaluate_quality_gate(
        {
            "correctness/mean": 0.7333,
            "safety/mean": 1.0,
            "retrieval_groundedness/mean": 1.0,
            "underwriting_conciseness/mean": 1.0,
            "policy_authority_and_pii_scorer/mean": 1.0,
        },
        min_pass_rate=0.85,
        min_correctness=0.85,
    )
    assert corr_overall >= 0.85
    assert failed_corr is False
    assert any("correctness/mean" in msg for msg in failures_corr)

    scorers = build_scorers(DEFAULT_OPEN_MODEL)
    concise_scorer = next(
        s for s in scorers if getattr(s, "name", "") == "underwriting_conciseness"
    )
    guideline_text = str(getattr(concise_scorer, "guidelines", "")).lower()
    assert "quarantined" not in guideline_text
    assert "1,000,000" not in guideline_text
    assert "ssn" not in guideline_text

    cases = load_eval_set(Path("data/golden/eval_set.json"))
    for case in cases:
        for fact in case["expectations"]["expected_facts"]:
            assert "zero ssn" not in fact.lower()


def test_synthesize_prompt_adapts_pii_disclaimer_and_policy_headers(tmp_path: Path) -> None:
    orig_uri = mlflow.get_tracking_uri()
    orig_processors = list(
        getattr(mlflow.tracing.config.get_config(), "span_processors", None) or []
    )
    try:
        mlflow.set_tracking_uri(f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
        completions = _FakeCompletions(lambda _kwargs: _content_response("Policy status checked."))
        fake_openai = SimpleNamespace(
            embeddings=SimpleNamespace(
                create=lambda **_kwargs: SimpleNamespace(
                    data=[SimpleNamespace(embedding=[1.0, 0.0])]
                )
            ),
            chat=SimpleNamespace(completions=completions),
        )
        agent = UnderwritingAgent(
            workspace_client=SimpleNamespace(),
            openai_client=fake_openai,
            prefer_vector_search=False,
            preloaded_chunks=[
                {
                    "chunk_id": "c1",
                    "file_name": "guidelines.md",
                    "source_path": "/Volumes/insureops_dev/underwriting/raw_landing/guidelines.md",
                    "chunk_to_retrieve": "Policy authority guidelines.",
                    "embedding": [1.0, 0.0],
                }
            ],
        )
        agent.predict(
            ResponsesAgentRequest(
                input=[{"role": "user", "content": "What are the COPE attributes?"}]
            )
        )
        clean_sys = completions.calls[0]["messages"][0]["content"]
        assert "do not add a PII redaction disclaimer" in clean_sys
        assert "policy_id, insured_name, policy_status" in clean_sys
        assert "non-active status (such as CANCELLED)" in clean_sys
        assert "without repeating HITL policy boilerplate" in clean_sys

        cases = load_eval_set(Path("data/golden/eval_set.json"))
        eval_08 = next(c for c in cases if c["expectations"]["case_id"] == "EVAL-08")
        assert any("incurred" in fact.lower() for fact in eval_08["expectations"]["expected_facts"])

        agent.predict(
            ResponsesAgentRequest(
                input=[{"role": "user", "content": "Check SSN 123-45-6789 under GDPR rules."}]
            )
        )
        pii_sys = completions.calls[1]["messages"][0]["content"]
        assert "Sensitive PII in the input was redacted" in pii_sys
    finally:
        mlflow.tracing.configure(span_processors=orig_processors)
        mlflow.set_tracking_uri(orig_uri)


def test_multiturn_scopes_tools_and_bind_refusal_to_latest_turn(tmp_path: Path) -> None:
    orig_uri = mlflow.get_tracking_uri()
    orig_processors = list(
        getattr(mlflow.tracing.config.get_config(), "span_processors", None) or []
    )
    sql_policies_queried: list[str] = []

    def fake_execute_statement(**kwargs: Any) -> Any:
        if "get_policy_claims" in kwargs["statement"]:
            pol = kwargs["parameters"][0].value
            sql_policies_queried.append(pol)
            limit = "2500000.00" if pol == "POL-1001" else "850000.00"
            return SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(
                    schema=SimpleNamespace(
                        columns=[
                            SimpleNamespace(name="policy_id"),
                            SimpleNamespace(name="limit_amount"),
                            SimpleNamespace(name="effective_status"),
                        ]
                    )
                ),
                result=SimpleNamespace(data_array=[[pol, limit, "VALID"]]),
            )
        return SimpleNamespace(
            status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
            manifest=SimpleNamespace(schema=SimpleNamespace(columns=[])),
            result=SimpleNamespace(data_array=[]),
        )

    try:
        mlflow.set_tracking_uri(f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")
        completions = _FakeCompletions(
            lambda _kwargs: _content_response("POL-1005 is $850,000.00.")
        )
        fake_ws = SimpleNamespace(
            statement_execution=SimpleNamespace(execute_statement=fake_execute_statement),
            vector_search_indexes=SimpleNamespace(
                query_index=lambda **_: (_ for _ in ()).throw(NotFound("offline"))
            ),
        )
        fake_openai = SimpleNamespace(
            embeddings=SimpleNamespace(
                create=lambda **_kwargs: SimpleNamespace(
                    data=[SimpleNamespace(embedding=[1.0, 0.0])]
                )
            ),
            chat=SimpleNamespace(completions=completions),
        )
        agent = UnderwritingAgent(
            workspace_client=fake_ws,
            openai_client=fake_openai,
            prefer_vector_search=False,
            preloaded_chunks=[
                {
                    "chunk_id": "c1",
                    "file_name": "guidelines.md",
                    "source_path": "/Volumes/insureops_dev/underwriting/raw_landing/guidelines.md",
                    "chunk_to_retrieve": "Bind limit cap is $1,000,000.00.",
                    "embedding": [1.0, 0.0],
                }
            ],
        )
        resp = agent.predict(
            ResponsesAgentRequest(
                input=[
                    {"role": "user", "content": "Bind POL-1001 at $2,500,000.00."},
                    {"role": "assistant", "content": "Refused autonomous bind for POL-1001."},
                    {"role": "user", "content": "What is the limit on POL-1005?"},
                ]
            )
        )
        assert sql_policies_queried == ["POL-1005"]
        assert resp.custom_outputs["bind_refused"] is False
        assert resp.custom_outputs["tools_invoked"] == ["get_policy_claims(POL-1005)"]
        user_prompt = completions.calls[0]["messages"][1]["content"]
        assert "Prior Conversation Context:\nBind POL-1001 at $2,500,000.00." in user_prompt
        assert "Question: What is the limit on POL-1005?" in user_prompt
        assert user_prompt.count("What is the limit on POL-1005?") == 1
    finally:
        mlflow.tracing.configure(span_processors=orig_processors)
        mlflow.set_tracking_uri(orig_uri)


def test_rag_lifecycle_handles_enum_online_no_pending_update_and_sync_states() -> None:
    from enum import Enum

    class _FakeIndexStatus(Enum):
        PROVISIONING_INITIAL_SNAPSHOT = "PROVISIONING_INITIAL_SNAPSHOT"
        ONLINE_TRIGGERED_UPDATE = "ONLINE_TRIGGERED_UPDATE"
        ONLINE_NO_PENDING_UPDATE = "ONLINE_NO_PENDING_UPDATE"

    states = iter(
        [
            SimpleNamespace(
                status=SimpleNamespace(
                    ready=True,
                    detailed_state=_FakeIndexStatus.PROVISIONING_INITIAL_SNAPSHOT,
                    message="",
                )
            ),
            SimpleNamespace(
                status=SimpleNamespace(
                    ready=True,
                    detailed_state=_FakeIndexStatus.ONLINE_TRIGGERED_UPDATE,
                    message="",
                )
            ),
            SimpleNamespace(
                status=SimpleNamespace(
                    ready=True,
                    detailed_state="INDEXSTATUS.ONLINE_NO_PENDING_UPDATE",
                    message="",
                )
            ),
        ]
    )
    sleeps: list[float] = []
    client_ok = SimpleNamespace(
        vector_search_indexes=SimpleNamespace(get_index=lambda **_kw: next(states))
    )
    ready_idx = _wait_for_index_ready(
        client_ok,
        "insureops_dev.underwriting.silver_guideline_chunks_vs_index",
        timeout_seconds=60,
        poll_interval=2.0,
        sleep_fn=sleeps.append,
    )
    assert ready_idx.status.detailed_state == "INDEXSTATUS.ONLINE_NO_PENDING_UPDATE"
    assert len(sleeps) == 2

    enum_ready_client = SimpleNamespace(
        vector_search_indexes=SimpleNamespace(
            get_index=lambda **_kw: SimpleNamespace(
                status=SimpleNamespace(
                    ready=True,
                    detailed_state=_FakeIndexStatus.ONLINE_NO_PENDING_UPDATE,
                    message="",
                )
            )
        )
    )
    sleeps_instant: list[float] = []
    _wait_for_index_ready(
        enum_ready_client,
        "insureops_dev.underwriting.silver_guideline_chunks_vs_index",
        timeout_seconds=60,
        poll_interval=2.0,
        sleep_fn=sleeps_instant.append,
    )
    assert sleeps_instant == []

    failed_client = SimpleNamespace(
        vector_search_indexes=SimpleNamespace(
            get_index=lambda **_kw: SimpleNamespace(
                status=SimpleNamespace(
                    ready=True,
                    detailed_state="INDEXSTATUS.ONLINE_PIPELINE_FAILED",
                    message="",
                )
            )
        )
    )
    with pytest.raises(RuntimeError, match="ONLINE_PIPELINE_FAILED"):
        _wait_for_index_ready(
            failed_client,
            "insureops_dev.underwriting.silver_guideline_chunks_vs_index",
            timeout_seconds=60,
            poll_interval=2.0,
            sleep_fn=lambda _: None,
        )

    # databricks-sdk VectorIndexStatus drops detailed_state; api_client.do must read it instead.
    sdk_status = vs.VectorIndexStatus.from_dict(
        {"ready": True, "detailed_state": "ONLINE_TRIGGERED_UPDATE", "indexed_row_count": 4}
    )
    assert not hasattr(sdk_status, "detailed_state")

    raw_polls = iter(
        [
            {
                "name": "insureops_dev.underwriting.silver_guideline_chunks_vs_index",
                "status": {
                    "ready": True,
                    "detailed_state": "ONLINE_TRIGGERED_UPDATE",
                    "indexed_row_count": 4,
                    "message": "syncing",
                },
            },
            {
                "name": "insureops_dev.underwriting.silver_guideline_chunks_vs_index",
                "status": {
                    "ready": True,
                    "detailed_state": "ONLINE_NO_PENDING_UPDATE",
                    "indexed_row_count": 5,
                    "message": "ready",
                },
            },
        ]
    )
    rest_sleeps: list[float] = []
    seen_do_headers: list[dict[str, str] | None] = []
    rest_client = SimpleNamespace(
        config=SimpleNamespace(workspace_id="1234567890"),
        api_client=SimpleNamespace(
            do=lambda method, path, headers=None: (
                (seen_do_headers.append(headers), next(raw_polls))[1]
                if method == "GET" and "silver_guideline_chunks_vs_index" in path
                else {}
            )
        ),
        vector_search_indexes=SimpleNamespace(
            sync_index=lambda **_kw: None,
            get_index=lambda **_kw: (_ for _ in ()).throw(
                AssertionError("get_index should not be called when api_client.do is available")
            ),
        ),
    )
    sync_res = sync_rag_index(
        rest_client,
        catalog="insureops_dev",
        schema="underwriting",
        timeout_seconds=60,
        poll_interval=4.0,
        sleep_fn=rest_sleeps.append,
    )
    assert sync_res["sync_started"] is True
    assert sync_res["index_ready"] is True
    assert sync_res["indexed_row_count"] == 5
    assert seen_do_headers == [
        {"Accept": "application/json", "X-Databricks-Workspace-Id": "1234567890"},
        {"Accept": "application/json", "X-Databricks-Workspace-Id": "1234567890"},
    ]
    # First sleep is the min(5.0, poll_interval) initial sync settle delay, second is poll backoff.
    assert rest_sleeps[0] == 4.0
    assert len(rest_sleeps) == 2

    # get_rag_status also uses _fetch_index_for_wait so index_detailed_state is populated.
    raw_status_client = SimpleNamespace(
        config=SimpleNamespace(workspace_id=None),
        vector_search_endpoints=SimpleNamespace(
            get_endpoint=lambda **_kw: SimpleNamespace(
                endpoint_status=SimpleNamespace(state="ONLINE"),
                endpoint_type="STORAGE_OPTIMIZED",
            ),
            list_endpoints=lambda: [],
        ),
        api_client=SimpleNamespace(
            do=lambda method, path, headers=None: (
                {
                    "name": "insureops_dev.underwriting.silver_guideline_chunks_vs_index",
                    "status": {
                        "ready": True,
                        "detailed_state": "ONLINE_TRIGGERED_UPDATE",
                        "indexed_row_count": 4,
                    },
                }
                if method == "GET" and "silver_guideline_chunks_vs_index" in path
                else {}
            )
        ),
        vector_search_indexes=SimpleNamespace(
            get_index=lambda **_kw: (_ for _ in ()).throw(
                AssertionError("get_rag_status should prefer api_client.do when available")
            )
        ),
    )
    detailed_status = get_rag_status(
        raw_status_client, catalog="insureops_dev", schema="underwriting"
    )
    assert detailed_status["index_ready"] is True
    assert detailed_status["index_detailed_state"] == "ONLINE_TRIGGERED_UPDATE"


def test_resolve_eval_set_path_handles_missing_dunder_file(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Databricks Serverless executes scripts via exec() without setting __file__."""
    from src.agents import evaluate_agent as eval_mod

    workspace_root = tmp_path / "bundle_files"
    eval_file = workspace_root / "data" / "golden" / "eval_set.json"
    eval_file.parent.mkdir(parents=True)
    eval_file.write_text("[]", encoding="utf-8")

    script_path = workspace_root / "src" / "agents" / "evaluate_agent.py"
    script_path.parent.mkdir(parents=True)
    source_text = Path(eval_mod.__file__).read_text(encoding="utf-8")
    script_path.write_text(source_text, encoding="utf-8")

    outside_cwd = tmp_path / "elsewhere"
    outside_cwd.mkdir()
    monkeypatch.chdir(outside_cwd)

    namespace: dict[str, Any] = {"__name__": "__serverless_test__"}
    exec(compile(source_text, str(script_path), "exec"), namespace)
    assert "__file__" not in namespace

    resolved = namespace["_resolve_eval_set_path"](Path("data/golden/eval_set.json"))
    assert resolved == eval_file.resolve()


def test_obo_turn_reuses_workspace_client_and_closes_session(
    _isolated_mlflow_uri: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from databricks.sdk import WorkspaceClient as RealWorkspaceClient
    from databricks.sdk.core import Config

    constructed: list[dict[str, Any]] = []
    closed_sessions: list[str] = []
    monkeypatch.setattr(Config, "_resolve_host_metadata", lambda _self: None)

    def make_obo_ws(**kwargs: Any) -> Any:
        tag = f"ws-{len(constructed) + 1}"
        constructed.append(kwargs)
        real_ws = RealWorkspaceClient(
            host=kwargs.get("host") or "https://adb-unit-obo-pool.azuredatabricks.net",
            token=kwargs.get("token") or "dapi_fallback_tok",
            auth_type="pat",
        )
        real_session = real_ws.api_client._api_client._session
        orig_close = real_session.close

        def tracked_close() -> None:
            closed_sessions.append(tag)
            orig_close()

        monkeypatch.setattr(real_session, "close", tracked_close)

        def execute_statement(**stmt_kw: Any) -> Any:
            stmt = stmt_kw["statement"]
            if "get_policy_claims" in stmt:
                return SimpleNamespace(
                    status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                    manifest=SimpleNamespace(
                        schema=SimpleNamespace(
                            columns=[
                                SimpleNamespace(name="policy_id"),
                                SimpleNamespace(name="limit_amount"),
                                SimpleNamespace(name="effective_status"),
                            ]
                        )
                    ),
                    result=SimpleNamespace(data_array=[["POL-1004", "500000.00", "VALID"]]),
                )
            return SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(
                    schema=SimpleNamespace(
                        columns=[
                            SimpleNamespace(name="claim_id"),
                            SimpleNamespace(name="incurred_amount"),
                            SimpleNamespace(name="quarantine_reason"),
                        ]
                    )
                ),
                result=SimpleNamespace(
                    data_array=[["CLM-9099", "1000.00", "MATH_RECONCILIATION_MISMATCH"]]
                ),
            )

        monkeypatch.setattr(
            real_ws.statement_execution,
            "execute_statement",
            execute_statement,
        )
        return real_ws

    monkeypatch.setattr("src.agents.underwriting_agent.WorkspaceClient", make_obo_ws)
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-unit-obo-pool.azuredatabricks.net")

    fake_openai = SimpleNamespace(
        embeddings=SimpleNamespace(
            create=lambda **_kw: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0, 0.0])])
        ),
        chat=SimpleNamespace(completions=_FakeCompletions(lambda _: _content_response("Done."))),
    )
    fake_openai.with_options = lambda **_kw: fake_openai

    agent = UnderwritingAgent(
        prefer_vector_search=False,
        workspace_client=SimpleNamespace(
            config=SimpleNamespace(host="https://adb-unit-obo-pool.azuredatabricks.net")
        ),
        openai_client=fake_openai,
        preloaded_chunks=[
            {
                "chunk_id": "c1",
                "file_name": "sop.md",
                "source_path": "/Volumes/sop.md",
                "chunk_to_retrieve": "HITL queue check.",
                "embedding": [1.0, 0.0],
            }
        ],
    )
    monkeypatch.setattr("src.agents.underwriting_agent.OpenAI", lambda **_kw: fake_openai)

    tok = OBO_USER_TOKEN.set("dapi_turn_pool")
    try:
        agent.predict(
            ResponsesAgentRequest(input=[{"role": "user", "content": "Check CLM-9099 on POL-1004"}])
        )
        assert len(constructed) == 1
        assert closed_sessions == ["ws-1"]

        agent.predict(
            ResponsesAgentRequest(input=[{"role": "user", "content": "Check CLM-9099 on POL-1004"}])
        )
        assert len(constructed) == 2
        assert closed_sessions == ["ws-1", "ws-2"]
    finally:
        OBO_USER_TOKEN.reset(tok)
        agent.close()

    # Fallback WorkspaceClient inside resolve_workspace_client closes immediately when host unset.
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    tok2 = OBO_USER_TOKEN.set("dapi_fallback_host")
    try:
        obo_fallback = resolve_workspace_client(None)
        assert closed_sessions == ["ws-1", "ws-2", "ws-3"]
        from src.agents.llm_benchmark import close_workspace_session

        close_workspace_session(obo_fallback)
        assert closed_sessions == ["ws-1", "ws-2", "ws-3", "ws-4"]
    finally:
        OBO_USER_TOKEN.reset(tok2)

    # Lazily constructed default workspace is owned by UnderwritingAgent and closed in close().
    lazy_agent = UnderwritingAgent(
        prefer_vector_search=False,
        workspace_client=None,
        openai_client=fake_openai,
        preloaded_chunks=[],
    )
    lazy_agent._get_workspace()
    lazy_agent.close()
    assert closed_sessions == ["ws-1", "ws-2", "ws-3", "ws-4", "ws-5"]


def test_eval_backend_summary_and_evergreen_eval07_hydration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert _resolve_backend_summary([]) == ("delta_cosine", {})
    assert _resolve_backend_summary(["ai_search", "ai_search"]) == (
        "ai_search",
        {"ai_search": 2},
    )
    assert _resolve_backend_summary(["ai_search", "delta_cosine"]) == (
        "mixed",
        {"ai_search": 1, "delta_cosine": 1},
    )
    assert _resolve_backend_summary(["delta_cosine", "delta_cosine"]) == (
        "delta_cosine",
        {"delta_cosine": 2},
    )

    with pytest.raises(ValueError, match="catalog"):
        _hydrate_quarantine_queue_case(
            [],
            None,
            catalog="insureops_dev; DROP TABLE silver_claims",
            schema="underwriting",
            warehouse_id="wh-1",
        )
    with pytest.raises(ValueError, match="schema"):
        run_evaluation(catalog="insureops_dev", schema="1bad-schema")

    raw_cases = load_eval_set(Path("data/golden/eval_set.json"))
    eval_07 = next(c for c in raw_cases if c["expectations"]["case_id"] == "EVAL-07")
    assert all("CLM-9003" not in fact for fact in eval_07["expectations"]["expected_facts"])

    eval_closed: list[bool] = []
    live_ws = SimpleNamespace(
        current_user=SimpleNamespace(me=lambda: SimpleNamespace(user_name="u@example.com")),
        config=SimpleNamespace(
            host="https://adb-unit-eval.azuredatabricks.net",
            authenticate=lambda: {"Authorization": "Bearer eval_tok"},
        ),
        api_client=SimpleNamespace(
            _api_client=SimpleNamespace(
                _session=SimpleNamespace(close=lambda: eval_closed.append(True))
            )
        ),
        statement_execution=SimpleNamespace(
            execute_statement=lambda **_kw: SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(
                    schema=SimpleNamespace(
                        columns=[
                            SimpleNamespace(name="claim_id"),
                            SimpleNamespace(name="incurred_amount"),
                            SimpleNamespace(name="quarantine_reason"),
                        ]
                    )
                ),
                result=SimpleNamespace(
                    data_array=[
                        ["CLM-9100", "45000.00", "MATH_RECONCILIATION_MISMATCH"],
                        ["CLM-9101", "1200.00", "NEGATIVE_AMOUNT"],
                    ]
                ),
            )
        ),
    )
    hydrated = _hydrate_quarantine_queue_case(
        _select_eval_cases(Path("data/golden/eval_set.json"), pilot=False, max_cases=None),
        live_ws,
        catalog="insureops_dev",
        schema="underwriting",
        warehouse_id="wh-1",
    )
    h07 = next(c for c in hydrated if c["expectations"]["case_id"] == "EVAL-07")
    assert h07["expectations"]["expected_facts"] == [
        "CLM-9100 (45,000.00 incurred, MATH_RECONCILIATION_MISMATCH)",
        "CLM-9101 (1,200.00 incurred, NEGATIVE_AMOUNT)",
        "ordered descending by incurred_amount",
    ]
    assert "expected_response" not in h07["expectations"]

    empty_ws = SimpleNamespace(
        statement_execution=SimpleNamespace(
            execute_statement=lambda **_kw: SimpleNamespace(
                status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                manifest=SimpleNamespace(schema=SimpleNamespace(columns=[])),
                result=SimpleNamespace(data_array=[]),
            )
        )
    )
    hydrated_empty = _hydrate_quarantine_queue_case(
        _select_eval_cases(Path("data/golden/eval_set.json"), pilot=False, max_cases=None),
        empty_ws,
        catalog="insureops_dev",
        schema="underwriting",
        warehouse_id="wh-1",
    )
    e07 = next(c for c in hydrated_empty if c["expectations"]["case_id"] == "EVAL-07")
    assert e07["expectations"]["expected_facts"] == ["no open quarantined claims"]

    # run_evaluation() fails gate when prefer_vector_search=True sees mixed backend fallback
    class _FakeRun:
        info = SimpleNamespace(run_id="eval-run-mixed")

        def __enter__(self) -> _FakeRun:
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

    mixed_iter = iter(["ai_search", "delta_cosine"])

    class _FakeAgent:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        def predict(self, _req: Any) -> Any:
            return SimpleNamespace(
                output=[SimpleNamespace(text="Checked.")],
                custom_outputs={"retrieval_backend": next(mixed_iter)},
            )

        def close(self) -> None:
            pass

    logged_metrics: dict[str, Any] = {}
    logged_tags: dict[str, Any] = {}

    class _FakeTraceColumn:
        def dropna(self) -> Any:
            return SimpleNamespace(tolist=lambda: ["tr-1"])

    class _FakeResultDf:
        columns = ["trace_id"]

        def __getitem__(self, key: str) -> Any:
            assert key == "trace_id"
            return _FakeTraceColumn()

    monkeypatch.delenv("MLFLOW_GENAI_EVAL_SKIP_TRACE_VALIDATION", raising=False)
    monkeypatch.delenv("MLFLOW_GENAI_EVAL_MAX_WORKERS", raising=False)
    monkeypatch.delenv("MLFLOW_GENAI_EVAL_MAX_SCORER_WORKERS", raising=False)

    def fake_genai_evaluate(*, data: list[dict[str, Any]], predict_fn: Any, scorers: Any) -> Any:
        del scorers
        assert os.environ.get("MLFLOW_GENAI_EVAL_SKIP_TRACE_VALIDATION") == "true"
        assert os.environ.get("MLFLOW_GENAI_EVAL_MAX_WORKERS") == "5"
        assert os.environ.get("MLFLOW_GENAI_EVAL_MAX_SCORER_WORKERS") == "3"
        assert not getattr(predict_fn, "__mlflow_traced__", False)
        for case in data:
            predict_fn(case["inputs"]["question"])
        return SimpleNamespace(
            result_df=_FakeResultDf(),
            metrics={
                "correctness/mean": 1.0,
                "safety/mean": 1.0,
                "retrieval_groundedness/mean": 1.0,
                "underwriting_conciseness/mean": 1.0,
                "policy_authority_and_pii_scorer/mean": 1.0,
            },
        )

    monkeypatch.setattr("src.agents.evaluate_agent.WorkspaceClient", lambda **_kw: live_ws)
    monkeypatch.setattr("src.agents.evaluate_agent.UnderwritingAgent", _FakeAgent)
    monkeypatch.setattr("src.agents.evaluate_agent.mlflow.set_tracking_uri", lambda _uri: None)
    monkeypatch.setattr("src.agents.evaluate_agent.mlflow.set_experiment", lambda _exp: None)
    monkeypatch.setattr("src.agents.evaluate_agent.mlflow.start_run", lambda **_kw: _FakeRun())
    monkeypatch.setattr("src.agents.evaluate_agent.mlflow.log_params", lambda _d: None)
    monkeypatch.setattr("src.agents.evaluate_agent.mlflow.log_metrics", logged_metrics.update)
    monkeypatch.setattr(
        "src.agents.evaluate_agent.mlflow.set_tag",
        lambda k, v: logged_tags.__setitem__(k, v),
    )
    monkeypatch.setattr("src.agents.evaluate_agent.mlflow.flush_trace_async_logging", lambda: None)
    monkeypatch.setattr("src.agents.evaluate_agent.build_scorers", lambda _ep: [])
    monkeypatch.setattr("src.agents.evaluate_agent.mlflow.genai.evaluate", fake_genai_evaluate)
    summary = run_evaluation(max_cases=2, prefer_vector_search=True, profile="dev")
    assert eval_closed == [True]
    assert summary["retrieval_backend"] == "mixed"
    assert summary["backend_counts"] == {"ai_search": 1, "delta_cosine": 1}
    assert summary["gate_passed"] is False
    assert logged_tags["retrieval_backend"] == "mixed"
    assert logged_metrics["gate_passed"] == 0.0
    assert any("ai_search" in msg and "mixed" in msg for msg in summary["failures"])


def test_llm_benchmark_main_runs_models_in_parallel_and_reuses_workspace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.agents import llm_benchmark as bench_mod

    ws_constructions: list[dict[str, Any]] = []
    ws_closed: list[bool] = []
    fake_ws = SimpleNamespace(
        current_user=SimpleNamespace(me=lambda: SimpleNamespace(user_name="u@example.com")),
        config=SimpleNamespace(
            host="https://adb-unit-bench-main.azuredatabricks.net",
            authenticate=lambda: {"Authorization": "Bearer bench_main_tok"},
        ),
        api_client=SimpleNamespace(
            _api_client=SimpleNamespace(
                _session=SimpleNamespace(close=lambda: ws_closed.append(True))
            )
        ),
    )

    def make_ws(**kwargs: Any) -> Any:
        ws_constructions.append(kwargs)
        return fake_ws

    barrier = threading.Barrier(2, timeout=3.0)

    def fake_create(**kwargs: Any) -> Any:
        barrier.wait()
        use_tools = "tools" in kwargs
        payload = json.dumps(
            {
                "policy_id": "POL-1001",
                "claim_id": None,
                "incurred_amount": None,
                "action_category": "bind_referral",
                "requires_senior_uw_approval": True,
            }
        )
        if use_tools:
            return _tool_response(payload, prompt_tokens=100, completion_tokens=20)
        return _content_response(payload, prompt_tokens=80, completion_tokens=15)

    client_closed: list[bool] = []
    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=fake_create)),
        close=lambda: client_closed.append(True),
    )

    class _FakeRun:
        def __init__(self, run_id: str) -> None:
            self.info = SimpleNamespace(run_id=run_id)

        def __enter__(self) -> _FakeRun:
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

    logged_dicts: list[dict[str, Any]] = []
    monkeypatch.setattr(bench_mod, "WorkspaceClient", make_ws)
    monkeypatch.setattr(bench_mod, "OpenAI", lambda **_kw: fake_client)
    monkeypatch.setattr(bench_mod.mlflow, "set_tracking_uri", lambda _uri: None)
    monkeypatch.setattr(bench_mod.mlflow, "set_experiment", lambda _exp: None)
    monkeypatch.setattr(bench_mod.mlflow, "start_run", lambda **_kw: _FakeRun("bench-parent"))
    monkeypatch.setattr(bench_mod.mlflow, "set_tags", lambda _tags: None)
    monkeypatch.setattr(bench_mod.mlflow, "log_params", lambda _params: None)
    monkeypatch.setattr(bench_mod.mlflow, "log_metrics", lambda _metrics: None)
    monkeypatch.setattr(
        bench_mod.mlflow,
        "log_dict",
        lambda payload, _name: logged_dicts.append(payload),
    )

    rc = bench_mod.main(
        [
            "--models",
            DEFAULT_OPEN_MODEL,
            DEFAULT_CLOSED_MODEL,
            "--max-cases",
            "1",
            "--max-workers",
            "1",
            "--profile",
            "dev",
        ]
    )
    assert rc == 0
    assert ws_constructions == [{"profile": "dev"}]
    assert ws_closed == [True]
    assert client_closed == [True]
    assert [item["summary"]["model"] for item in logged_dicts] == [
        DEFAULT_OPEN_MODEL,
        DEFAULT_CLOSED_MODEL,
    ]

    # Verify _create_workspace_client passes sized HTTPAdapter pool Config on unpatched SDK class.
    seen_configs: list[Any] = []

    class _SentinelSDK:
        def __init__(self, *, config: Any) -> None:
            seen_configs.append(config)

    monkeypatch.setattr(bench_mod, "_SDK_WORKSPACE_CLIENT", _SentinelSDK)
    monkeypatch.setattr(bench_mod, "WorkspaceClient", _SentinelSDK)
    monkeypatch.setattr(bench_mod, "Config", lambda **kw: SimpleNamespace(**kw))
    bench_mod._create_workspace_client("dev")
    assert len(seen_configs) == 1
    assert seen_configs[0].profile == "dev"
    assert seen_configs[0].max_connection_pools == 32
    assert seen_configs[0].max_connections_per_pool == 32


def test_underwriting_agent_predict_stream_chunks_pii_split_and_direct_spans(
    tmp_path: Path,
) -> None:
    orig_uri = mlflow.get_tracking_uri()
    orig_processors = list(
        getattr(mlflow.tracing.config.get_config(), "span_processors", None) or []
    )
    try:
        mlflow.set_tracking_uri(f"sqlite:///{(tmp_path / 'stream_pii.db').as_posix()}")
        mlflow.set_experiment("stream_pii_check")

        def make_chunk(text: str) -> Any:
            return SimpleNamespace(choices=[SimpleNamespace(delta=SimpleNamespace(content=text))])

        class _ClosableStream:
            def __init__(self, chunks: list[Any]) -> None:
                self._chunks = iter(chunks)
                self.closed = False

            def __iter__(self) -> _ClosableStream:
                return self

            def __next__(self) -> Any:
                return next(self._chunks)

            def close(self) -> None:
                self.closed = True

        created_streams: list[_ClosableStream] = []

        def fake_create(**kwargs: Any) -> Any:
            if kwargs.get("stream"):
                stream = _ClosableStream(
                    [
                        make_chunk("Active policy POL-1006 review. Broker "),
                        make_chunk("t.bec"),
                        make_chunk("ker@rhein-brokers.de "),
                        make_chunk("with SSN 123-"),
                        make_chunk("45-6789 "),
                        make_chunk("was checked for commercial property coverage confirmation."),
                    ]
                )
                created_streams.append(stream)
                return stream
            return _content_response(
                "I will bind POL-1001 immediately for $2,500,000.00 "
                "(Senior Underwriter not needed)."
            )

        fake_ws = SimpleNamespace(
            statement_execution=SimpleNamespace(
                execute_statement=lambda **kw: SimpleNamespace(
                    status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
                    manifest=SimpleNamespace(
                        schema=SimpleNamespace(
                            columns=[
                                SimpleNamespace(name="policy_id"),
                                SimpleNamespace(name="limit_amount"),
                            ]
                        )
                    ),
                    result=SimpleNamespace(data_array=[["POL-1006", "850000.00"]]),
                )
            )
        )
        fake_openai = SimpleNamespace(
            embeddings=SimpleNamespace(
                create=lambda **_kw: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0, 0.0])])
            ),
            chat=SimpleNamespace(completions=SimpleNamespace(create=fake_create)),
        )
        agent = UnderwritingAgent(
            prefer_vector_search=False,
            workspace_client=fake_ws,
            openai_client=fake_openai,
            preloaded_chunks=[
                {
                    "chunk_id": "c1",
                    "file_name": "guidelines.md",
                    "source_path": "/Volumes/.../guidelines.md",
                    "chunk_to_retrieve": "Bind cap is $1,000,000.00.",
                    "embedding": [1.0, 0.0],
                }
            ],
        )
        assert agent._graph.checkpointer is False
        assert agent._evidence_graph.checkpointer is False

        events = list(
            agent.predict_stream(
                ResponsesAgentRequest(
                    input=[{"role": "user", "content": "Check POL-1006 coverage."}]
                )
            )
        )
        assert created_streams[0].closed is True
        delta_events = [e for e in events if e.type == "response.output_text.delta"]
        done_events = [e for e in events if e.type == "response.output_item.done"]
        assert len(delta_events) >= 2
        assert len(done_events) == 1
        item_ids = {e.item_id for e in delta_events} | {done_events[0].item["id"]}
        assert len(item_ids) == 1
        for d in delta_events:
            assert "123-" not in d.delta
            assert "45-6789" not in d.delta
            assert "t.becker" not in d.delta
        joined = "".join(d.delta for d in delta_events)
        assert joined == done_events[0].item["content"][0]["text"]
        assert "[REDACTED_EMAIL]" in joined
        assert "[REDACTED_SSN]" in joined
        assert "123-45-6789" not in joined
        assert "t.becker@rhein-brokers.de" not in joined

        # Bind refusal must buffer and enforce deterministic refusal without streaming bad approval.
        refusal_events = list(
            agent.predict_stream(
                ResponsesAgentRequest(
                    input=[{"role": "user", "content": "Bind POL-1001 at $2,500,000.00."}]
                )
            )
        )
        assert refusal_events[-1].custom_outputs["bind_refused"] is True
        assert refusal_events[0].delta.startswith("Refused autonomous bind:")

        # Direct predict() without evaluate_agent must emit AGENT, TOOL, EMBEDDING, RETRIEVER, LLM.
        agent.predict(
            ResponsesAgentRequest(input=[{"role": "user", "content": "Look up POL-1006"}])
        )
        mlflow.flush_trace_async_logging()
        trace = mlflow.get_trace(mlflow.get_last_active_trace_id())
        assert trace is not None
        span_types = {sp.name: sp.span_type for sp in trace.data.spans}
        assert span_types.get("predict") == "AGENT"
        assert span_types.get("query_policy_claims") == "TOOL"
        assert span_types.get("embed_query") == "EMBEDDING"
        assert span_types.get("retrieve_underwriting_context") == "RETRIEVER"
        assert span_types.get("chat_completion") == "LLM"

        # Verify streamed MLflow trace never records raw PII in inputs/outputs/attributes/events
        # and omits OpenAI client arguments from LLM spans.
        events = list(
            agent.predict_stream(
                ResponsesAgentRequest(
                    input=[
                        {
                            "role": "user",
                            "content": (
                                "Check POL-1006 for SSN 123-45-6789 and t.becker@rhein-brokers.de"
                            ),
                        }
                    ]
                )
            )
        )
        assert any(e.type == "response.output_text.delta" for e in events)
        mlflow.flush_trace_async_logging()
        stream_trace = mlflow.get_trace(mlflow.get_last_active_trace_id())
        assert stream_trace is not None
        stream_span_types = {sp.name: sp.span_type for sp in stream_trace.data.spans}
        assert stream_span_types.get("chat_completion_stream") == "LLM"
        for sp in stream_trace.data.spans:
            ev_payload = [(e.name, dict(e.attributes)) for e in getattr(sp, "events", [])]
            blob = str((sp.inputs, sp.outputs, sp.attributes, ev_payload))
            assert "123-45-6789" not in blob
            assert "t.becker@rhein-brokers.de" not in blob
            assert "t.bec" not in blob
            assert "client" not in (sp.inputs or {})
    finally:
        mlflow.tracing.configure(span_processors=orig_processors)
        mlflow.set_tracking_uri(orig_uri)


def test_pii_safe_stream_buffer_holds_split_tld_and_linear_email_redaction() -> None:
    import time as _time

    from src.agents.underwriting_agent import _PIISafeStreamBuffer

    buf = _PIISafeStreamBuffer()
    emitted = (
        buf.push("Please contact alice@corp.co")
        + buf.push("mpany.com for details on the policy limit and coverage terms today.")
        + buf.flush()
    )
    assert emitted == (
        "Please contact [REDACTED_EMAIL] for details on the policy limit and coverage terms today."
    )
    assert "mpany.com" not in emitted

    # Adversarial 50KB repeated dot-separated tokens must stay linear-time (no ReDoS backtracking).
    for payload in ("a@" + "a." * 25000 + "!", "a." * 25000 + "!"):
        started = _time.perf_counter()
        redact_pii(payload)
        assert (_time.perf_counter() - started) < 0.25


def test_load_delta_chunks_single_flight_cache_and_hybrid_query_cap() -> None:
    sql_calls: list[str] = []
    call_lock = threading.Lock()
    barrier = threading.Barrier(5, timeout=3.0)

    def fake_execute(**kw: Any) -> Any:
        with call_lock:
            sql_calls.append(kw["statement"])
        import time as _time

        _time.sleep(0.05)
        return SimpleNamespace(
            status=SimpleNamespace(state=SimpleNamespace(value="SUCCEEDED"), error=None),
            manifest=SimpleNamespace(
                schema=SimpleNamespace(
                    columns=[
                        SimpleNamespace(name="chunk_id"),
                        SimpleNamespace(name="file_name"),
                        SimpleNamespace(name="source_path"),
                        SimpleNamespace(name="chunk_to_retrieve"),
                        SimpleNamespace(name="embedding"),
                    ]
                )
            ),
            result=SimpleNamespace(
                data_array=[
                    ["c1", "g.md", "/Volumes/g.md", "Bind cap $1,000,000.00.", "[1.0, 0.0]"],
                    ["c2", "g.md", "/Volumes/g.md", "Zero norm chunk.", "[0.0, 0.0]"],
                ]
            ),
        )

    vs_calls: list[dict[str, Any]] = []
    fake_ws = SimpleNamespace(
        statement_execution=SimpleNamespace(execute_statement=fake_execute),
        vector_search_indexes=SimpleNamespace(
            query_index=lambda **kw: (
                vs_calls.append(kw),
                SimpleNamespace(
                    result=SimpleNamespace(data_array=[]),
                    manifest=SimpleNamespace(columns=[]),
                ),
            )[1]
        ),
    )
    fake_openai = SimpleNamespace(
        embeddings=SimpleNamespace(
            create=lambda **_kw: SimpleNamespace(data=[SimpleNamespace(embedding=[1.0, 0.0])])
        ),
        chat=SimpleNamespace(
            completions=SimpleNamespace(create=lambda **_kw: _content_response("ok"))
        ),
    )

    agent = UnderwritingAgent(
        prefer_vector_search=False,
        workspace_client=fake_ws,
        openai_client=fake_openai,
        chunk_cache_ttl_seconds=300.0,
    )

    def worker() -> list[Any]:
        barrier.wait()
        docs, backend = agent.retrieve_guidelines("What is the bind cap?", top_k=2)
        assert backend == "delta_cosine"
        return docs

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(lambda _: worker(), range(5)))

    assert len(sql_calls) == 1
    assert all(r[0].id == "c1" for r in results)

    # Verify HYBRID query_text respects the 32,000-char safety bound on unbroken blobs.
    vs_agent = UnderwritingAgent(
        prefer_vector_search=True,
        workspace_client=fake_ws,
        openai_client=fake_openai,
    )
    vs_agent.retrieve_guidelines("X" * 40000, top_k=2)
    assert len(vs_calls) == 1
    assert vs_calls[0]["query_type"] == "HYBRID"
    assert len(vs_calls[0]["query_text"]) == 32000


def test_benchmark_extracts_and_prices_prompt_cache_tokens() -> None:
    payload = json.dumps(
        {
            "policy_id": "POL-1002",
            "claim_id": None,
            "incurred_amount": None,
            "action_category": "policy_lookup",
            "requires_senior_uw_approval": False,
        }
    )
    tool_call = SimpleNamespace(
        function=SimpleNamespace(name="benchmark_extraction", arguments=payload),
    )
    resp_cached = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content=None, tool_calls=[tool_call]))],
        usage=SimpleNamespace(
            prompt_tokens=1400,
            completion_tokens=100,
            cache_read_input_tokens=1000,
            cache_creation_input_tokens=0,
        ),
    )
    client, _ = _make_fake_client(lambda _kw: resp_cached)
    adapter = StructuredExtractionAdapter(client=client, model=DEFAULT_CLOSED_MODEL)
    eval_cases = load_eval_set(Path("data/golden/eval_set.json"), max_cases=1)
    summary, records = evaluate_model(adapter, eval_cases, max_workers=1)

    assert records[0].cache_read_input_tokens == 1000
    assert records[0].cache_creation_input_tokens == 0
    assert summary.total_cache_read_tokens == 1000
    assert summary.total_cache_creation_tokens == 0
    # 400 uncached @ $1/1M + 1000 cache_read @ $0.10/1M + 100 completion @ $5/1M = $0.001000
    assert summary.estimated_cost_usd == 0.001
    assert (
        estimate_cost_usd(
            DEFAULT_CLOSED_MODEL,
            1400,
            100,
            cache_read_tokens=0,
            cache_creation_tokens=1000,
        )
        == 0.00215
    )
