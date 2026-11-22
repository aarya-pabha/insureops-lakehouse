"""Offline unit and contract tests for Milestone 6 governance, Metric Views, BI, and Genie."""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from scripts import deploy_genie
from scripts.deploy_sql import render_sql_template, split_sql_statements

_REPO_ROOT = Path(__file__).resolve().parents[1]
_ABAC_SQL = _REPO_ROOT / "src" / "setup" / "sql" / "02_uc_abac_governance.sql"
_METRIC_VIEW_SQL = _REPO_ROOT / "src" / "setup" / "sql" / "03_metric_views.sql"
_DASHBOARD_JSON = _REPO_ROOT / "src" / "bi" / "underwriting_dashboard.lvdash.json"
_DASHBOARD_YML = _REPO_ROOT / "resources" / "underwriting_dashboard.dashboard.yml"
_DATABRICKS_YML = _REPO_ROOT / "databricks.yml"
_GENIE_TEMPLATE = _REPO_ROOT / "src" / "bi" / "genie_space_template.json"
_GENIE_EVAL = _REPO_ROOT / "data" / "golden" / "genie_eval_questions.json"


def _assert_no_hardcoded_env(text: str, path_label: str) -> None:
    non_comments = "\n".join(
        line for line in text.splitlines() if not line.lstrip().startswith("--")
    )
    assert "insureops_dev" not in non_comments, f"Found hardcoded insureops_dev in {path_label}"
    assert "insureops.underwriting" not in non_comments, (
        f"Found hardcoded insureops.underwriting in {path_label}"
    )


def test_abac_governance_sql_contract() -> None:
    """Verify ABAC UDFs, NULL guards, governed tags, and EXCEPT syntax."""
    raw = _ABAC_SQL.read_text(encoding="utf-8")
    _assert_no_hardcoded_env(raw, str(_ABAC_SQL))

    rendered = render_sql_template(
        raw,
        {
            "catalog": "insureops_test",
            "schema": "uw",
            "admin_principal": "admin@example.com",
        },
    )
    stmts = split_sql_statements(rendered)
    assert len(stmts) >= 12
    assert "is_member(" not in rendered.lower()
    assert "TO `account users` EXCEPT `admin@example.com`" in rendered
    assert "EXCEPT (" not in rendered
    assert "WHEN val IS NULL THEN NULL" in rendered
    assert "region_val IS NOT NULL AND region_val LIKE 'EU-%'" in rendered

    for expected_tag in (
        "insureops_test.uw.silver_policy_submissions",
        "insureops_test.uw.silver_policy_history",
        "insureops_test.uw.silver_claims",
        "insureops_test.uw.gold_underwriting_summary",
    ):
        assert expected_tag in rendered
    assert "ALTER COLUMN insured_ssn SET TAGS ('pii_scope' = '')" in rendered
    assert "ALTER COLUMN broker_email SET TAGS ('pii_scope' = '')" in rendered
    assert "has_tag('pii_scope')" in rendered
    assert "has_tag('region_scope')" in rendered

    gold_sql = (_REPO_ROOT / "src" / "jobs" / "sql" / "03_build_gold_summary.sql").read_text(
        encoding="utf-8"
    )
    assert "CREATE TABLE IF NOT EXISTS gold_underwriting_summary" in gold_sql
    assert "INSERT OVERWRITE gold_underwriting_summary" in gold_sql
    assert "CREATE OR REPLACE TABLE gold_underwriting_summary" not in gold_sql


def test_metric_view_sql_and_yaml_contract() -> None:
    """Verify YAML 1.1 metric view rendering, dimensions, MEASURE() ratios, and windowing."""
    raw = _METRIC_VIEW_SQL.read_text(encoding="utf-8")
    _assert_no_hardcoded_env(raw, str(_METRIC_VIEW_SQL))

    rendered = render_sql_template(raw, {"catalog": "insureops_test", "schema": "uw"})
    stmts = split_sql_statements(rendered)
    assert len(stmts) == 4
    assert stmts[0].endswith("USE CATALOG insureops_test")
    assert stmts[1] == "USE SCHEMA uw"
    assert "CREATE OR REPLACE VIEW insureops_test.uw.mv_underwriting_kpis" in stmts[2]
    assert (
        "GRANT SELECT ON VIEW insureops_test.uw.mv_underwriting_kpis TO `account users`" in stmts[3]
    )

    yaml_match = re.search(r"AS \$\$\n(.*?)\n\$\$", stmts[2], re.DOTALL)
    assert yaml_match is not None
    spec = yaml.safe_load(yaml_match.group(1))
    assert spec["version"] == 1.1
    assert spec["source"] == "insureops_test.uw.gold_underwriting_summary"
    assert "currency_code: USD" not in yaml_match.group(1)

    dim_names = {d["name"] for d in spec["dimensions"]}
    assert dim_names == {"region", "policy_year", "coverage_line", "policy_status", "currency"}

    measures_by_name = {m["name"]: m for m in spec["measures"]}
    assert set(measures_by_name) == {
        "incurred_loss_sum",
        "written_premium_sum",
        "total_tiv_sum",
        "policy_count",
        "portfolio_loss_ratio",
        "cumulative_incurred",
    }
    assert (
        measures_by_name["portfolio_loss_ratio"]["expr"]
        == "MEASURE(incurred_loss_sum) / NULLIF(MEASURE(written_premium_sum), 0)"
    )
    assert measures_by_name["cumulative_incurred"]["window"] == [
        {"order": "policy_year", "range": "cumulative"}
    ]


def test_lakeview_dashboard_portability_and_filters() -> None:
    """Verify Lakeview JSON uses bare tables, no catalog/schema keys, and expected filters."""
    raw = _DASHBOARD_JSON.read_text(encoding="utf-8")
    _assert_no_hardcoded_env(raw, str(_DASHBOARD_JSON))
    dash = json.loads(raw)

    datasets = {ds["displayName"]: ds for ds in dash["datasets"]}
    assert set(datasets) == {"ds_kpis", "ds_quarantine"}
    for ds_name, ds in datasets.items():
        assert "catalog" not in ds, f"catalog must be stripped from {ds_name}"
        assert "schema" not in ds, f"schema must be stripped from {ds_name}"

    kpis_sql = "".join(datasets["ds_kpis"]["queryLines"])
    quarantine_sql = "".join(datasets["ds_quarantine"]["queryLines"])
    assert "FROM mv_underwriting_kpis" in kpis_sql
    assert "FROM v_effective_claims" in quarantine_sql
    assert not kpis_sql.rstrip().endswith(";")

    calc_by_name = {c["displayName"]: c for c in datasets["ds_kpis"].get("columns", [])}
    assert "portfolio_loss_ratio" in calc_by_name
    assert (
        calc_by_name["portfolio_loss_ratio"]["expression"]
        == "try_divide(SUM(incurred_loss), SUM(written_premium))"
    )

    pages_by_type = {p["pageType"]: p for p in dash["pages"]}
    assert len(pages_by_type["PAGE_TYPE_CANVAS"]["layout"]) == 7

    filters_by_name = {
        item["widget"]["name"]: item["widget"]
        for item in pages_by_type["PAGE_TYPE_GLOBAL_FILTERS"]["layout"]
    }
    assert set(filters_by_name) == {"region", "policy-year", "coverage-line", "currency"}

    kpis_id = datasets["ds_kpis"]["name"]
    quarantine_id = datasets["ds_quarantine"]["name"]
    region_datasets = {q["query"]["datasetName"] for q in filters_by_name["region"]["queries"]}
    assert region_datasets == {kpis_id, quarantine_id}
    for single_ds_filter in ("policy-year", "coverage-line", "currency"):
        bound = {q["query"]["datasetName"] for q in filters_by_name[single_ds_filter]["queries"]}
        assert bound == {kpis_id}

    dash_yml = yaml.safe_load(_DASHBOARD_YML.read_text(encoding="utf-8"))
    dash_res = dash_yml["resources"]["dashboards"]["underwriting_executive_dashboard"]
    assert "[${bundle.target}]" not in dash_res["display_name"]
    assert dash_res["warehouse_id"] == "${var.warehouse_id}"
    assert dash_res["dataset_catalog"] == "${var.catalog}"
    assert dash_res["dataset_schema"] == "${var.schema}"

    bundle_yml = yaml.safe_load(_DATABRICKS_YML.read_text(encoding="utf-8"))
    assert "resources/underwriting_dashboard.dashboard.yml" in bundle_yml["include"]


def test_genie_template_and_eval_questions_contracts() -> None:
    """Verify Genie v2 template and <= 20 golden questions render cleanly without env leaks."""
    tpl_raw = _GENIE_TEMPLATE.read_text(encoding="utf-8")
    _assert_no_hardcoded_env(tpl_raw, str(_GENIE_TEMPLATE))

    title, description, serialized = deploy_genie.render_genie_template(
        _GENIE_TEMPLATE, "insureops_test", "uw"
    )
    assert title == "InsureOps Underwriting & Claims Genie"
    assert description
    space = json.loads(serialized)
    assert space["version"] == 2
    tables = [t["identifier"] for t in space["data_sources"]["tables"]]
    assert tables == [
        "insureops_test.uw.mv_underwriting_kpis",
        "insureops_test.uw.v_effective_claims",
    ]

    eval_raw = _GENIE_EVAL.read_text(encoding="utf-8")
    _assert_no_hardcoded_env(eval_raw, str(_GENIE_EVAL))
    questions = json.loads(eval_raw)
    assert 1 <= len(questions) <= 20
    ids = [q["id"] for q in questions]
    assert len(ids) == len(set(ids))
    for q in questions:
        rendered_sql = render_sql_template(
            q["expected_sql"], {"catalog": "insureops_test", "schema": "uw"}
        )
        assert "${" not in rendered_sql
        assert "insureops_test.uw." in rendered_sql


@pytest.mark.parametrize(
    ("mutator", "err_match"),
    [
        (lambda s: s.__setitem__("version", 1), "version must be 2"),
        (
            lambda s: s["config"]["sample_questions"].reverse(),
            "sample_questions must be sorted ascending by id",
        ),
        (
            lambda s: s["config"]["sample_questions"][0].__setitem__("id", "not-hex"),
            "Invalid 32-char lowercase hex id",
        ),
        (
            lambda s: s["data_sources"]["tables"][0].__setitem__(
                "identifier", "insureops_dev.underwriting.mv_underwriting_kpis"
            ),
            "Hardcoded environment reference",
        ),
        (
            lambda s: s["data_sources"]["tables"].reverse(),
            "data_sources.tables must be sorted by identifier",
        ),
        (
            lambda s: s["data_sources"]["tables"][0]["column_configs"].reverse(),
            "column_configs.*must be sorted by column_name",
        ),
        (
            lambda s: s["instructions"]["text_instructions"].append(
                {"id": "f" * 32, "content": ["extra"]}
            ),
            "at most 1 item",
        ),
    ],
)
def test_validate_serialized_space_v2_rejects_invalid(
    mutator: Any,
    err_match: str,
) -> None:
    """Verify validate_serialized_space_v2 enforces version, sorting, hex IDs, and isolation."""
    base = json.loads(_GENIE_TEMPLATE.read_text(encoding="utf-8"))["serialized_space"]
    mutated = copy.deepcopy(base)
    mutator(mutated)
    with pytest.raises(ValueError, match=err_match):
        deploy_genie.validate_serialized_space_v2(mutated)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, None),
        ("", None),
        ("  ", None),
        ("0E-16", "0.0000"),
        ("0.00", "0.0000"),
        (0, "0.0000"),
        ("0.22718214428", "0.2272"),
        ("  EU-DE  ", "eu-de"),
        (True, "true"),
    ],
)
def test_canonicalize_cell(raw: Any, expected: str | None) -> None:
    """Verify scale-, whitespace-, and case-normalized cell canonicalization."""
    assert deploy_genie.canonicalize_cell(raw) == expected


@pytest.mark.parametrize(
    ("expected_rows", "actual_rows", "should_match"),
    [
        ([], [], True),
        ([["EU-DE", "0.50"]], [["0.5000", "eu-de"]], True),
        (
            [["EU-DE", "0E-16"], ["US-NY", "0.2272"]],
            [["US-NY", "0.22718"], ["EU-DE", "0.00"]],
            True,
        ),
        ([["CLM-9004", "30000.00"]], [["CLM-9004", "POL-1002", "30000"]], True),
        ([["EU-DE", "0.50"]], [["EU-DE", "0.49"]], False),
        ([["EU-DE", "0.50"]], [["EU-DE", "0.50"], ["US-NY", "0.20"]], False),
    ],
)
def test_compare_result_sets(
    expected_rows: list[list[Any]],
    actual_rows: list[list[Any]],
    should_match: bool,
) -> None:
    """Verify canonical multiset matching across column order, decimals, and extra columns."""
    assert deploy_genie.compare_result_sets(expected_rows, actual_rows) is should_match


def test_evaluate_genie_space_and_ephemeral_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify mocked Genie eval pass/fail gates and guaranteed ephemeral trash_space cleanup."""
    eval_file = tmp_path / "eval.json"
    eval_file.write_text(
        json.dumps(
            [
                {
                    "id": "Q1",
                    "question": "q1",
                    "expected_sql": "SELECT 1 FROM ${catalog}.${schema}.mv_underwriting_kpis",
                },
                {
                    "id": "Q2",
                    "question": "q2",
                    "expected_sql": "SELECT 2 FROM ${catalog}.${schema}.v_effective_claims",
                },
            ]
        ),
        encoding="utf-8",
    )

    executed_sqls: list[str] = []

    def fake_execute(
        _ws: Any,
        _wh: str,
        sql: str,
        **_kwargs: Any,
    ) -> tuple[list[str], list[list[Any]]]:
        executed_sqls.append(sql)
        if "SELECT 1" in sql:
            return ["c"], [["1"]]
        if "SELECT 2" in sql:
            return ["c"], [["2"]]
        return ["c"], [["wrong"]]

    class _FakeGenie:
        def __init__(
            self,
            responses: dict[str, str],
            *,
            inline_rows: dict[str, list[list[Any]]] | None = None,
            fail_eval: bool = False,
        ) -> None:
            self._responses = responses
            self._inline_rows = inline_rows
            self._fail_eval = fail_eval
            self._seq = 0
            self.trashed: list[str] = []
            self.deleted_conversations: list[tuple[str, str]] = []

        def create_space(self, **_kwargs: Any) -> SimpleNamespace:
            return SimpleNamespace(space_id="temp_space_123")

        def start_conversation_and_wait(self, *, space_id: str, content: str) -> SimpleNamespace:
            assert space_id
            if self._fail_eval:
                raise RuntimeError("boom")
            self._seq += 1
            cid = f"conv_{self._seq}"
            sql = self._responses[content]
            return SimpleNamespace(
                conversation_id=cid,
                message_id=f"msg_{self._seq}",
                attachments=[
                    SimpleNamespace(
                        attachment_id=content,
                        query=SimpleNamespace(query=sql),
                    )
                ],
            )

        def get_message_attachment_query_result(
            self,
            *,
            space_id: str,
            conversation_id: str,
            message_id: str,
            attachment_id: str,
        ) -> SimpleNamespace:
            assert space_id and conversation_id and message_id
            if self._inline_rows is None or attachment_id not in self._inline_rows:
                return SimpleNamespace(statement_response=None)
            return SimpleNamespace(
                statement_response=SimpleNamespace(
                    status=SimpleNamespace(state="SUCCEEDED"),
                    result=SimpleNamespace(
                        data_array=self._inline_rows[attachment_id],
                        next_chunk_index=None,
                    ),
                )
            )

        def delete_conversation(self, *, space_id: str, conversation_id: str) -> None:
            self.deleted_conversations.append((space_id, conversation_id))

        def trash_space(self, space_id: str) -> None:
            self.trashed.append(space_id)

    monkeypatch.setattr(deploy_genie, "execute_sql_statement", fake_execute)

    # 1. Both pass via inline attachment results (zero duplicate SQL runs, conv cleanup) -> exit 0
    genie_pass = _FakeGenie(
        {
            "q1": "SELECT 1 AS g FROM insureops_test.uw.mv_underwriting_kpis",
            "q2": "SELECT 2 AS g FROM insureops_test.uw.v_effective_claims",
        },
        inline_rows={"q1": [["1"]], "q2": [["2"]]},
    )
    monkeypatch.setattr(
        deploy_genie,
        "WorkspaceClient",
        lambda **_kw: SimpleNamespace(genie=genie_pass),
    )
    assert (
        deploy_genie.main(
            [
                "--ephemeral",
                "--eval-file",
                str(eval_file),
                "--catalog",
                "insureops_test",
                "--schema",
                "uw",
                "--min-accuracy",
                "0.85",
            ]
        )
        == 0
    )
    assert genie_pass.trashed == ["temp_space_123"]
    assert len(genie_pass.deleted_conversations) == 2
    assert len(executed_sqls) == 2  # expected_sql only; no duplicate genie_sql execution

    # 2. Fallback to execute_sql_statement when inline attachment absent; 1/2 pass -> exit 1
    executed_sqls.clear()
    genie_half = _FakeGenie(
        {
            "q1": "SELECT 1 FROM insureops_test.uw.mv_underwriting_kpis",
            "q2": "SELECT 999 FROM insureops_test.uw.v_effective_claims",
        }
    )
    monkeypatch.setattr(
        deploy_genie,
        "WorkspaceClient",
        lambda **_kw: SimpleNamespace(genie=genie_half),
    )
    assert (
        deploy_genie.main(
            [
                "--space-id",
                "existing_space",
                "--eval-file",
                str(eval_file),
                "--catalog",
                "insureops_test",
                "--schema",
                "uw",
                "--min-accuracy",
                "0.85",
            ]
        )
        == 1
    )
    assert len(executed_sqls) == 4  # 2 expected_sql + 2 fallback genie_sql
    assert len(genie_half.deleted_conversations) == 2

    # 3a. Per-question Genie API exception fails the case and still cleans up ephemeral space
    genie_boom = _FakeGenie({}, fail_eval=True)
    monkeypatch.setattr(
        deploy_genie,
        "WorkspaceClient",
        lambda **_kw: SimpleNamespace(genie=genie_boom),
    )
    assert (
        deploy_genie.main(
            [
                "--ephemeral",
                "--eval-file",
                str(eval_file),
                "--catalog",
                "insureops_test",
                "--schema",
                "uw",
            ]
        )
        == 1
    )
    assert genie_boom.trashed == ["temp_space_123"]

    # 3b. Unhandled exception inside evaluation still cleans up ephemeral space in finally
    genie_crash = _FakeGenie({})
    monkeypatch.setattr(
        deploy_genie,
        "WorkspaceClient",
        lambda **_kw: SimpleNamespace(genie=genie_crash),
    )

    def _boom_exec(*_args: Any, **_kwargs: Any) -> tuple[list[str], list[list[Any]]]:
        raise RuntimeError("boom")

    monkeypatch.setattr(deploy_genie, "execute_sql_statement", _boom_exec)
    with pytest.raises(RuntimeError, match="boom"):
        deploy_genie.main(
            [
                "--ephemeral",
                "--eval-file",
                str(eval_file),
                "--catalog",
                "insureops_test",
                "--schema",
                "uw",
            ]
        )
    assert genie_crash.trashed == ["temp_space_123"]


def test_render_genie_template_handles_english_apostrophes(tmp_path: Path) -> None:
    """Verify ${catalog}/${schema} substitution works even when prose contains apostrophes."""
    tpl_path = tmp_path / "genie_apostrophes.json"
    tpl_path.write_text(
        json.dumps(
            {
                "title": "InsureOps Genie",
                "description": "Use policy's native currency; don't skip ${catalog}.${schema}.",
                "serialized_space": {
                    "version": 2,
                    "data_sources": {
                        "tables": [{"identifier": "${catalog}.${schema}.v_effective_claims"}]
                    },
                    "instructions": {
                        "text_instructions": [
                            {
                                "id": "a" * 32,
                                "content": [
                                    "Use policy's native currency; don't mix "
                                    "${catalog}.${schema}.v_effective_claims."
                                ],
                            }
                        ]
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    title, description, serialized = deploy_genie.render_genie_template(
        tpl_path, "insureops_test", "uw"
    )
    assert title == "InsureOps Genie"
    assert "insureops_test.uw" in description
    assert "insureops_test.uw.v_effective_claims" in serialized
    assert "${catalog}" not in serialized and "${schema}" not in serialized
