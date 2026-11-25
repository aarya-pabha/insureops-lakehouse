"""Unit tests for Milestone 1 operator scripts and seeded sample fixtures."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from databricks.sdk.service.sql import StatementState


def _make_statement_response(
    state: StatementState,
    *,
    statement_id: str = "stmt-1",
    data_array: list[list[str | None]] | None = None,
    error_message: str | None = None,
) -> SimpleNamespace:
    """Build a lightweight fake Databricks StatementResponse object."""
    error = SimpleNamespace(message=error_message) if error_message is not None else None
    status = SimpleNamespace(state=state, error=error)
    result = SimpleNamespace(data_array=data_array) if data_array is not None else None
    return SimpleNamespace(statement_id=statement_id, status=status, result=result)


def test_deploy_sql_render_preserves_dollar_quotes_and_bind_params() -> None:
    """Substitute ${var} without altering $$, literal dollars, or :bind vars."""
    from scripts.deploy_sql import render_sql_template

    template = (
        "CREATE FUNCTION ${catalog}.${schema}.limit_note() RETURNS STRING "
        "AS $$ SELECT 'Authority $1,000,000.00' || :policy_id $$;"
    )
    rendered = render_sql_template(
        template,
        {"catalog": "insureops_dev", "schema": "underwriting"},
    )
    assert rendered == (
        "CREATE FUNCTION insureops_dev.underwriting.limit_note() RETURNS STRING "
        "AS $$ SELECT 'Authority $1,000,000.00' || :policy_id $$;"
    )


def test_deploy_sql_render_rejects_missing_unsafe_or_malformed_placeholders() -> None:
    """Fail fast on unknown ${vars}, injection characters, or broken ${ syntax."""
    from scripts.deploy_sql import render_sql_template

    with pytest.raises(ValueError, match="admin_principal"):
        render_sql_template(
            "USE CATALOG ${catalog}; GRANT TO `${admin_principal}`;", {"catalog": "dev"}
        )

    commented = render_sql_template(
        "-- Example syntax: ${unclosed ${bad-var}\n"
        "/* block ${missing_var} */\n"
        "USE CATALOG ${catalog};",
        {"catalog": "insureops_dev"},
    )
    assert "-- Example syntax: ${unclosed ${bad-var}" in commented
    assert "USE CATALOG insureops_dev;" in commented

    with pytest.raises(ValueError, match="catalog"):
        render_sql_template("USE CATALOG ${catalog};", {"catalog": "dev; DROP TABLE t"})

    with pytest.raises(ValueError, match="admin_principal"):
        render_sql_template(
            "SET X = '${admin_principal}';",
            {"admin_principal": "user'; DROP TABLE t"},
        )

    assert (
        render_sql_template(
            "CREATE POLICY p TO `account users` EXCEPT `${admin_principal}`;",
            {"admin_principal": "admin@example.com"},
        )
        == "CREATE POLICY p TO `account users` EXCEPT `admin@example.com`;"
    )

    with pytest.raises(ValueError, match="placeholder"):
        render_sql_template("SELECT '${bad-var}';", {"catalog": "dev"})

    with pytest.raises(ValueError, match="placeholder"):
        render_sql_template("SELECT '${unclosed';", {"catalog": "dev"})


def test_deploy_sql_split_sql_statements_respects_quotes_comments_and_dollar_blocks() -> None:
    """Split only on top-level semicolons and skip comment-only fragments."""
    from scripts.deploy_sql import split_sql_statements

    sql = """
    -- leading comment with ; inside
    USE CATALOG insureops_dev;
    /* block comment ; ignored */
    SELECT 'it''s;ok', 'slash\\';still_in_string', `weird``;ident`, '$100 $a';
    CREATE TABLE insureops_dev.underwriting.t (id INT)
    TBLPROPERTIES ("note" = "a;b", "q" = "x\\";y", "dd" = "p"";q");
    -- intermediate comment-only fragment
    ;
    CREATE FUNCTION insureops_dev.underwriting.mask_ssn(s STRING)
    RETURNS STRING
    AS $$
      SELECT CASE WHEN s IS NULL THEN NULL ELSE CONCAT('***;', RIGHT(s, 4)) END;
    $$;
    CREATE FUNCTION insureops_dev.underwriting.tagged_fn()
    RETURNS INT
    AS $body$
      SELECT 1;
    $body$;
    -- trailing comment;
    """
    statements = split_sql_statements(sql)
    assert len(statements) == 5
    assert "USE CATALOG insureops_dev" in statements[0]
    assert "SELECT 'it''s;ok'" in statements[1]
    assert 'TBLPROPERTIES ("note" = "a;b", "q" = "x\\";y", "dd" = "p"";q")' in statements[2]
    assert "intermediate comment-only" not in statements[3]
    assert "AS $$" in statements[3]
    assert "$body$" in statements[4]


@pytest.mark.parametrize(
    "broken_sql",
    [
        "SELECT 1; AS $$ unclosed dollar block",
        "SELECT 'unterminated string;",
        "SELECT `unterminated ident;",
        "SELECT 1; /* unterminated block comment",
    ],
)
def test_deploy_sql_split_sql_statements_rejects_unterminated_delimiters(broken_sql: str) -> None:
    """Raise ValueError instead of silently truncating unclosed delimiters."""
    from scripts.deploy_sql import split_sql_statements

    with pytest.raises(ValueError):
        split_sql_statements(broken_sql)


def test_deploy_sql_execute_sql_polls_and_handles_ddl_empty_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Poll PENDING -> RUNNING -> SUCCEEDED and handle DDL responses without result data."""
    from scripts.deploy_sql import execute_sql

    monkeypatch.setattr("scripts.deploy_sql.time.sleep", lambda _: None)
    client = MagicMock()
    client.statement_execution.execute_statement.return_value = _make_statement_response(
        StatementState.PENDING,
        statement_id="stmt-101",
    )
    client.statement_execution.get_statement.side_effect = [
        _make_statement_response(StatementState.RUNNING, statement_id="stmt-101"),
        _make_statement_response(
            StatementState.SUCCEEDED, statement_id="stmt-101", data_array=None
        ),
    ]

    rows = execute_sql(client, "wh-1", "CREATE SCHEMA IF NOT EXISTS insureops_dev.underwriting")
    assert rows == []
    assert client.statement_execution.get_statement.call_count == 2


def test_deploy_sql_execute_sql_raises_on_failure_and_cancels_on_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Surface remote SQL failures and cancel timed-out warehouse executions."""
    from scripts.deploy_sql import execute_sql

    client = MagicMock()
    client.statement_execution.execute_statement.return_value = _make_statement_response(
        StatementState.FAILED,
        statement_id="stmt-fail",
        error_message="Insufficient privileges",
    )
    with pytest.raises(RuntimeError, match="Insufficient privileges"):
        execute_sql(client, "wh-1", "CREATE TAG pii")

    ticks = iter([0.0, 0.5, 2.0, 10.0, 20.0])
    monkeypatch.setattr("scripts.deploy_sql.time.monotonic", lambda: next(ticks))
    monkeypatch.setattr("scripts.deploy_sql.time.sleep", lambda _: None)
    client.statement_execution.execute_statement.return_value = _make_statement_response(
        StatementState.PENDING,
        statement_id="stmt-timeout",
    )
    client.statement_execution.get_statement.return_value = _make_statement_response(
        StatementState.RUNNING,
        statement_id="stmt-timeout",
    )
    with pytest.raises(TimeoutError):
        execute_sql(client, "wh-1", "SELECT 1", timeout_seconds=1)
    assert client.statement_execution.execute_statement.call_args.kwargs["wait_timeout"] == "0s"
    client.statement_execution.cancel_execution.assert_called_once_with("stmt-timeout")

    client.statement_execution.execute_statement.return_value = _make_statement_response(
        StatementState.SUCCEEDED,
        statement_id="stmt-fast",
        data_array=[["1"]],
    )
    assert execute_sql(client, "wh-1", "SELECT 1", timeout_seconds=10) == [["1"]]
    assert client.statement_execution.execute_statement.call_args.kwargs["wait_timeout"] == "10s"

    assert execute_sql(client, "wh-1", "SELECT 1", timeout_seconds=180) == [["1"]]
    assert client.statement_execution.execute_statement.call_args.kwargs["wait_timeout"] == "50s"


def test_deploy_sql_execute_sql_paginates_result_chunks() -> None:
    """Fetch multi-chunk inline JSON results when next_chunk_index is populated."""
    from scripts.deploy_sql import execute_sql

    client = MagicMock()
    client.statement_execution.execute_statement.return_value = SimpleNamespace(
        statement_id="stmt-chunked",
        status=SimpleNamespace(state=StatementState.SUCCEEDED, error=None),
        manifest=None,
        result=SimpleNamespace(data_array=[["r1"]], next_chunk_index=1),
    )
    client.statement_execution.get_statement_result_chunk_n.side_effect = [
        SimpleNamespace(data_array=[["r2"]], next_chunk_index=2),
        SimpleNamespace(data_array=[["r3"]], next_chunk_index=None),
    ]
    rows = execute_sql(client, "wh-1", "SELECT id FROM t")
    assert rows == [["r1"], ["r2"], ["r3"]]
    assert client.statement_execution.get_statement_result_chunk_n.call_args_list == [
        (("stmt-chunked", 1),),
        (("stmt-chunked", 2),),
    ]


def test_deploy_sql_file_dry_run_requires_no_client(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Render and print numbered SQL statements offline when dry_run=True."""
    from scripts.deploy_sql import deploy_sql_file

    sql_file = tmp_path / "setup.sql"
    sql_file.write_text(
        "USE CATALOG ${catalog};\nCREATE SCHEMA IF NOT EXISTS ${catalog}.${schema};\n",
        encoding="utf-8",
    )
    count = deploy_sql_file(
        None,
        sql_file,
        "66112ab93958d237",
        {"catalog": "insureops_dev", "schema": "underwriting"},
        dry_run=True,
    )
    captured = capsys.readouterr().out
    assert count == 2
    assert "[1/2]" in captured
    assert "USE CATALOG insureops_dev" in captured
    assert "[2/2]" in captured
    assert "insureops_dev.underwriting" in captured


def test_deploy_sql_file_live_execution_and_cli_main(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Execute rendered statements sequentially via main() and require client when live."""
    import scripts.deploy_sql as deploy_mod

    sql_file = tmp_path / "setup.sql"
    sql_file.write_text(
        "CREATE SCHEMA IF NOT EXISTS ${catalog}.${schema};\n"
        "GRANT USAGE ON SCHEMA ${catalog}.${schema} TO `${admin_principal}`;\n"
        "USE CATALOG alt_catalog;\n"
        "USE SCHEMA alt_schema;\n"
        "CREATE TABLE local_tbl (id INT);\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="WorkspaceClient"):
        deploy_mod.deploy_sql_file(
            None,
            sql_file,
            "66112ab93958d237",
            {"catalog": "insureops_dev", "schema": "underwriting", "admin_principal": "a@b.com"},
            dry_run=False,
        )

    client = MagicMock()
    client.statement_execution.execute_statement.return_value = _make_statement_response(
        StatementState.SUCCEEDED,
        statement_id="stmt-live",
        data_array=None,
    )
    monkeypatch.setattr(deploy_mod, "WorkspaceClient", lambda **_: client)

    exit_code = deploy_mod.main(
        [
            "--file",
            str(sql_file),
            "--catalog",
            "insureops_dev",
            "--schema",
            "underwriting",
            "--admin-principal",
            "admin@example.com",
        ]
    )
    assert exit_code == 0
    executed = [
        (call.kwargs["statement"], call.kwargs.get("catalog"), call.kwargs.get("schema"))
        for call in client.statement_execution.execute_statement.call_args_list
    ]
    assert executed == [
        ("CREATE SCHEMA IF NOT EXISTS insureops_dev.underwriting", "insureops_dev", None),
        (
            "GRANT USAGE ON SCHEMA insureops_dev.underwriting TO `admin@example.com`",
            "insureops_dev",
            "underwriting",
        ),
        ("USE CATALOG alt_catalog", None, None),
        ("USE SCHEMA alt_schema", "alt_catalog", None),
        ("CREATE TABLE local_tbl (id INT)", "alt_catalog", "alt_schema"),
    ]


def _make_probe_client(
    *,
    catalog_exists: bool = False,
    schema_exists: bool = False,
    create_error: Exception | None = None,
    missing_endpoint: str | None = None,
    not_ready_endpoint: str | None = None,
    warehouse_state: str = "STOPPED",
    warehouse_missing: bool = False,
    ai_extract_error: str | None = None,
) -> MagicMock:
    """Build a mocked WorkspaceClient matching databricks-sdk return shapes."""
    from databricks.sdk.errors import NotFound
    from databricks.sdk.service.serving import EndpointStateReady

    client = MagicMock()
    client.current_user.me.return_value = SimpleNamespace(
        user_name="analyst@example.com",
        groups=[
            SimpleNamespace(display="admins", value=None),
            SimpleNamespace(display="users", value=None),
        ],
    )
    client.external_locations.list.return_value = [
        SimpleNamespace(
            name="__databricks_managed_storage_location",
            url="abfss://unitycatalog@defaultstorage.dfs.core.windows.net/uc/system",
            read_only=False,
            owner="System user",
        ),
        SimpleNamespace(
            name="demoworkspace",
            url="abfss://uc@storage.dfs.core.windows.net/root",
            read_only=False,
            owner="admins",
        ),
        SimpleNamespace(
            name="readonly_ext",
            url="abfss://readonly@storage.dfs.core.windows.net/archive",
            read_only=True,
            owner="admins",
        ),
    ]

    def _get_catalog(name: str) -> SimpleNamespace:
        if catalog_exists:
            return SimpleNamespace(name=name)
        raise NotFound(f"Catalog '{name}' does not exist")

    def _create_catalog(**kwargs: object) -> SimpleNamespace:
        if create_error is not None:
            raise create_error
        return SimpleNamespace(name=kwargs["name"])

    def _get_schema(full_name: str) -> SimpleNamespace:
        if schema_exists:
            return SimpleNamespace(full_name=full_name)
        raise NotFound(f"Schema '{full_name}' does not exist")

    client.catalogs.get.side_effect = _get_catalog
    client.catalogs.create.side_effect = _create_catalog
    client.schemas.get.side_effect = _get_schema

    if warehouse_missing:
        client.warehouses.get.side_effect = NotFound("Warehouse not found")
    else:
        client.warehouses.get.return_value = SimpleNamespace(
            id="66112ab93958d237",
            name="Demo Warehouse",
            state=SimpleNamespace(value=warehouse_state),
            enable_serverless_compute=True,
            cluster_size="2X-Small",
        )

    def _get_endpoint(name: str) -> SimpleNamespace:
        if missing_endpoint == name:
            raise NotFound(f"Endpoint '{name}' does not exist")
        if not_ready_endpoint == name:
            return SimpleNamespace(
                name=name,
                state=SimpleNamespace(ready=SimpleNamespace(value="NOT_READY")),
            )
        return SimpleNamespace(
            name=name,
            state=SimpleNamespace(ready=EndpointStateReady.READY),
        )

    client.serving_endpoints.get.side_effect = _get_endpoint

    def _exec_statement(*, statement: str, **_: object) -> SimpleNamespace:
        if "ai_extract" in statement and ai_extract_error is not None:
            return _make_statement_response(
                StatementState.FAILED,
                statement_id="stmt-ai-extract-fail",
                error_message=ai_extract_error,
            )
        return _make_statement_response(
            StatementState.SUCCEEDED,
            statement_id="stmt-ai-ok",
            data_array=[['{"ok": true}']],
        )

    client.statement_execution.execute_statement.side_effect = _exec_statement
    return client


def test_probe_missing_catalog_dry_inspection_exits_zero(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return exit 0 on dry probe when catalog is missing but create_catalog=False."""
    import json

    import scripts.probe_workspace as probe_mod

    cache_file = tmp_path / ".probe_cache.json"
    monkeypatch.setattr(probe_mod, "CACHE_PATH", cache_file)
    client = _make_probe_client(catalog_exists=False)
    monkeypatch.setattr(probe_mod, "WorkspaceClient", lambda **_: client)

    exit_code = probe_mod.main(
        [
            "--catalog",
            "insureops_dev",
            "--schema",
            "underwriting",
            "--warehouse-id",
            "66112ab93958d237",
        ]
    )
    assert exit_code == 0
    payload = json.loads(cache_file.read_text(encoding="utf-8"))
    assert set(payload.keys()) == {
        "checked_at_utc",
        "caller",
        "catalog",
        "external_locations",
        "warehouse",
        "serving_endpoints",
        "ai_sql",
    }
    assert payload["catalog"] == {
        "name": "insureops_dev",
        "exists": False,
        "created": False,
        "schema_exists": False,
    }
    assert payload["ai_sql"] == {
        "ai_extract_v2_1": True,
        "ai_prep_search_v2_0": True,
        "errors": {},
    }
    client.external_locations.list.assert_called_once_with(max_results=0)
    client.catalogs.create.assert_not_called()


def test_probe_creates_missing_catalog_when_enabled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Create missing catalog cleanly and honor optional storage_root."""
    import scripts.probe_workspace as probe_mod

    monkeypatch.setattr(probe_mod, "CACHE_PATH", tmp_path / ".probe_cache.json")
    client = _make_probe_client(catalog_exists=False)

    result = probe_mod.run_workspace_probe(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        warehouse_id="66112ab93958d237",
        create_catalog=True,
        storage_root=None,
        probe_sql=False,
    )
    assert result["catalog"] == {
        "name": "insureops_dev",
        "exists": True,
        "created": True,
        "schema_exists": False,
    }
    client.catalogs.create.assert_called_once_with(
        name="insureops_dev",
        comment="InsureOps dev catalog",
    )


def test_probe_catalog_create_error_lists_writable_external_locations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Record catalog create failure without aborting probe, excluding system locations."""
    import json

    from databricks.sdk.errors import DatabricksError

    import scripts.probe_workspace as probe_mod

    cache_file = tmp_path / ".probe_cache.json"
    monkeypatch.setattr(probe_mod, "CACHE_PATH", cache_file)
    client = _make_probe_client(
        catalog_exists=False,
        create_error=DatabricksError("Storage root URL is required"),
    )
    monkeypatch.setattr(probe_mod, "WorkspaceClient", lambda **_: client)

    exit_code = probe_mod.main(["--catalog", "insureops_dev", "--create-catalog"])
    assert exit_code == 1
    assert cache_file.exists()
    payload = json.loads(cache_file.read_text(encoding="utf-8"))
    assert payload["catalog"]["exists"] is False
    message = payload["catalog"]["error"]
    assert "abfss://uc@storage.dfs.core.windows.net/root" in message
    assert "abfss://readonly@storage.dfs.core.windows.net/archive" not in message
    assert "defaultstorage.dfs.core.windows.net" not in message
    assert payload["ai_sql"]["ai_extract_v2_1"] is True
    assert "Writable locations" in capsys.readouterr().err


def test_probe_existing_catalog_is_idempotent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not recreate an existing catalog when create_catalog=True."""
    import scripts.probe_workspace as probe_mod

    monkeypatch.setattr(probe_mod, "CACHE_PATH", tmp_path / ".probe_cache.json")
    client = _make_probe_client(catalog_exists=True, schema_exists=True)

    result = probe_mod.run_workspace_probe(
        client,
        catalog="insureops_dev",
        schema="underwriting",
        warehouse_id="66112ab93958d237",
        create_catalog=True,
        probe_sql=False,
    )
    assert result["catalog"] == {
        "name": "insureops_dev",
        "exists": True,
        "created": False,
        "schema_exists": True,
    }
    client.catalogs.create.assert_not_called()


def test_probe_missing_required_endpoint_exits_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Record None for missing serving endpoints and return exit code 1."""
    import scripts.probe_workspace as probe_mod

    monkeypatch.setattr(probe_mod, "CACHE_PATH", tmp_path / ".probe_cache.json")
    client = _make_probe_client(
        catalog_exists=True,
        missing_endpoint="databricks-claude-haiku-5-5",
    )
    monkeypatch.setattr(probe_mod, "WorkspaceClient", lambda **_: client)

    exit_code = probe_mod.main(["--catalog", "insureops_dev"])
    assert exit_code == 1
    cache_text = (tmp_path / ".probe_cache.json").read_text(encoding="utf-8")
    assert '"databricks-claude-haiku-5-5": null' in cache_text


def test_probe_failed_ai_extract_records_error_and_exits_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Capture ai_extract SQL error independently and exit 1."""
    import json

    import scripts.probe_workspace as probe_mod

    cache_file = tmp_path / ".probe_cache.json"
    monkeypatch.setattr(probe_mod, "CACHE_PATH", cache_file)
    client = _make_probe_client(
        catalog_exists=True,
        ai_extract_error="FUNCTION_NOT_FOUND: ai_extract",
    )
    monkeypatch.setattr(probe_mod, "WorkspaceClient", lambda **_: client)

    exit_code = probe_mod.main(["--catalog", "insureops_dev"])
    assert exit_code == 1
    payload = json.loads(cache_file.read_text(encoding="utf-8"))
    assert payload["ai_sql"]["ai_extract_v2_1"] is False
    assert payload["ai_sql"]["ai_prep_search_v2_0"] is True
    assert "FUNCTION_NOT_FOUND" in payload["ai_sql"]["errors"]["ai_extract_v2_1"]
    assert "ai_prep_search_v2_0" not in payload["ai_sql"]["errors"]


def test_generate_samples_deterministic_and_preserves_readme(tmp_path: Path) -> None:
    """Verify byte-for-byte determinism across runs and preservation of root README."""
    from data.generate_samples import generate_all_samples

    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"
    dir_a.mkdir()
    readme = dir_a / "README.md"
    readme.write_text("# Keep intact\n", encoding="utf-8")

    result_a = generate_all_samples(dir_a, seed=42)
    result_b = generate_all_samples(dir_b, seed=42)

    expected_keys = {"policies", "sov_assets", "loss_runs", "broker_emails", "guidelines"}
    assert set(result_a.keys()) == expected_keys
    assert set(result_b.keys()) == expected_keys
    assert readme.read_text(encoding="utf-8") == "# Keep intact\n"

    for key in expected_keys:
        rel_a = sorted(p.relative_to(dir_a).as_posix() for p in result_a[key])
        rel_b = sorted(p.relative_to(dir_b).as_posix() for p in result_b[key])
        assert rel_a == rel_b
        for rel_path in rel_a:
            assert (dir_a / rel_path).read_bytes() == (dir_b / rel_path).read_bytes()


def test_generate_samples_csv_contracts_and_cross_milestone_fixtures(tmp_path: Path) -> None:
    """Verify exact headers, UTF-8 LF formatting, CDC events, and SOV/policy edge cases."""
    import csv

    from data.generate_samples import generate_all_samples

    generate_all_samples(tmp_path, seed=42)

    initial_path = tmp_path / "policies" / "policies_initial.csv"
    endorse_path = tmp_path / "policies" / "policies_endorsements.csv"
    sov_path = tmp_path / "sov_assets" / "sov_schedule.csv"

    for path in (initial_path, endorse_path, sov_path):
        assert b"\r\n" not in path.read_bytes()

    with initial_path.open("r", encoding="utf-8", newline="") as fh:
        initial_rows = list(csv.DictReader(fh))
    assert len(initial_rows) == 12
    assert list(initial_rows[0].keys()) == [
        "policy_id",
        "insured_name",
        "broker_name",
        "broker_email",
        "insured_ssn",
        "region",
        "policy_year",
        "coverage_line",
        "written_premium",
        "tiv_amount",
        "limit_amount",
        "currency",
        "op",
        "updated_at",
    ]
    by_pol = {row["policy_id"]: row for row in initial_rows}
    assert by_pol["POL-1001"]["limit_amount"] == "$2,500,000.00"
    assert by_pol["POL-1002"]["written_premium"] == "€98,400.00"
    assert by_pol["POL-1003"]["written_premium"] == "125,50"
    assert by_pol["POL-1009"]["written_premium"] == "(2,500.00)"
    assert by_pol["POL-1011"]["region"].startswith("EU-")
    assert by_pol["POL-1012"]["written_premium"] == "N/A"
    assert {row["region"] for row in initial_rows} == {"EU-DE", "EU-FR", "EU-NL", "US-NY", "US-TX"}

    with endorse_path.open("r", encoding="utf-8", newline="") as fh:
        endorse_rows = list(csv.DictReader(fh))
    assert len(endorse_rows) == 6
    by_end = {row["policy_id"]: row for row in endorse_rows}
    assert by_end["POL-1011"]["op"] == "DELETE"
    assert by_end["POL-1003"]["updated_at"] < by_pol["POL-1003"]["updated_at"]
    assert sum(1 for row in endorse_rows if row["op"] == "UPDATE") == 5

    with sov_path.open("r", encoding="utf-8", newline="") as fh:
        sov_rows = list(csv.DictReader(fh))
    assert len(sov_rows) == 18
    assert list(sov_rows[0].keys()) == [
        "asset_id",
        "policy_id",
        "location_code",
        "region",
        "building_value",
        "contents_value",
        "bi_value",
        "updated_at",
    ]
    by_asset = {row["asset_id"]: row for row in sov_rows}
    assert by_asset["ASSET-003"]["bi_value"] == "$0.00"
    assert by_asset["ASSET-017"]["contents_value"] == "TBD"
    assert by_asset["ASSET-018"]["bi_value"] == "(1,000.00)"


def test_generate_samples_pdfs_emails_and_guidelines_contracts(tmp_path: Path) -> None:
    """Verify realistic carrier PDFs, multi-paragraph email threads, and chunked guidelines."""
    from data.generate_samples import generate_all_samples

    outputs = generate_all_samples(tmp_path, seed=42)
    assert len(outputs["loss_runs"]) == 4
    assert len(outputs["broker_emails"]) == 8
    assert len(outputs["guidelines"]) == 4

    all_pdf_text = ""
    for pdf_path in outputs["loss_runs"]:
        raw_text = pdf_path.read_bytes().decode("latin-1")
        all_pdf_text += raw_text

    for forbidden_header in (
        "claim_id",
        "paid_amount",
        "reserve_amount",
        "incurred_amount",
        "loss_description",
    ):
        assert forbidden_header not in all_pdf_text

    for expected_token in (
        "CLM-9001",
        "CLM-9002",
        "CLM-9003",
        "CLM-9004",
        "CLM-9005",
        "CLM-9006",
        "CLM-9007",
        "CLM-9008",
        "CLM-9009",
        "CLM-9010",
        "POL-9999",
        "TOTAL",
        "Valued As Of:",
        "Carrier / TPA:",
        "Claim No.",
        "File Ref",
        "Claim Ref",
        "Claim #",
        "Paid Indemnity",
        "Paid to Date",
        "O/S Reserve",
        "Gross Incurred",
        "Open",
        "Closed",
        "CWP",
        "Reopened",
    ):
        assert expected_token in all_pdf_text

    for pdf_name in ("loss_run_q1_2026.pdf", "loss_run_q2_2026.pdf", "loss_run_q4_2026.pdf"):
        assert b"/Count 1" in (tmp_path / "loss_runs" / pdf_name).read_bytes()
    q3_pdf = (tmp_path / "loss_runs" / "loss_run_q3_2026.pdf").read_bytes()
    assert b"/Count 2" in q3_pdf

    email_names = sorted(p.name for p in outputs["broker_emails"])
    assert email_names == [f"email_{idx:02d}.txt" for idx in range(1, 9)]
    for email_path in outputs["broker_emails"]:
        body = email_path.read_text(encoding="utf-8")
        for marker in (
            "From:",
            "To:",
            "Date:",
            "Subject:",
            "--- Original Message ---",
            "Brokerage Regulatory Footer:",
        ):
            assert marker in body

    for guideline_path in outputs["guidelines"]:
        section_count = sum(
            1
            for line in guideline_path.read_text(encoding="utf-8").splitlines()
            if line.startswith("## ")
        )
        assert section_count >= 3

    guideline_text = "\n".join(p.read_text(encoding="utf-8") for p in outputs["guidelines"])
    for expected_rule in ("$1,000,000.00", "$0.01", "0.85", "EU-DE", "COPE"):
        assert expected_rule in guideline_text

    eu_guide = (tmp_path / "guidelines" / "eu_regional_eligibility.md").read_text(encoding="utf-8")
    for gov_token in (
        "silver_policy_submissions",
        "silver_policy_history",
        "silver_claims",
        "v_effective_claims",
        "gold_underwriting_summary",
        "mask_pii",
        "filter_eu_region",
        "omit",
    ):
        assert gov_token in eu_guide


def test_upload_directory_tree_skips_root_readme_and_uses_posix_paths(tmp_path: Path) -> None:
    """Upload only subdirectories to /Volumes/... with POSIX paths and overwrite=True."""
    from scripts.upload_samples import upload_directory_tree

    (tmp_path / "README.md").write_text("# Local only\n", encoding="utf-8")
    (tmp_path / ".DS_Store").write_bytes(b"\x00\x01")
    (tmp_path / "policies").mkdir()
    (tmp_path / "policies" / "policies_initial.csv").write_text(
        "policy_id\nPOL-1\n", encoding="utf-8"
    )
    (tmp_path / "policies" / ".DS_Store").write_bytes(b"\x00")
    (tmp_path / "policies" / ".ipynb_checkpoints").mkdir()
    (tmp_path / "policies" / ".ipynb_checkpoints" / "policies-checkpoint.csv").write_text(
        "policy_id\nOLD\n", encoding="utf-8"
    )
    (tmp_path / "guidelines" / "nested").mkdir(parents=True)
    (tmp_path / "guidelines" / "nested" / "authority_matrix.md").write_text(
        "# Rules\n", encoding="utf-8"
    )

    client = MagicMock()
    uploaded = upload_directory_tree(
        client,
        source_dir=tmp_path,
        catalog="insureops_dev",
        schema="underwriting",
        volume="raw_landing",
    )

    assert uploaded == [
        "/Volumes/insureops_dev/underwriting/raw_landing/guidelines/nested/authority_matrix.md",
        "/Volumes/insureops_dev/underwriting/raw_landing/policies/policies_initial.csv",
    ]
    called_paths = sorted(
        call.kwargs["file_path"] for call in client.files.upload_from.call_args_list
    )
    assert called_paths == uploaded
    called_sources = sorted(
        Path(call.kwargs["source_path"]).name for call in client.files.upload_from.call_args_list
    )
    assert called_sources == ["authority_matrix.md", "policies_initial.csv"]
    assert all(call.kwargs["overwrite"] is True for call in client.files.upload_from.call_args_list)


def test_upload_directory_tree_validates_missing_or_empty_source(tmp_path: Path) -> None:
    """Raise FileNotFoundError for missing source_dir and ValueError when no files exist."""
    from scripts.upload_samples import upload_directory_tree

    client = MagicMock()
    with pytest.raises(FileNotFoundError):
        upload_directory_tree(
            client,
            source_dir=tmp_path / "missing",
            catalog="insureops_dev",
            schema="underwriting",
            volume="raw_landing",
        )

    (tmp_path / "README.md").write_text("# Ignore me\n", encoding="utf-8")
    (tmp_path / "empty_subdir").mkdir()
    with pytest.raises(ValueError, match="uploadable"):
        upload_directory_tree(
            client,
            source_dir=tmp_path,
            catalog="insureops_dev",
            schema="underwriting",
            volume="raw_landing",
        )


def test_probe_storage_root_missing_warehouse_and_not_ready_endpoint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify --storage-root forwarding, missing warehouse short-circuit, and NOT_READY fail."""
    import scripts.probe_workspace as probe_mod

    monkeypatch.setattr(probe_mod, "CACHE_PATH", tmp_path / ".probe_cache.json")
    storage_url = "abfss://uc@storage.dfs.core.windows.net/root"
    client_storage = _make_probe_client(catalog_exists=False)
    monkeypatch.setattr(probe_mod, "WorkspaceClient", lambda **_: client_storage)
    assert (
        probe_mod.main(
            [
                "--catalog",
                "insureops_dev",
                "--create-catalog",
                "--storage-root",
                storage_url,
            ]
        )
        == 0
    )
    client_storage.catalogs.create.assert_called_once_with(
        name="insureops_dev",
        comment="InsureOps dev catalog",
        storage_root=storage_url,
    )

    client_missing_wh = _make_probe_client(catalog_exists=True, warehouse_missing=True)
    monkeypatch.setattr(probe_mod, "WorkspaceClient", lambda **_: client_missing_wh)
    assert probe_mod.main(["--catalog", "insureops_dev"]) == 1
    client_missing_wh.statement_execution.execute_statement.assert_not_called()

    client_not_ready = _make_probe_client(
        catalog_exists=True,
        not_ready_endpoint="databricks-meta-llama-3-3-70b-instruct",
    )
    monkeypatch.setattr(probe_mod, "WorkspaceClient", lambda **_: client_not_ready)
    assert probe_mod.main(["--catalog", "insureops_dev"]) == 1

    client_skip_sql = _make_probe_client(catalog_exists=True)
    monkeypatch.setattr(probe_mod, "WorkspaceClient", lambda **_: client_skip_sql)
    assert probe_mod.main(["--catalog", "insureops_dev", "--skip-sql"]) == 0
    client_skip_sql.statement_execution.execute_statement.assert_not_called()
