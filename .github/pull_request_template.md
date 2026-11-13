## Summary

<!-- Describe the milestone or change and why it is needed. -->

## Verification Checklist

- [ ] Linting and formatting pass: `uv run ruff check .` and `uv run ruff format --check .`
- [ ] Tests pass without skipped assertions: `uv run pytest tests/ -v`
- [ ] Databricks Asset Bundle validates strictly: `databricks bundle validate --strict -t dev --profile dev`
- [ ] Catalog isolation verified: no hardcoded `insureops.underwriting` inside SQL, Python, or JSON templates (dev targets `insureops_dev.underwriting`)
- [ ] Dev job schedules remain `pause_status: PAUSED`
- [ ] Documentation and architecture records updated (`README.md`, `docs/DATA_DICTIONARY.md`, `docs/ARCHITECTURE_ADR.md`, and `docs/INTERVIEW_PREP_LOG.md` as applicable)
