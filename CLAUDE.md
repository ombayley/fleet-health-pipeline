# fleet-health-pipeline

General coding rules live in `~/.claude/CLAUDE.md`. This file holds the project's own context and Python/ML rules.

## Project

monitor ETL pipeline for iot devices

- Package: `src/fleet_health_pipeline/`; config (paths, seeds, thresholds): `src/fleet_health_pipeline/common/config.py`
- Data: `data/raw/` (immutable Intel Berkeley sensor file, never edit or read wholesale) → `data/lake/{bronze,silver}` parquet. Not committed.
- Stack: PySpark (ingest → clean → load_postgres) → Postgres `raw` schema → dbt (`dbt/`, builds `analytics` schema) → Soda (`soda/`).
- Everything runs in the `pipeline` Docker container; `make` targets exec into it. Python is pinned to 3.12 for PySpark/dbt/soda compatibility.
- Plan and next steps: `docs/tutorial.md`.

## Python Tooling

**Use the project's tools. Prove it works by running them.**

- Env/deps: `uv`. Never `pip install` directly; add deps with `uv add` (dev deps: `uv add --dev`). Commit `uv.lock`.
- Format/lint: `uv run ruff format . && uv run ruff check --fix .`; SQL: `uv run sqlfluff fix dbt/models dbt/analyses` (keywords UPPERCASE; config in `pyproject.toml`).
- Types: `uv run mypy src`. All new functions have type hints.
- Tests: `uv run pytest -q` (CI adds `--cov` and fails below 80% coverage).
- Public functions have Google-style docstrings: args, returns, and shapes/dtypes for arrays and DataFrames. Ruff enforces this.

**Done means:** ruff, mypy and pytest all pass. Report the actual output; never claim success without running them.

- CI (`.github/workflows/ci.yml`) runs the commands above. If you change a command here, change it there too.
- Never edit the CI workflow, test config, coverage threshold, pre-commit config, or lint rules to make a failing check pass. Fix the code, or ask.
- Never commit with `--no-verify`. pre-commit strips notebook outputs and blocks large files and private keys.
- To debug a CI failure: `gh run list` then `gh run view <id> --log-failed`.
- Mark tests needing real data, network or GPU with `@pytest.mark.slow`; CI skips them.

## Testing ML & Data Code

**Tests must be fast, deterministic, and check what matters.**

- Unit tests use tiny in-memory fixtures (e.g. a 5-row DataFrame), never real datasets, network, or GPUs.
- Set seeds explicitly; tests must be deterministic.
- Compare floats with `np.testing.assert_allclose` / `pd.testing.assert_frame_equal`, never `==`.
- Test shapes, dtypes, column names, and NaN handling, not just "it runs".
- Test edge cases: empty input, single row, all-NaN column, unseen categories.
- For pipelines, add one smoke test that trains end-to-end on ~20 rows.
- Never weaken, skip, or delete a test to make it pass. Never add `# type: ignore` / `# noqa` without a comment saying why.

## Data & ML Correctness

**Silent data bugs are the worst bugs. Make assumptions loud.**

- Split data before any fitting. Scalers, encoders and imputers fit on train only (use sklearn `Pipeline`).
- Never silently drop rows/NaNs or coerce dtypes; if you must, log the count and say so.
- Validate inputs at boundaries (assert expected columns/dtypes, or pandera schemas).
- Keep I/O separate from transforms: transforms are pure functions taking/returning DataFrames/arrays.
- No hard-coded paths or magic numbers; use `config.py`.
- Logic lives in `src/` modules; notebooks only import and explore.
- No bare `except:`; don't suppress warnings to hide problems.
- Prefer vectorised pandas/numpy over row loops.
