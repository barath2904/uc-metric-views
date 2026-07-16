# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.0] - 2026-07-16

Syncs the YAML spec with Databricks metric view features shipped since v0.2.1 — several
were previously rejected outright by `ucm validate` (`extra_forbidden`/`string_type`
errors), confirmed by running Databricks' current documentation examples through the
validator.

### Added

- `fields` accepted as an alias for `dimensions` — Databricks now calls `fields` the
  preferred term while keeping `dimensions` as an equivalent key. Specifying both at
  once is rejected as ambiguous.
- Top-level `parameters` block (Public Preview) — named, query-time-bound parameters
- Join `cardinality` (`many_to_one` / `one_to_many`, GA) and `rely.at_most_one_match`
  join-optimization hint
- Window measure `offset` field (GA) — powers period-over-period measures (YoY/MoM)
- Materialization `cluster_by` and `partition_by` fields
- Validation: parameter defaults must form a contiguous trailing run — once one
  parameter has a default, all following parameters must too
- Validation: `MetricViewSpec` now rejects `materialization` combined with
  `parameters` at construction time (a `model_validator`, alongside the existing
  duplicate-name and at-least-one-of-dimensions-or-measures checks) rather than as
  a separate `ucm validate`-only check

### Changed

- `version` now accepts bare numeric YAML (`version: 1.1`, unquoted) in addition to a
  quoted string — matches every current Databricks documentation example
- `dimensions`/`fields` and `measures` are now independently optional; at least one is
  required (previously both were mandatory, which rejected valid fields-only or
  measures-only metric views)
- Generator (`ucm generate`) now emits `fields:` instead of `dimensions:`
- `MaterializationConfig.mode` tightened from `str` to `Literal["relaxed"]`
- Validator's generic "literal_error" message now uses Pydantic's own message (which
  already lists the allowed values) instead of a message hardcoded to
  `'aggregated'`/`'unaggregated'` — that hardcoded text would have mislabeled bad
  `cardinality`/`mode` values
- Materialization suggestion copy updated from "Experimental" to "Public Preview",
  matching its current status

### Fixed

- README linked to a dead Databricks docs URL (404) — updated to the current metric
  views documentation
- README's validation-checks count and severity table were stale (said 11 two-tier
  checks; the validator has run three-tier severity with more checks since v0.2.0) —
  now lists all 14 checks with accurate severities
- `version: true` (a YAML boolean) no longer silently coerces to the string `"True"`
  and fails with a confusing "unsupported version" message — bool is excluded from
  the numeric-version coercion, restoring the clear "must be a string" error
- Removed `populate_by_name=True` from `MetricViewSpec`, which did nothing —
  `AliasChoices("fields", "dimensions")` already includes the field's own name

[0.3.0]: https://github.com/barath2904/uc-metric-views/compare/v0.2.1...v0.3.0

## [0.2.1] - 2026-03-19

### Added

- `metricviews.__version__` attribute — lazy-loaded via `importlib.metadata`
- Shared pytest fixtures in `conftest.py`: `fixtures_dir`, `minimal_spec`, `valid_yaml_path`
- Parameterized format type tests — all 6 valid and 5 invalid types exercised
- Test for `_format_pydantic_errors` fallback branch (unknown Pydantic error types)

### Changed

- `MaterializedViewDef.type` tightened from `str` to `Literal["aggregated", "unaggregated"]` — invalid types now caught at validation time
- Friendly Pydantic error message for `literal_error` type
- Branch coverage enabled (`branch = true` in `[tool.coverage.run]`)

### Fixed

- Whitespace-only strings (`"   "`) in `name`/`expr`/`source` fields now rejected — `StrippedStr` type strips before `min_length` check
- `_humanize()` no longer produces leading/trailing spaces from underscores (`"_test"` → `"Test"`, not `" Test"`)
- Deployer no longer shows `"None"` when SDK returns failed state without error detail — now shows `"Statement did not succeed"`

[0.2.1]: https://github.com/barath2904/uc-metric-views/compare/v0.2.0...v0.2.1

## [0.2.0] - 2026-03-19

### Added

- Three-tier severity in `YamlValidationError`: `error`, `warning`, and `suggestion`
- Human-readable Pydantic error messages — no more raw `input_value` dumps or `pydantic.dev` URLs
- Colored CLI output: `[ERROR]` in red, `[WARN ]` in yellow, `[HINT ]` in cyan
- `--strict` now escalates both warnings **and** suggestions to errors (updated help text)
- 14 new validation checks:
  - `extra="forbid"` on all sub-models (`DimensionDef`, `MeasureDef`, `JoinDef`, `WindowSpec`, `MaterializationConfig`, `MaterializedViewDef`) — typos in field names are now errors instead of being silently dropped
  - `min_length=1` on required string fields — empty `name` / `expr` / `source` are now errors
  - `min_length=1` on `MaterializationConfig.materialized_views` — empty list is now an error
  - Whitespace-only `on:` join condition treated as missing (stripped before truthy check)
  - Join `source` validated as FQN (warning)
  - Placeholder `???` detected in `using` list as well as `on` condition
  - `format` dict without a `type` key is now an error (not silently passed)
  - Synonyms: empty strings are errors; duplicates within a column are warnings
  - Materialized view `dimensions`/`measures` cross-referenced against declared names
  - FQN pattern updated to allow hyphens in catalog/schema/table names (`my-catalog.my-schema.tbl`)
- Informational findings reclassified from `warning` → `suggestion`: non-FQN source, missing aggregate function, experimental `materialization`, experimental `window`

[0.2.0]: https://github.com/barath2904/uc-metric-views/compare/v0.1.1...v0.2.0

## [0.1.1] - 2026-03-19

### Changed

- Version test no longer hardcodes version string — matches any semver (`\d+\.\d+\.\d+`)
- Expanded docstrings for `_find_join_key()` (3-step heuristic) and `_render_join()` (recursive indentation)
- Added one-liner docstrings to Pydantic models: `DimensionDef`, `MeasureDef`, `JoinDef`, `MaterializationConfig`, `MaterializedViewDef`
- Added comment above `_AGG_FUNCTIONS` constant

### Fixed

- Type annotations in `validator.py`: `dict` → `dict[str, Any]`, `list` → `list[Any]`

[0.1.1]: https://github.com/barath2904/uc-metric-views/compare/v0.1.0...v0.1.1

## [0.1.0] - 2026-03-18

### Added

- `ucm generate` — scaffold metric view YAML from a fact table + dimension joins
- `ucm inspect` — read-only column inventory with suggested roles (dimension / measure / ignore)
- `ucm validate` — 11-check YAML validation with `--strict` mode for CI
- `ucm deploy` — deploy YAML to Databricks Unity Catalog with `--dry-run` support
- Pydantic models covering the full Databricks metric view YAML spec (v1.1 + experimental features)
- Column classification heuristics (name patterns + type inference)
- Star-schema join support with auto-detected join keys
- YAML `on:` boolean key detection and rewrite (YAML 1.1 gotcha)
- SQL injection protection in DDL generation (identifier validation + dollar-quote escaping)
- Example YAML files using Databricks `samples` catalog (works on any workspace)
- CI workflow (lint, format, type check, tests on Python 3.10–3.13)
- Release workflows (TestPyPI on version tag, PyPI via manual dispatch)

[0.1.0]: https://github.com/barath2904/uc-metric-views/releases/tag/v0.1.0
