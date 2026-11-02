# Review log

Adversarial review rounds by Codex (read-only). Every critical and major finding is fixed or justified.

## WP-0.1 round 1

Findings: critical 0, major 2, minor 2.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `config.py`: heartbeat interval could equal or exceed the lease, so a healthy worker loses its lease | Fixed. Cross-field validator rejects it. Tests added. |
| Major | `config.py`: `inf`/`nan` accepted for timeouts and budget, removing the limit | Fixed. `Seconds` and `Dollars` types set `allow_inf_nan=False`. Tests cover every field. |
| Minor | `config.py`: pool minimum could exceed maximum | Fixed. Also applied the same check to backoff base and maximum. |
| Minor | `test_config.py`: tests inherited the developer's shell environment | Fixed. Autouse fixture clears the relevant variables. |

## WP-0.1 round 2

Findings: critical 0, major 1, minor 0.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Major | `config.py`: `ValidationError` text included raw API keys via `input_value` | Fixed. `hide_input_in_errors=True`. Regression test checks a failed construction. |

## WP-0.1 round 3

Findings: critical 0, major 0, minor 2.

| Severity | Finding | Resolution |
| --- | --- | --- |
| Minor | `config.py`: `ValidationError.errors()` and `.json()` still hold raw inputs | Fixed. `load_settings()` raises `InvalidSettingsError` with field names and reasons only, and does not chain the original error. |
| Minor | `pyproject.toml`: `ignore_missing_imports` made asyncpg `Any` | Fixed. Added `asyncpg-stubs` and removed the override. |

From here on, the owner asked for Codex reviews per phase rather than per work package, to conserve Codex credit.
