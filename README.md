# Phalanx

A swarm orchestration engine and the simulated network it runs against. Nothing here touches a
real system: every "host" is a deterministic Python model defined by a scenario file.

## Development

```
uv sync
docker compose up -d postgres
uv run ruff check . && uv run mypy --strict src
uv run pytest
```
