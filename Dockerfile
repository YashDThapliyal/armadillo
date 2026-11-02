# The API and everything a scripted run needs. Only named paths are copied, so nothing from a
# developer's machine (.env, .venv) can reach the image.
FROM python:3.12-slim

RUN pip install --no-cache-dir "uv==0.8.*"

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

COPY migrations ./migrations
COPY ui ./ui
COPY config ./config
COPY tests/fixtures ./tests/fixtures

RUN useradd --create-home --uid 10001 phalanx
USER phalanx

ENV PATH="/app/.venv/bin:${PATH}" \
    PHALANX_MIGRATIONS_DIR=/app/migrations

EXPOSE 8000
CMD ["python", "-m", "phalanx.api", "--host", "0.0.0.0", "--port", "8000", "--ui-dir", "/app/ui"]
