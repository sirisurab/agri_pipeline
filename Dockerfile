FROM python:3.15-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

COPY pyproject.toml uv.lock /app/

RUN uv sync --frozen --no-install-project

COPY . /app/

RUN uv sync --frozen

CMD ["uv", "run", "python", "ingest.py"]