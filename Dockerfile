FROM ghcr.io/astral-sh/uv:0.12.23 AS uv

FROM python:3.13-slim
COPY --from=uv /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src/agent.py .
RUN mkdir /data && chown nobody /data
ENV PYTHONUNBUFFERED=1 AGENT_DB=/data/agent.sqlite3 PORT=8002 PATH=/app/.venv/bin:$PATH
USER nobody
CMD ["python", "agent.py"]
