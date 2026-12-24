# Mission dispatch: REST API, state machine, outbox relay. Also runs the topology and dead-letter tools.
FROM python:3.12-slim AS deps
COPY deploy/events/requirements.txt /tmp/requirements.txt
RUN python -m venv /venv && /venv/bin/pip install --no-cache-dir --require-hashes -r /tmp/requirements.txt

FROM python:3.12-slim
COPY --from=deps /venv /venv
WORKDIR /app
COPY backend/roc/__init__.py backend/roc/auth.py backend/roc/config.py backend/roc/tracing.py ./roc/
COPY backend/roc/events ./roc/events
ENV PATH=/venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 ROC_HTTP_PORT=18000
USER 10001:10001
EXPOSE 18000
HEALTHCHECK --interval=5s --timeout=3s --start-period=20s --retries=6 \
  CMD ["python", "-c", "import urllib.request as u; u.urlopen('http://127.0.0.1:18000/healthz', timeout=2)"]
CMD ["python", "-m", "roc.events.dispatch"]
