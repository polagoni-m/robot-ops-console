# Backend API + simulated fleet image (same image, different command).
FROM python:3.12-slim
# "webrtc" for the console on its own; "events" when it follows the mission services
ARG EXTRAS=webrtc
WORKDIR /app
COPY pyproject.toml ./
COPY proto ./proto
COPY backend ./backend
COPY scripts/gen_proto.sh scripts/prepare_kitti.py ./scripts/
COPY data/kitti/sample ./data/kitti/sample
RUN pip install --no-cache-dir ".[${EXTRAS}]" grpcio-tools \
 && bash scripts/gen_proto.sh && pip install --no-cache-dir --no-deps . \
 && python scripts/prepare_kitti.py
ENV ROC_DATA_DIR=/app/data ROC_TRACE_FILE=/tmp/traces/api.jsonl
USER 10001:10001
EXPOSE 17000 17051
HEALTHCHECK --interval=5s --timeout=3s --start-period=20s --retries=6 \
  CMD ["python", "-c", "import urllib.request as u; u.urlopen('http://127.0.0.1:17000/healthz', timeout=2)"]
CMD ["python", "-m", "roc.app"]
