# Backend API + simulated fleet image (same image, different command).
FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY proto ./proto
COPY backend ./backend
COPY scripts/gen_proto.sh scripts/prepare_kitti.py ./scripts/
COPY data/kitti/sample ./data/kitti/sample
RUN pip install --no-cache-dir ".[webrtc]" grpcio-tools \
 && bash scripts/gen_proto.sh && pip install --no-cache-dir --no-deps . \
 && python scripts/prepare_kitti.py
ENV ROC_DATA_DIR=/app/data ROC_TRACE_FILE=/tmp/traces/api.jsonl
EXPOSE 17000 17051
CMD ["python", "-m", "roc.app"]
