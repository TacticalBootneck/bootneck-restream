FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && mkdir -p /opt/player && curl -fsSL https://cdn.jsdelivr.net/npm/hls.js@1.6.13/dist/hls.min.js -o /opt/player/hls.min.js && chmod 644 /opt/player/hls.min.js && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --system --uid 10001 app
COPY --chown=10001:10001 app /app/app
RUN python -m grpc_tools.protoc -I/app/app --python_out=/app/app /app/app/yt_wire.proto && chown 10001:10001 /app/app/yt_wire_pb2.py
RUN chmod -R u=rX,go= /app/app
RUN mkdir -p /data && chown app /data && chmod 700 /data
USER app
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8090", "--no-access-log"]
