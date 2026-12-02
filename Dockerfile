FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends sqlite3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

# Bake the embedding model (int8 ONNX, ~280 MB, the file matching this CPU)
# into the image so the server never downloads at runtime
ENV HF_HOME=/opt/huggingface
COPY app/search/embedding_model.py /tmp/embedding_model.py
RUN python /tmp/embedding_model.py && rm /tmp/embedding_model.py
ENV HF_HUB_OFFLINE=1

COPY app app
COPY migrations migrations
COPY config.py runserver.py ./
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
# Seed data: copied to the /data volume on first start only
COPY diachronicon.db seed/diachronicon.db

RUN useradd --uid 1000 --no-create-home --home-dir /app diachronicon \
    && mkdir -p /data \
    && chown -R diachronicon /data
USER diachronicon

ENV FLASK_APP=runserver.py \
    DATABASE_URL=sqlite:////data/diachronicon.db \
    FLASK_LOGGING_FILE= \
    PROXY_FIX=1

VOLUME /data
EXPOSE 8000

ENTRYPOINT ["entrypoint.sh"]
# One worker keeps a single copy of the embedding model (~0.6 GB) in memory;
# threads handle concurrent requests (SQLite has one writer anyway).
CMD ["gunicorn", "--workers", "1", "--threads", "4", "--timeout", "120", \
     "--no-control-socket", "--bind", "0.0.0.0:8000", "--access-logfile", "-", \
     "runserver:app"]
