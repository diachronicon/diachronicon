FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends sqlite3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# CPU-only torch first (the default PyPI wheel pulls in ~4 GB of CUDA libraries)
COPY requirements.txt .
RUN pip install torch==2.10.0 --index-url https://download.pytorch.org/whl/cpu \
    && pip install -r requirements.txt

# Bake the sentence-embedding model into the image so the server never downloads at runtime
ENV HF_HOME=/opt/huggingface \
    EMBEDDING_MODEL=paraphrase-multilingual-mpnet-base-v2
RUN python -c "from sentence_transformers import SentenceTransformer as S; S('paraphrase-multilingual-mpnet-base-v2')"
ENV HF_HUB_OFFLINE=1 \
    TRANSFORMERS_OFFLINE=1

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
# One worker keeps a single copy of the ~1 GB embedding model in memory;
# threads handle concurrent requests (SQLite has one writer anyway).
CMD ["gunicorn", "--workers", "1", "--threads", "4", "--timeout", "120", \
     "--no-control-socket", "--bind", "0.0.0.0:8000", "--access-logfile", "-", \
     "runserver:app"]
