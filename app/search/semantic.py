"""app/search/semantic.py

Semantic search over construction text fields.

Model: paraphrase-multilingual-mpnet-base-v2, int8-quantised, run with ONNX
Runtime (no PyTorch); see app/search/embedding_model.py. It is loaded lazily
on first use, so pages that don't need it never pay for it (~0.6 GB).

Public API
----------
build_index(db_session, published_only=True, construction_ids=None)
    Embed constructions and store the vectors in ConstructionEmbedding.
embed_construction(construction_id, db_session)
    Refresh one construction (called after publishing).
needs_rebuild(db_session)
    True if stored vectors are missing or were made by another model.
semantic_search(query_text, db_session, top_k=20)
    [(construction_id, score), ...] ranked by weighted cosine similarity.

Fields and weights
------------------
  contemporary_meaning  — the semantic label (weight 1.0)
  variation             — variant forms (weight 0.5)
  change_comment        — all Change.comment values joined (weight 2.0)
The free-text change comments are the richest semantic signal.
"""
from __future__ import annotations

import json
import logging
import threading
import typing as T

import numpy as np
from sqlalchemy import func, select
from sqlalchemy.orm import scoped_session

from app.search import embedding_model

logger = logging.getLogger(f"diachronicon.{__name__}")

EMBED_FIELDS: T.List[str] = ["contemporary_meaning", "variation", "change_comment"]
FIELD_WEIGHTS: T.Dict[str, float] = {
    "contemporary_meaning": 1.0,
    "variation": 0.5,
    "change_comment": 2.0,
}
_COMMENT_SEP = " | "
INDEX_BATCH_SIZE = 8          # small batches keep the indexing memory peak low


# ---------------------------------------------------------------------------
# Encoder (ONNX Runtime + tokenizers, mean pooling, L2-normalised)
# ---------------------------------------------------------------------------

class _Encoder:
    def __init__(self):
        import onnxruntime as ort
        from tokenizers import Tokenizer

        model_path, tokenizer_path = embedding_model.fetch()
        options = ort.SessionOptions()
        self.session = ort.InferenceSession(
            model_path, options, providers=['CPUExecutionProvider'])
        self.input_names = {i.name for i in self.session.get_inputs()}
        self.tokenizer = Tokenizer.from_file(tokenizer_path)
        self.tokenizer.enable_truncation(embedding_model.MAX_SEQ_LENGTH)
        self.tokenizer.enable_padding()

    def encode(self, texts: T.List[str], batch_size: int = 32) -> np.ndarray:
        chunks = []
        for start in range(0, len(texts), batch_size):
            encoded = self.tokenizer.encode_batch(texts[start:start + batch_size])
            ids = np.array([e.ids for e in encoded], dtype=np.int64)
            mask = np.array([e.attention_mask for e in encoded], dtype=np.int64)
            feed = {'input_ids': ids, 'attention_mask': mask}
            if 'token_type_ids' in self.input_names:
                feed['token_type_ids'] = np.zeros_like(ids)
            hidden = self.session.run(None, feed)[0]
            weights = mask[..., None].astype(np.float32)
            pooled = (hidden * weights).sum(axis=1) / np.clip(weights.sum(axis=1), 1e-9, None)
            pooled /= np.linalg.norm(pooled, axis=1, keepdims=True) + 1e-10
            chunks.append(pooled.astype(np.float32))
        return np.vstack(chunks) if chunks else np.zeros((0, 0), dtype=np.float32)


_encoder: T.Optional[_Encoder] = None
_encoder_lock = threading.Lock()


def _get_encoder() -> _Encoder:
    global _encoder
    if _encoder is None:
        with _encoder_lock:
            if _encoder is None:
                logger.info('Loading embedding model %s', embedding_model.model_id())
                _encoder = _Encoder()
                logger.info('Embedding model loaded.')
    return _encoder


def _embed(texts: T.List[str], batch_size: int = 32) -> np.ndarray:
    return _get_encoder().encode(texts, batch_size=batch_size)


# ---------------------------------------------------------------------------
# Index
# ---------------------------------------------------------------------------

def _build_comment_texts(constructions, db_session) -> T.Dict[int, str]:
    """construction_id → concatenated non-empty change comments."""
    from app.models import Change

    ids = [c.id for c in constructions]
    comment_map: T.Dict[int, T.List[str]] = {}
    for ch in (db_session.query(Change)
               .filter(Change.construction_id.in_(ids),
                       Change.comment.isnot(None), Change.comment != '')
               .order_by(Change.id)):
        comment_map.setdefault(ch.construction_id, []).append(ch.comment.strip())
    return {cid: _COMMENT_SEP.join(c) for cid, c in comment_map.items() if c}


def build_index(
    db_session: scoped_session,
    published_only: bool = True,
    batch_size: int = INDEX_BATCH_SIZE,
    verbose: bool = False,
    construction_ids: T.Optional[T.List[int]] = None,
) -> int:
    """(Re)compute embeddings and store them. Returns rows written.

    Without ``construction_ids`` every stored vector is replaced (vectors made
    by another model are useless). With it, only those constructions are
    re-embedded, so an emptied field also loses its old vector.
    """
    from app.models import Construction, ConstructionEmbedding

    stale = db_session.query(ConstructionEmbedding)
    if construction_ids is not None:
        stale = stale.filter(ConstructionEmbedding.construction_id.in_(construction_ids))
    stale.delete(synchronize_session=False)
    db_session.commit()

    stmt = select(Construction)
    if published_only:
        stmt = stmt.where(Construction.is_published.is_(True))
    if construction_ids is not None:
        stmt = stmt.where(Construction.id.in_(construction_ids))
    constructions = db_session.execute(stmt).scalars().all()
    if not constructions:
        return 0

    model_name = embedding_model.model_id()
    comment_texts = _build_comment_texts(constructions, db_session)
    if verbose:
        print(f"Embedding {len(constructions)} constructions with {model_name}")

    rows_written = 0
    for field_name in EMBED_FIELDS:
        if field_name == "change_comment":
            pairs = list(comment_texts.items())
        else:
            pairs = [(c.id, getattr(c, field_name)) for c in constructions
                     if getattr(c, field_name) and getattr(c, field_name).strip() not in ('', '-')]
        if not pairs:
            continue
        ids, texts = zip(*pairs)
        vectors = _embed(list(texts), batch_size=batch_size)
        for cid, vec in zip(ids, vectors):
            db_session.add(ConstructionEmbedding(
                construction_id=cid, field_name=field_name,
                embedding=json.dumps([round(float(x), 6) for x in vec]),
                embedding_model=model_name,
            ))
            rows_written += 1
        db_session.commit()
        if verbose:
            print(f"  {field_name}: {len(ids)} vectors")
    return rows_written


def embed_construction(construction_id: int, db_session: scoped_session) -> int:
    """Refresh the embeddings of one construction (called after publishing)."""
    return build_index(db_session, published_only=True, construction_ids=[construction_id])


def needs_rebuild(db_session: scoped_session) -> bool:
    """Vectors from another model, or published constructions without any."""
    from app.models import Construction, ConstructionEmbedding

    current = embedding_model.model_id()
    foreign = db_session.query(ConstructionEmbedding.id).filter(
        ConstructionEmbedding.embedding_model != current).first()
    if foreign is not None:
        return True
    embedded = {cid for (cid,) in db_session.query(ConstructionEmbedding.construction_id).distinct()}
    published = {cid for (cid,) in db_session.query(Construction.id)
                 .filter(Construction.is_published.is_(True))}
    # constructions with no text at all legitimately have no vectors
    return len(published - embedded) > max(5, len(published) // 20)


# ---------------------------------------------------------------------------
# Search
# ---------------------------------------------------------------------------

# Parsed vectors, rebuilt when the stored rows change (cheap check per query)
_matrix_cache: T.Dict[str, T.Any] = {}
_matrix_lock = threading.Lock()


def _load_matrix(db_session, fields):
    from app.models import ConstructionEmbedding

    model_name = embedding_model.model_id()
    signature = db_session.execute(
        select(func.count(ConstructionEmbedding.id), func.max(ConstructionEmbedding.id))
        .where(ConstructionEmbedding.embedding_model == model_name,
               ConstructionEmbedding.field_name.in_(fields))
    ).one()
    key = (model_name, tuple(fields), tuple(signature))
    with _matrix_lock:
        cached = _matrix_cache.get('entry')
        if cached and cached[0] == key:
            return cached[1]
        rows = (db_session.query(ConstructionEmbedding)
                .filter(ConstructionEmbedding.embedding_model == model_name,
                        ConstructionEmbedding.field_name.in_(fields)).all())
        ids, weights, vectors = [], [], []
        for row in rows:
            try:
                vectors.append(np.asarray(json.loads(row.embedding), dtype=np.float32))
            except (json.JSONDecodeError, ValueError):
                continue
            ids.append(row.construction_id)
            weights.append(FIELD_WEIGHTS.get(row.field_name, 1.0))
        data = None
        if vectors:
            matrix = np.vstack(vectors)
            matrix /= np.linalg.norm(matrix, axis=1, keepdims=True) + 1e-10
            data = (np.asarray(ids), np.asarray(weights, dtype=np.float32), matrix)
        _matrix_cache['entry'] = (key, data)
        return data


def semantic_search(
    query_text: str,
    db_session: scoped_session,
    top_k: int = 20,
    fields: T.Optional[T.List[str]] = None,
) -> T.List[T.Tuple[int, float]]:
    """Constructions ranked by the weighted average of per-field cosine scores."""
    if not query_text or not query_text.strip():
        return []

    data = _load_matrix(db_session, list(fields or EMBED_FIELDS))
    if data is None:
        logger.warning("semantic_search: no embeddings for model %s. "
                       "Run `flask embeddings rebuild`.", embedding_model.model_id())
        return []
    ids, weights, matrix = data

    query = _embed([query_text.strip()])[0]
    scores = matrix @ query

    totals: T.Dict[int, T.List[float]] = {}
    for cid, w, s in zip(ids.tolist(), weights.tolist(), scores.tolist()):
        acc = totals.setdefault(cid, [0.0, 0.0])
        acc[0] += s * w
        acc[1] += w
    ranked = sorted(((cid, a / b) for cid, (a, b) in totals.items()),
                    key=lambda x: x[1], reverse=True)
    return ranked[:top_k]
