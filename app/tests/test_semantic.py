"""Semantic search with the int8 ONNX model (no PyTorch).

Skipped when the model files are not in the local Hugging Face cache
(the Docker image bakes them in; locally `python app/search/embedding_model.py`).
"""
import re

import numpy as np
import pytest

from app.search import embedding_model


def _model_available():
    try:
        embedding_model.fetch()
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _model_available(),
                                reason='embedding model not in the local cache')


def test_no_pytorch_needed():
    import sys
    from app.search import semantic
    semantic._get_encoder()
    assert 'torch' not in sys.modules


def test_vectors_are_normalised_and_sized():
    from app.search.semantic import _embed
    vecs = _embed(['пруд пруди', 'large quantity', ''])
    assert vecs.shape == (3, 768)
    assert np.allclose(np.linalg.norm(vecs, axis=1), 1.0, atol=1e-4)


def test_seed_index_matches_model(app):
    from app.search.semantic import needs_rebuild
    assert not needs_rebuild(app.db_session)


@pytest.mark.parametrize('query, label', [
    ('скоро, в ближайшем будущем', 'near future'),
    ('отрицательная оценка', 'negative assessment'),
])
def test_relevant_meaning_ranks_high(app, query, label):
    from app.models import Construction
    from app.search.semantic import semantic_search
    top = semantic_search(query, app.db_session, top_k=3)
    meanings = [(app.db_session.get(Construction, cid).contemporary_meaning or '').lower()
                for cid, _ in top]
    assert any(label in m for m in meanings), meanings


def test_vectors_from_another_model_are_ignored(app):
    from app.models import ConstructionEmbedding
    from app.search.semantic import needs_rebuild, semantic_search
    s = app.db_session
    s.query(ConstructionEmbedding).update({ConstructionEmbedding.embedding_model: 'old-torch-model'})
    s.commit()
    assert semantic_search('очень много', s) == []
    assert needs_rebuild(s)


def test_embed_construction_after_edit(app):
    from app.models import Construction, ConstructionEmbedding
    from app.search.semantic import embed_construction
    s = app.db_session
    c = s.get(Construction, 1)
    c.variation = None
    s.commit()
    embed_construction(1, s)
    fields = {r.field_name for r in s.query(ConstructionEmbedding).filter_by(construction_id=1)}
    assert fields == {'contemporary_meaning', 'change_comment'}     # emptied field dropped


def test_semantic_example_on_search_page(client):
    html = client.get('/search/', query_string={'q': 'очень много'}).get_data(as_text=True)
    n = int(re.search(r'Найдено: (\d+)', html).group(1))
    assert n > 0 and 'недоступен' not in html
