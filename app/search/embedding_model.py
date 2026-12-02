"""Which embedding model files to use, and fetching them.

The model is sentence-transformers/paraphrase-multilingual-mpnet-base-v2,
run through ONNX Runtime in its int8-quantised form (no PyTorch). The
sentence-transformers team publishes the quantised exports in the model repo;
the right one depends on the CPU.

Kept free of app imports so the Dockerfile can run it on its own:
    python app/search/embedding_model.py        # downloads the files
"""
from __future__ import annotations

import os
import platform
import typing as T

DEFAULT_REPO = 'sentence-transformers/paraphrase-multilingual-mpnet-base-v2'
MAX_SEQ_LENGTH = 128          # from the model's sentence_bert_config.json
TOKENIZER_FILE = 'tokenizer.json'


def repo() -> str:
    return os.environ.get('EMBEDDING_MODEL') or DEFAULT_REPO


def onnx_file() -> str:
    """The quantised export matching this CPU (override with EMBEDDING_ONNX_FILE)."""
    explicit = os.environ.get('EMBEDDING_ONNX_FILE')
    if explicit:
        return explicit
    machine = platform.machine().lower()
    if machine in ('aarch64', 'arm64'):
        return 'onnx/model_qint8_arm64.onnx'
    return 'onnx/model_quint8_avx2.onnx'


def model_id() -> str:
    """Identifier stored with every embedding row; vectors from a different
    model (or a different export of it) are not comparable."""
    return f'{repo()}@{onnx_file()}'


def fetch() -> T.Tuple[str, str]:
    """Paths of (onnx model, tokenizer.json); downloads them if not cached.
    With HF_HUB_OFFLINE=1 only the local cache is used."""
    from huggingface_hub import hf_hub_download
    model_path = hf_hub_download(repo(), onnx_file())
    tokenizer_path = hf_hub_download(repo(), TOKENIZER_FILE)
    return model_path, tokenizer_path


if __name__ == '__main__':
    paths = fetch()
    print('embedding model ready:', model_id())
    for p in paths:
        print('  ', p, f'{os.path.getsize(p) / 1e6:.0f} MB')
