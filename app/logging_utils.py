from typing import Dict

import logging
from logging.config import dictConfig
from pathlib import Path


def init_logger(logging_file: str, loggingConfig: Dict):
    if logging_file:
        Path(logging_file).parent.mkdir(parents=True, exist_ok=True)

    dictConfig(loggingConfig)
    return logging.getLogger()
