"""Tiny replacement for leftover debugging print() calls: same signature,
goes to the module's logger at DEBUG level instead of stdout."""
import logging


def make_debug(name: str):
    logger = logging.getLogger(f"diachronicon.{name}")

    def debug(*args, sep=' ', **_kwargs):
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(sep.join(str(a) for a in args))

    return debug
