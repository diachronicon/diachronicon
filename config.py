import os

basedir = os.path.abspath(os.path.dirname(__file__))


def _env_flag(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in ('1', 'true', 'yes', 'on')


class Config(object):
    BASEDIR = basedir

    # Required in production (see create_app); the dev fallback is only used
    # when FLASK_DEBUG / TESTING is on.
    SECRET_KEY = os.environ.get('SECRET_KEY')
    DEV_SECRET_KEY = 'diachronicon-dev-only-secret'

    SQLALCHEMY_DATABASE_URI = (
        os.environ.get('DATABASE_URL')
        or 'sqlite:///' + os.path.join(basedir, 'diachronicon.db')
    )
    SQLALCHEMY_ECHO = os.environ.get('SQLALCHEMY_ECHO') == 'debug'

    # Behind a reverse proxy (Docker image): trust X-Forwarded-* headers
    PROXY_FIX = _env_flag('PROXY_FIX', False)
    SESSION_COOKIE_SECURE = _env_flag('SESSION_COOKIE_SECURE', False)
    REMEMBER_COOKIE_SECURE = SESSION_COOKIE_SECURE
    SESSION_COOKIE_SAMESITE = 'Lax'
    REMEMBER_COOKIE_SAMESITE = 'Lax'

    JINJA_OPTIONS = {
        'trim_blocks': True,
        'lstrip_blocks': True,
    }

    # Empty string → log to stderr only (what the Docker image uses)
    LOGGING_FILE = os.environ.get(
        'FLASK_LOGGING_FILE', os.path.join(basedir, 'logs', 'base.log')
    )
    LOG_LEVEL = os.environ.get('LOG_LEVEL', 'INFO').upper()

    # ------------------------------------------------------------------
    # Semantic / vector search
    # ------------------------------------------------------------------
    # The model (paraphrase-multilingual-mpnet-base-v2, int8 ONNX) is chosen in
    # app/search/embedding_model.py; override with EMBEDDING_MODEL /
    # EMBEDDING_ONNX_FILE in the environment.
    # Recompute a construction's embeddings right after it is published.
    EMBED_ON_PUBLISH = _env_flag('EMBED_ON_PUBLISH', True)

    # ------------------------------------------------------------------
    # Annotation tool
    # ------------------------------------------------------------------
    # LLM-assisted annotation is kept in the code base but switched off.
    ANNOTATION_LLM_ENABLED = _env_flag('ANNOTATION_LLM_ENABLED', False)
    # False: "submit" publishes immediately.
    # True:  "submit" puts the draft in the 'submitted' state for admin review.
    ANNOTATION_REQUIRE_REVIEW = _env_flag('ANNOTATION_REQUIRE_REVIEW', False)

    OPENAI_DEFAULT_MODEL = os.environ.get('OPENAI_DEFAULT_MODEL') or 'gpt-4o'
    ANTHROPIC_DEFAULT_MODEL = (
        os.environ.get('ANTHROPIC_DEFAULT_MODEL') or 'claude-sonnet-4-5-20251001'
    )


class TestConfig(Config):
    TESTING = True
    SECRET_KEY = 'test-secret'
    WTF_CSRF_ENABLED = False
    SQLALCHEMY_ECHO = False
    SQLALCHEMY_DATABASE_URI = 'sqlite:///:memory:'
    EMBED_ON_PUBLISH = False


def make_logging_config(logging_file: str, level: str = 'INFO') -> dict:
    handlers = {
        'wsgi': {
            'class': 'logging.StreamHandler',
            'stream': 'ext://flask.logging.wsgi_errors_stream',
            'formatter': 'default',
        },
    }
    if logging_file:
        handlers['file'] = {
            'class': 'logging.handlers.RotatingFileHandler',
            'filename': logging_file,
            'encoding': 'utf-8',
            'maxBytes': 8 * 2 ** 20,   # 8 MB
            'backupCount': 5,
            'formatter': 'default',
            'level': 'INFO',
        }
    return {
        'version': 1,
        'disable_existing_loggers': False,
        'formatters': {
            'default': {
                'format': '[%(asctime)s] %(levelname)s in %(module)s: %(message)s',
            }
        },
        'handlers': handlers,
        'root': {
            'level': level,
            'handlers': list(handlers),
        },
    }


loggingConfig = make_logging_config(Config.LOGGING_FILE, Config.LOG_LEVEL)
