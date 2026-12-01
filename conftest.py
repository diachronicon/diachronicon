"""Root conftest: test isolation.

Every test runs against a *copy* of the seed database (``diachronicon.db``,
migrated to head), never the real file. The environment is set before ``app``
or ``config`` is imported, so even module-level code sees the copy.
"""
import os
import shutil
import sys
import tempfile

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

SEED_DB = os.path.join(ROOT, 'diachronicon.db')
_TMP = tempfile.mkdtemp(prefix='diachronicon-tests-')
MIGRATED_SEED = os.path.join(_TMP, 'seed.db')

os.environ['DATABASE_URL'] = 'sqlite:///' + os.path.join(_TMP, 'default.db')
os.environ['FLASK_LOGGING_FILE'] = ''
os.environ['LOG_LEVEL'] = 'WARNING'
os.environ['SECRET_KEY'] = 'test-secret'
os.environ['EMBED_ON_PUBLISH'] = '0'
os.environ['ANNOTATION_LLM_ENABLED'] = '0'
os.environ['ANNOTATION_REQUIRE_REVIEW'] = '0'
os.environ.setdefault('HF_HUB_OFFLINE', '1')


def _migrate(path: str) -> None:
    from alembic import command
    from alembic.config import Config as AlembicConfig

    cfg = AlembicConfig(os.path.join(ROOT, 'migrations', 'alembic.ini'))
    cfg.set_main_option('script_location', os.path.join(ROOT, 'migrations'))
    cfg.set_main_option('sqlalchemy.url', 'sqlite:///' + path)
    command.upgrade(cfg, 'head')


shutil.copyfile(SEED_DB, MIGRATED_SEED)
_migrate(MIGRATED_SEED)
shutil.copyfile(MIGRATED_SEED, os.path.join(_TMP, 'default.db'))

import pytest  # noqa: E402


def fresh_db_uri(tmp_dir) -> str:
    path = os.path.join(str(tmp_dir), 'diachronicon.db')
    shutil.copyfile(MIGRATED_SEED, path)
    return 'sqlite:///' + path


@pytest.fixture
def db_uri(tmp_path):
    """URI of a fresh, migrated copy of the seed database."""
    return fresh_db_uri(tmp_path)


@pytest.fixture
def make_app():
    """Build an app on a given DB URI with optional config overrides."""
    from config import TestConfig
    from app import create_app

    def _make(uri, **overrides):
        cfg = type('Cfg', (TestConfig,), dict(SQLALCHEMY_DATABASE_URI=uri, **overrides))
        return create_app(test_config_obj=cfg)

    return _make


@pytest.fixture
def app(make_app, db_uri):
    application = make_app(db_uri)
    yield application
    application.db_session.remove()


def _add_user(app, username, role):
    from werkzeug.security import generate_password_hash
    from app.models import User

    session = app.db_session
    user = session.query(User).filter_by(username=username).first()
    if user is None:
        user = User(username=username, email=f'{username}@example.org', role=role,
                    password_hash=generate_password_hash('pass'), is_active=True)
        session.add(user)
        session.commit()
    return user.id


def _logged_in_client(app, user_id):
    client = app.test_client()
    with client.session_transaction() as sess:
        sess['_user_id'] = str(user_id)
        sess['_fresh'] = True
    return client


@pytest.fixture
def annotator_id(app):
    return _add_user(app, 'annotator1', 'annotator')


@pytest.fixture
def other_annotator_id(app):
    return _add_user(app, 'annotator2', 'annotator')


@pytest.fixture
def admin_id(app):
    return _add_user(app, 'admin_test', 'admin')


@pytest.fixture
def client(app):
    return app.test_client()


@pytest.fixture
def annotator(app, annotator_id):
    return _logged_in_client(app, annotator_id)


@pytest.fixture
def other_annotator(app, other_annotator_id):
    return _logged_in_client(app, other_annotator_id)


@pytest.fixture
def admin(app, admin_id):
    return _logged_in_client(app, admin_id)
