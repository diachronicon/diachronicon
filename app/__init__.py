import json
import logging
import os

from flask import Flask, send_from_directory
from flask_login import LoginManager
from flask_wtf.csrf import CSRFProtect

from config import Config, loggingConfig
import app.logging_utils as logging_utils

logger = logging_utils.init_logger(Config.LOGGING_FILE, loggingConfig)

login_manager = LoginManager()
csrf = CSRFProtect()


def _from_json(value):
    """Parse a JSON string in a template: {{ draft.form_data | from_json }}"""
    if not value:
        return {}
    try:
        return json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return {}


def create_app(test_config_obj=None, remove_wsgi_logger=False):
    app = Flask(__name__)

    if test_config_obj is None:
        app.config.from_object(Config)
    else:
        app.config.from_object(test_config_obj)

    if not app.config.get('SECRET_KEY'):
        if app.debug or app.testing or os.environ.get('FLASK_DEBUG') == '1':
            app.config['SECRET_KEY'] = app.config['DEV_SECRET_KEY']
        else:
            raise RuntimeError(
                'SECRET_KEY is not set. Export SECRET_KEY (any long random '
                'string) or run with FLASK_DEBUG=1 for local development.'
            )

    if app.config.get('PROXY_FIX'):
        from werkzeug.middleware.proxy_fix import ProxyFix
        app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)

    if remove_wsgi_logger:
        logger.removeHandler('wsgi')

    # ------------------------------------------------------------------
    # Database: bound to *this* app's config (tests get their own DB)
    # ------------------------------------------------------------------
    import app.database as database
    engine, db_session = database.init_database(
        app.config['SQLALCHEMY_DATABASE_URI'],
        echo=app.config.get('SQLALCHEMY_ECHO', False),
    )
    app.engine = engine
    app.db_session = db_session

    @app.teardown_appcontext
    def shutdown_session(exception=None):
        app.db_session.remove()

    # ------------------------------------------------------------------
    # Flask-Login
    # ------------------------------------------------------------------
    login_manager.init_app(app)
    login_manager.login_view = 'auth.login'
    login_manager.login_message = 'Пожалуйста, войдите для доступа к этой странице.'
    login_manager.login_message_category = 'warning'

    @login_manager.user_loader
    def load_user(user_id):
        from app.models import User
        user = app.db_session.get(User, int(user_id))
        if user is not None and not user.is_active:
            return None
        return user

    # ------------------------------------------------------------------
    # CSRF protection (forms + X-CSRFToken header on JSON fetch() calls)
    # ------------------------------------------------------------------
    csrf.init_app(app)

    app.jinja_env.filters['from_json'] = _from_json
    # Missing values (NULL columns) render as empty, never as the text "None"
    app.jinja_env.finalize = lambda value: '' if value is None else value

    @app.context_processor
    def inject_globals():
        from datetime import datetime
        from app.auth.utils import is_staff
        return dict(
            year=datetime.now().year,
            is_staff=is_staff(),
            llm_enabled=app.config.get('ANNOTATION_LLM_ENABLED', False),
        )

    # ------------------------------------------------------------------
    # Blueprints
    # ------------------------------------------------------------------
    from app.auth import bp as auth_bp
    app.register_blueprint(auth_bp)

    from app.main import bp as main_bp
    app.register_blueprint(main_bp)

    from app.search import bp as search_bp
    app.register_blueprint(search_bp)

    from app.errors import bp as errors_bp
    app.register_blueprint(errors_bp)

    from app.annotation import bp as annotation_bp
    app.register_blueprint(annotation_bp)

    # ------------------------------------------------------------------
    # CLI commands
    # ------------------------------------------------------------------
    from app.search.cli import embeddings_cli
    app.cli.add_command(embeddings_cli)

    from app.auth.cli import users_cli
    app.cli.add_command(users_cli)

    @app.route('/vendor/plotly.min.js')
    def plotly_js():
        # plotly.js bundled with the installed plotly package: always the
        # version the server-side figure JSON was produced for
        import plotly
        return send_from_directory(
            os.path.join(os.path.dirname(plotly.__file__), 'package_data'),
            'plotly.min.js', max_age=7 * 24 * 3600)

    @app.route('/favicon.ico')
    def favicon():
        return send_from_directory(os.path.join(app.static_folder, 'logo'),
                                   'logo_circle.png', mimetype='image/png')

    return app


from app import models  # noqa: E402, F401
