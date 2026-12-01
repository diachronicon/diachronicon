from functools import wraps

from flask import abort
from flask_login import current_user, login_required  # noqa: F401  (re-exported)

STAFF_ROLES = ('annotator', 'admin')


def is_staff() -> bool:
    """True for logged-in annotators and admins (they may see unpublished data)."""
    return bool(
        current_user
        and current_user.is_authenticated
        and getattr(current_user, 'role', None) in STAFF_ROLES
    )


def annotator_required(f):
    """Restrict a view to annotators and admins.

    Apply *after* @login_required so that unauthenticated users are sent to
    the login page rather than receiving a bare 403.
    """
    @wraps(f)
    def decorated(*args, **kwargs):
        if not current_user.is_authenticated:
            abort(401)
        if current_user.role not in STAFF_ROLES:
            abort(403)
        return f(*args, **kwargs)
    return decorated


def admin_required(f):
    """Restrict a view to admins only. Apply *after* @login_required."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not current_user.is_authenticated:
            abort(401)
        if current_user.role != 'admin':
            abort(403)
        return f(*args, **kwargs)
    return decorated
