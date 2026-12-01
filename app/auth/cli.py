"""User management commands.

    flask users create <username> <email> [--role annotator|admin]
    flask users set-password <username>
    flask users deactivate <username>
    flask users activate <username>
    flask users list
"""
import click
from flask import current_app
from flask.cli import AppGroup
from werkzeug.security import generate_password_hash

users_cli = AppGroup('users', help='Manage annotator and admin accounts.')


def _get_user(username):
    from app.models import User
    user = current_app.db_session.query(User).filter_by(username=username).first()
    if user is None:
        raise click.ClickException(f'No user named {username!r}.')
    return user


@users_cli.command('create')
@click.argument('username')
@click.argument('email')
@click.option('--role', type=click.Choice(['annotator', 'admin']),
              default='annotator', show_default=True)
@click.password_option()
def create(username, email, role, password):
    """Create a new account."""
    from app.models import User
    session = current_app.db_session
    if session.query(User).filter(
        (User.username == username) | (User.email == email)
    ).first():
        raise click.ClickException('A user with this username or email already exists.')
    session.add(User(
        username=username, email=email, role=role, is_active=True,
        password_hash=generate_password_hash(password),
    ))
    session.commit()
    click.echo(f'Created {role} {username!r}.')


@users_cli.command('set-password')
@click.argument('username')
@click.password_option()
def set_password(username, password):
    """Set a new password for an existing account."""
    user = _get_user(username)
    user.password_hash = generate_password_hash(password)
    current_app.db_session.commit()
    click.echo(f'Password updated for {username!r}.')


@users_cli.command('deactivate')
@click.argument('username')
def deactivate(username):
    """Block an account from logging in (its drafts are kept)."""
    user = _get_user(username)
    user.is_active = False
    current_app.db_session.commit()
    click.echo(f'{username!r} deactivated.')


@users_cli.command('activate')
@click.argument('username')
def activate(username):
    """Re-enable a deactivated account."""
    user = _get_user(username)
    user.is_active = True
    current_app.db_session.commit()
    click.echo(f'{username!r} activated.')


@users_cli.command('list')
def list_users():
    """List all accounts."""
    from app.models import User
    for u in current_app.db_session.query(User).order_by(User.id):
        state = 'active' if u.is_active else 'inactive'
        click.echo(f'{u.id:>3}  {u.username:<20} {u.role:<10} {state:<8} {u.email}')
