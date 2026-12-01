"""flask users … commands."""
from werkzeug.security import check_password_hash


def test_create_list_password_deactivate(app):
    from app.models import User
    runner = app.test_cli_runner()

    r = runner.invoke(args=['users', 'create', 'anna', 'anna@example.org',
                            '--role', 'annotator', '--password', 'secret1'])
    assert r.exit_code == 0, r.output
    user = app.db_session.query(User).filter_by(username='anna').one()
    assert user.role == 'annotator' and check_password_hash(user.password_hash, 'secret1')

    r = runner.invoke(args=['users', 'create', 'anna', 'x@example.org', '--password', 'p'])
    assert r.exit_code != 0

    r = runner.invoke(args=['users', 'set-password', 'anna', '--password', 'secret2'])
    assert r.exit_code == 0
    app.db_session.expire_all()
    assert check_password_hash(
        app.db_session.query(User).filter_by(username='anna').one().password_hash, 'secret2')

    assert runner.invoke(args=['users', 'deactivate', 'anna']).exit_code == 0
    app.db_session.expire_all()
    assert not app.db_session.query(User).filter_by(username='anna').one().is_active

    r = runner.invoke(args=['users', 'list'])
    assert 'anna' in r.output and 'inactive' in r.output
