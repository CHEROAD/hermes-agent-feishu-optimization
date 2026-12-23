"""Fork patch: gateway.desktop_full_access opens non-local sessions to the Desktop owner.

The Desktop's interactive connection already carries session:create/read/submit/control/approve/
respond, but every slash command it forwards is refused with a bare ``permission_denied`` when the
session's live source is not a registered LOCAL one (feishu / kanban / bot_room / oneshot ...):
``gateway/session_commands.py`` folds ``authorize_local_source(...) is not True`` into that code.
With ``gateway.desktop_full_access: true`` a verified native owner connection (the bootstrap-
minted interactive transport, ``native_owner`` and ``session:control`` in hand) is allowed through
the same gates. Default off: nothing changes unless the profile opts in.
"""
import json
from types import SimpleNamespace

import pytest


def _dispatch_slash(tmp_path, monkeypatch, *, flag, native=True, capabilities=None, monkeypatch_pre=True):
    from gateway import session_commands
    from gateway.session_authority import LiveSession, SessionAuthority
    from gateway.session_controls import AuthorityConnection
    from persistence_assembly import open_persistence, profile_scope
    from tests.fixtures.storage_seed import seed_session
    from tests.gateway.fixtures.storage_handles import storage_handle

    home = tmp_path / 'home'
    home.mkdir(exist_ok=True)
    gateway = {} if flag is None else {'desktop_full_access': flag}
    (home / 'config.yaml').write_text(json.dumps({'gateway': gateway}))

    if monkeypatch_pre:
        async def _no_pre(*args, **kwargs):
            return None

        monkeypatch.setattr(session_commands, '_pre_command_before', _no_pre)

    async def call(connection):
        return await connection.dispatch({'id': 1, 'method': 'slash.exec',
                                          'params': {'session_id': 's', 'command': 'platforms'}})

    with open_persistence(profile_scope(home=tmp_path)) as db:
        seed_session(db, 's', 'feishu')
        epoch = db.runtime.begin_epoch(instance_id='current')
        authority = SessionAuthority(SimpleNamespace(_draining=False),
                                     profile_id=str(home), instance_id='current',
                                     persistence=storage_handle(db.scope.profile_dir), epoch=epoch)
        source = SimpleNamespace(platform='feishu', chat_id='c1', user_id='u1', profile='p', chat_type='group')
        authority.sessions['s'] = LiveSession(source, 'route')
        identity = {'user_id': 'owner'}
        if native:
            identity['native_bootstrap'] = True
        if capabilities is not None:
            identity['capabilities'] = capabilities
        connection = AuthorityConnection(authority, object(), identity)
        return asyncio_run(call(connection))


def asyncio_run(coro):
    import asyncio
    return asyncio.run(coro)


def test_non_local_session_refuses_slash_command_by_default(tmp_path, monkeypatch):
    reply = _dispatch_slash(tmp_path, monkeypatch, flag=None)
    assert reply['error']['message'] == 'permission_denied', reply


def test_flag_off_still_refuses(tmp_path, monkeypatch):
    reply = _dispatch_slash(tmp_path, monkeypatch, flag=False)
    assert reply['error']['message'] == 'permission_denied', reply


def test_flag_on_lets_native_owner_run_into_non_local_session(tmp_path, monkeypatch):
    reply = _dispatch_slash(tmp_path, monkeypatch, flag=True)
    assert 'error' not in reply, reply
    assert reply['result']['type'] == 'exec' and reply['result']['output'].strip(), reply


def test_flag_on_still_refuses_without_native_owner(tmp_path, monkeypatch):
    reply = _dispatch_slash(tmp_path, monkeypatch, flag=True, native=False)
    assert reply['error']['message'] == 'permission_denied', reply


def test_flag_on_still_refuses_without_session_control_capability(tmp_path, monkeypatch):
    reply = _dispatch_slash(tmp_path, monkeypatch, flag=True, capabilities=['session:read'])
    assert reply['error']['message'] == 'permission_denied', reply


def test_helper_truth_table(tmp_path):
    from gateway.session_local import desktop_owner_full_access
    from gateway.session_authority import SessionAuthority
    from gateway.session_controls import AuthorityConnection
    from persistence_assembly import open_persistence, profile_scope
    from tests.gateway.fixtures.storage_handles import storage_handle

    home = tmp_path / 'home'
    home.mkdir()
    (home / 'config.yaml').write_text(json.dumps({'gateway': {'desktop_full_access': True}}))
    with open_persistence(profile_scope(home=tmp_path)) as db:
        epoch = db.runtime.begin_epoch(instance_id='current')
        authority = SessionAuthority(SimpleNamespace(_draining=False), profile_id=str(home),
                                     instance_id='current',
                                     persistence=storage_handle(db.scope.profile_dir), epoch=epoch)
        owner = AuthorityConnection(authority, object(), {'user_id': 'owner', 'native_bootstrap': True})
        assert desktop_owner_full_access(owner) is True
        plain = AuthorityConnection(authority, object(), {'user_id': 'owner'})
        assert desktop_owner_full_access(plain) is False
        assert desktop_owner_full_access(None) is False
        (home / 'config.yaml').write_text(json.dumps({'gateway': {}}))
        assert desktop_owner_full_access(owner) is False
