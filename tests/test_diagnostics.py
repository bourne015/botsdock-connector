import subprocess
import json
import pytest
from botsdock_connector.cli import AgentConnectorMux, build_parser
from botsdock_connector.diagnostics import doctor


async def test_review_is_read_only_and_workspace_scoped(tmp_path):
    def git(*args):
        subprocess.run(['git', *args], cwd=tmp_path, check=True, capture_output=True)
    git('init')
    path = tmp_path / 'code'
    path.write_text('old\n')
    git('add', 'code')
    git('-c', 'user.name=test', '-c', 'user.email=test@example.invalid', 'commit', '-m', 'initial')
    path.write_text('new\n')
    mux = AgentConnectorMux({})
    request = dict(type='connector.git_review', request_id='test', payload={'cwd': str(tmp_path)})
    assert (await mux.handle_backend_message(request))['status'] == 'error'
    mux.workspace_paths.add(str(tmp_path.resolve()))
    result = await mux.handle_backend_message(request)
    assert '+new' in result['payload']['diff']
    assert path.read_text() == 'new\n'


def test_doctor_never_prints_token(monkeypatch, tmp_path, capsys):
    from botsdock_connector import diagnostics
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setattr(diagnostics, 'load_saved_connectors', lambda **kwargs: ['dummy-secret'])
    monkeypatch.setattr(diagnostics, 'urlopen', lambda *args, **kwargs: (_ for _ in ()).throw(OSError()))
    args = build_parser().parse_args(['doctor', '--json'])
    assert doctor(args) == 1
    raw = capsys.readouterr().out
    assert 'dummy-secret' not in raw
    assert json.loads(raw)['registrations'] == 1


async def test_recover_codex_leaves_claude_running(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from botsdock_connector.event_outbox import EventOutbox
    monkeypatch.setenv('HOME', str(tmp_path))
    original = object()
    runtimes = {'codex': {'app_server': SimpleNamespace(is_alive=lambda: False),
                           'restart': lambda: ('new', SimpleNamespace(is_alive=lambda: True), {})},
                'claude_code': {'connector': original}}
    mux = AgentConnectorMux(runtimes)
    mux.outbox = EventOutbox('test', 'm')
    for provider in runtimes:
        mux.outbox.put_nowait(dict(type='app_server.event', provider=provider, event_type='turn.started',
                                   turn_id=provider, thread_id='test'))
    await mux.recover_codex()
    await mux.recover_codex()
    assert runtimes['claude_code']['connector'] is original
    assert runtimes['codex']['connector'] == 'new'
    assert [v['turn_id'] for v in mux.outbox.pending()] == ['codex']
    mux.outbox.close()
