"""Signal handling without a database."""
import signal

import chmig.cli as cli
from chmig.apply import Applier


def _args(*argv):
    return cli.build_parser().parse_args(["--source", "x", "--target", "y", *argv])


def test_graceful_stop_only_for_long_running_commands():
    assert cli.graceful_stop(_args("run"))
    assert cli.graceful_stop(_args("sync"))
    for argv in (("sync", "--once"), ("copy",), ("setup",), ("cutover",), ("verify",), ("status",)):
        assert not cli.graceful_stop(_args(*argv)), argv


def test_sigterm_handler_matches_command(monkeypatch):
    monkeypatch.setattr(cli, "_tables", lambda *a: (_ for _ in ()).throw(RuntimeError("no db")))
    cli.main(["--source", "x", "--target", "y", "copy"])  # fails fast: no database
    # Not SIG_DFL: the kernel ignores default-action signals sent to PID 1.
    assert signal.getsignal(signal.SIGTERM) is cli._exit_on_sigterm
    cli.main(["--source", "x", "--target", "y", "sync"])
    handler = signal.getsignal(signal.SIGTERM)
    assert handler not in (signal.SIG_DFL, cli._exit_on_sigterm)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)


def test_one_shot_sigterm_exits(tmp_path):
    """SIGTERM ends a one-shot command blocked in Python with exit 143."""
    import os, subprocess, sys, time
    code = (
        "import signal, time, chmig.cli as c\n"
        "signal.signal(signal.SIGTERM, c._exit_on_sigterm)\n"
        "print('ready', flush=True)\n"
        "time.sleep(30)\n"
    )
    p = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline().strip() == "ready"
    p.send_signal(signal.SIGTERM)
    assert p.wait(timeout=5) == 143


def test_ctrl_c_in_sync_stops_run(monkeypatch):
    """Ctrl-C inside the continuous sync must end `chmig run`, not restart sync."""
    calls = {"sync": 0}

    class FakeApplier:
        def __init__(self, *a, **k):
            pass

        def run_forever(self, **k):
            calls["sync"] += 1
            raise KeyboardInterrupt

        def close(self):
            pass

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(cli, "Applier", FakeApplier)
    monkeypatch.setattr(cli.psycopg, "connect", lambda *a, **k: FakeConn())
    monkeypatch.setattr(cli, "_tables", lambda *a: [])
    monkeypatch.setattr(cli.target, "get_state",
                        lambda dst, k, default=None: "replicating" if k == "phase" else default)
    cli.STOP.clear()
    assert cli.cmd_run(_args("run")) == 0
    assert calls["sync"] == 1
    cli.STOP.clear()
    assert Applier  # imported module still intact
