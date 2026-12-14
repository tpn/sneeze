import errno
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from sneeze import runlog

pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows CRT")


@pytest.mark.parametrize("code", [5, 32, 33])
def test_retry_transient_sharing_violation(tmp_path, monkeypatch, code):
    replace = os.replace
    attempts = 0

    def transient_replace(*args):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            error = PermissionError("sharing violation")
            error.winerror = code
            raise error
        replace(*args)

    monkeypatch.setattr(os, "replace", transient_replace)
    monkeypatch.setattr(runlog, "SNEEZE_RUN_DIR", str(tmp_path))
    runlog.CommandRunContext(["sne"], repo_root=None).finish(0)
    assert attempts == 2
    assert len(runlog.load_run_instances([runlog.get_run_log_path()])) == 1


def test_competing_writers(tmp_path):
    def write(index):
        runlog.CommandRunContext(
            ["sne", str(index)], command=str(index), repo_root=None
        ).finish(0)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(runlog, "SNEEZE_RUN_DIR", str(tmp_path))
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(write, range(12)))
        path = runlog.get_run_log_path()
        entries = runlog.load_run_instances([path])
        assert sorted(int(e.command) for e in entries) == list(range(12))


def test_legacy_lock_is_respected(tmp_path, monkeypatch):
    path = tmp_path / "runs.json"
    lock = tmp_path / "runs.json.lock"
    lock.write_text("busy")
    monkeypatch.setattr(runlog, "_LOCK_TIMEOUT_S", 0)
    with pytest.raises(runlog.RunLogError, match="timed out.*no writer"):
        runlog._acquire_run_log_lock(path)
    assert lock.read_text() == "busy"


def test_lock_can_disappear_during_access_denial(tmp_path, monkeypatch):
    real_open = os.open
    calls = 0

    def open_after_release(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise PermissionError(errno.EACCES, "delete pending")
        return real_open(*args, **kwargs)

    monkeypatch.setattr(os, "open", open_after_release)
    held = runlog._acquire_run_log_lock(tmp_path / "history.json")
    runlog._release_run_log_lock(held)
    assert calls == 2


@pytest.mark.parametrize("visible", [False, True])
def test_persistent_access_denial(tmp_path, monkeypatch, visible):
    def deny(*args):
        raise PermissionError(errno.EACCES, "permission denied")

    elapsed = 0

    def advance(_):
        nonlocal elapsed
        elapsed += 1

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", deny)
        patch.setattr(os.path, "lexists", lambda _: visible)
        patch.setattr(runlog, "_LOCK_TIMEOUT_S", 5)
        patch.setattr(runlog.time, "monotonic", lambda: elapsed)
        patch.setattr(runlog.time, "sleep", advance)
        with pytest.raises(runlog.RunLogError) as caught:
            runlog._acquire_run_log_lock(tmp_path / "history.json")
    assert ("timed out" in str(caught.value)) is visible
    assert elapsed == (5 if visible else 1)


def test_process_exit_releases_lock(tmp_path):
    path = tmp_path / "runs.json"
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import os, sys; from sneeze import runlog; "
            "lock = runlog._acquire_run_log_lock(sys.argv[1]); os._exit(0)",
            str(path),
        ],
        check=True,
    )
    assert not (tmp_path / "runs.json.lock").exists()
    held = runlog._acquire_run_log_lock(path)
    runlog._release_run_log_lock(held)


def test_competing_processes(tmp_path):
    code = """
import sys
from sneeze import runlog
runlog.SNEEZE_RUN_DIR = sys.argv[1]
for i in range(5):
    name = sys.argv[2] + str(i)
    runlog.CommandRunContext(
        ["sne", name], command=name, repo_root=None
    ).finish(0)
"""
    writers = [
        subprocess.Popen([sys.executable, "-c", code, str(tmp_path), name])
        for name in "abcd"
    ]
    assert [p.wait(timeout=45) for p in writers] == [0] * 4
    path = runlog.get_run_log_path(run_dir=str(tmp_path))
    entries = runlog.load_run_instances([path])
    assert sorted(e.command for e in entries) == [
        f"{name}{i}" for name in "abcd" for i in range(5)
    ]
