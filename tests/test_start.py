"""Background jobs: start, poll, wait, terminate, cancel, record."""

from __future__ import annotations

import contextlib
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from hostlib import JobHandle, JobResult, JobSpec, JobStarted, job_start
from hostlib.proc.start import PIPE_HELD_ERROR
from hostlib.sink import FileSink, NullSink, SinkBase, TeeSink

PYTHON: str = sys.executable

# A program that starts a child sharing its output pipes, prints the child's pid,
# and then sleeps or exits. The child is what a shell's background job is.
CHILD_SLEEPS: str = "import time; time.sleep(60)"
CHILD_IGNORES_TERM: str = "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"


def python_spec(code: str, **kwargs: Any) -> JobSpec:
    return JobSpec([PYTHON, "-c", code], **kwargs)


def parent_code(childCode: str = CHILD_SLEEPS, parentSleep: float = 60, childSession: bool = False) -> str:
    return (
        "import subprocess, sys, time\n"
        f"child = subprocess.Popen([sys.executable, '-c', {childCode!r}], start_new_session={childSession})\n"
        "time.sleep(0.3)\n"
        "print(child.pid, flush=True)\n"
        f"time.sleep({parentSleep})\n"
    )


class FirstLine(SinkBase):
    """Collect standard output so a test can read the child's pid while the job runs."""

    def __init__(self) -> None:
        self.text: str = ""

    def stdout_write(self, text: str) -> None:
        self.text += text

    def pid_await(self, limit: float = 10.0) -> int:
        deadline: float = time.monotonic() + limit
        while "\n" not in self.text:
            assert time.monotonic() < deadline, "the program never printed its child's pid"
            time.sleep(0.02)
        return int(self.text.splitlines()[0])


def process_isGone(pid: int) -> bool:
    """True when no live process has this pid: it is absent, or a zombie awaiting its reaper."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] == "Z"
    except OSError:
        return False


def process_awaitGone(pid: int, limit: float = 5.0) -> bool:
    deadline: float = time.monotonic() + limit
    while time.monotonic() < deadline:
        if process_isGone(pid):
            return True
        time.sleep(0.05)
    return False


def process_kill(pid: int) -> None:
    with contextlib.suppress(ProcessLookupError):
        os.kill(pid, signal.SIGKILL)


def test_start_returnsAtOnce_thenPollAndWait() -> None:
    started: float = time.monotonic()
    handle: JobHandle = job_start(python_spec("import time; time.sleep(0.4); print('done')"))
    assert time.monotonic() - started < 0.3
    assert handle.pid > 0
    assert handle.poll() is None and handle.result() is None
    assert handle.wait(timeout=0.05) is None
    result: JobResult | None = handle.wait()
    assert result is not None and result.status is True and result.stdout == "done\n"
    assert handle.poll() == 0
    assert handle.result() is result


def test_start_resultBuiltOnce_sinkEndedOnce() -> None:
    endedCount: list[int] = []

    class Count(NullSink):
        def ended(self, result: JobResult) -> None:
            endedCount.append(result.returncode or 0)

    handle: JobHandle = job_start(python_spec("print('x')"), sink=Count())
    first: JobResult | None = handle.wait()
    second: JobResult | None = handle.result()
    third: JobResult | None = handle.wait()
    assert first is second is third
    assert endedCount == [0]


def test_start_terminate_recordsTimedOut() -> None:
    handle: JobHandle = job_start(python_spec("import time; print('up', flush=True); time.sleep(30)"))
    time.sleep(0.3)
    result: JobResult = handle.terminate(grace=1.0)
    assert result.timedOut is True and result.status is False
    assert result.errors == ["terminated"]
    assert result.stdout == "up\n"
    assert handle.poll() is not None


def test_start_terminate_killsAfterGrace() -> None:
    code: str = (
        "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('ignoring', flush=True)\n"
        "while True: time.sleep(0.1)"
    )
    handle: JobHandle = job_start(python_spec(code))
    time.sleep(0.4)
    started: float = time.monotonic()
    result: JobResult = handle.terminate(grace=0.3)
    assert time.monotonic() - started < 5
    assert result.returncode == -9 and result.timedOut is True


def test_start_terminate_afterExitIsNotTimedOut() -> None:
    handle: JobHandle = job_start(python_spec("print('quick')"))
    handle.process.wait()
    result: JobResult = handle.terminate()
    assert result.timedOut is False and result.status is True and result.stdout == "quick\n"


def test_start_fileSinkWritesWhileRunning(tmp_path: Path) -> None:
    sink: FileSink = FileSink(tmp_path / "bg")
    handle: JobHandle = job_start(
        python_spec("import time; print('early', flush=True); time.sleep(0.6)"), sink=sink
    )
    time.sleep(0.3)
    assert (tmp_path / "bg-stdout").read_text() == "early\n"
    assert not (tmp_path / "bg-returncode").exists()
    handle.wait()
    assert (tmp_path / "bg-returncode").read_text() == "0\n"


def test_start_toRecord_namesLogs(tmp_path: Path) -> None:
    sink: TeeSink = TeeSink(NullSink(), FileSink(tmp_path / "x"))
    handle: JobHandle = job_start(python_spec("pass"), sink=sink)
    record: JobStarted = handle.toRecord()
    assert record.pid == handle.pid and record.argv[0] == PYTHON
    assert record.logs is not None and record.logs.cmd == str(tmp_path / "x-cmd")
    assert record.host.hostname and record.startedAt
    assert job_start(python_spec("pass")).toRecord().logs is None
    handle.wait()


def test_start_emptyArgvRaises() -> None:
    with pytest.raises(ValueError, match="argv is empty"):
        job_start(JobSpec([]))


def test_start_missingProgramRaisesOSError() -> None:
    with pytest.raises(OSError):
        job_start(JobSpec(["no_such_program_hostlib"]))


def test_start_newSession_leadsItsOwnSessionAndGroup() -> None:
    code: str = "import os; print(os.getsid(0) == os.getpid(), os.getpgrp() == os.getpid())"
    assert job_start(python_spec(code, newSession=True)).wait().stdout == "True True\n"
    assert job_start(python_spec(code)).wait().stdout == "False False\n"


def test_start_terminate_newSession_stopsTheWholeGroup() -> None:
    sink: FirstLine = FirstLine()
    handle: JobHandle = job_start(python_spec(parent_code(), newSession=True), sink=sink)
    childPid: int = sink.pid_await()
    started: float = time.monotonic()
    result: JobResult = handle.terminate(grace=1.0)
    assert time.monotonic() - started < 3
    assert result.timedOut is True and result.cancelled is False
    assert result.errors == ["terminated"]
    assert process_awaitGone(childPid)


def test_start_terminate_newSession_killsGroupMemberIgnoringTerm() -> None:
    sink: FirstLine = FirstLine()
    handle: JobHandle = job_start(python_spec(parent_code(CHILD_IGNORES_TERM), newSession=True), sink=sink)
    childPid: int = sink.pid_await()
    started: float = time.monotonic()
    result: JobResult = handle.terminate(grace=0.3, drain=2.0)
    assert time.monotonic() - started < 5
    assert result.errors == ["terminated"]
    assert process_awaitGone(childPid)


def test_start_terminate_withoutNewSession_reportsHeldOutputInsteadOfHanging() -> None:
    sink: FirstLine = FirstLine()
    handle: JobHandle = job_start(python_spec(parent_code()), sink=sink)
    childPid: int = sink.pid_await()
    try:
        started: float = time.monotonic()
        result: JobResult = handle.terminate(grace=1.0, drain=0.5)
        assert time.monotonic() - started < 4
        assert result.timedOut is True and result.status is False
        assert result.errors == ["terminated", PIPE_HELD_ERROR]
        assert result.stdout == f"{childPid}\n"
        assert not process_isGone(childPid)
    finally:
        process_kill(childPid)


def test_start_terminate_newSession_reportsChildThatLeftTheGroup() -> None:
    sink: FirstLine = FirstLine()
    handle: JobHandle = job_start(python_spec(parent_code(childSession=True), newSession=True), sink=sink)
    childPid: int = sink.pid_await()
    try:
        started: float = time.monotonic()
        result: JobResult = handle.terminate(grace=0.3, drain=0.5)
        assert time.monotonic() - started < 4
        assert result.errors == ["terminated", PIPE_HELD_ERROR]
        assert not process_isGone(childPid)
    finally:
        process_kill(childPid)


def test_start_terminate_afterProgramExit_stopsChildStillHoldingOutput() -> None:
    sink: FirstLine = FirstLine()
    handle: JobHandle = job_start(python_spec(parent_code(parentSleep=0), newSession=True), sink=sink)
    childPid: int = sink.pid_await()
    handle.process.wait()
    assert handle.wait(timeout=0.4) is None
    result: JobResult = handle.terminate(grace=0.5)
    assert result.timedOut is True and result.returncode == 0 and result.status is False
    assert result.errors == ["terminated"]
    assert process_awaitGone(childPid)


def test_start_cancel_recordsCancelledNotTimedOut() -> None:
    endedCount: list[bool] = []

    class Count(NullSink):
        def ended(self, result: JobResult) -> None:
            endedCount.append(result.cancelled)

    handle: JobHandle = job_start(
        python_spec("import time; print('up', flush=True); time.sleep(30)", newSession=True), sink=Count()
    )
    time.sleep(0.3)
    result: JobResult = handle.cancel(grace=1.0)
    assert result.cancelled is True and result.timedOut is False and result.status is False
    assert result.errors == ["cancelled"]
    assert result.returncode == -signal.SIGTERM and result.stdout == "up\n"
    assert handle.cancel() is result and handle.terminate() is result and handle.result() is result
    assert endedCount == [True]


def test_start_cancel_afterExitIsNotCancelled() -> None:
    handle: JobHandle = job_start(python_spec("print('quick')", newSession=True))
    handle.process.wait()
    result: JobResult = handle.cancel()
    assert result.cancelled is False and result.status is True and result.stdout == "quick\n"
