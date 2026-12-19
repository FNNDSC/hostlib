"""Starting a job and holding on to it.

``job_start`` launches the program and returns a ``JobHandle`` at once. The handle's
reader threads drain both output pipes from the first moment, feeding the sink, so a
background job can never stall on a full pipe. ``wait`` and ``result`` turn the
handle into the same ``JobResult`` a foreground run returns, exactly once.

A job started with ``JobSpec.newSession`` leads its own process group, and stopping
it, by ``terminate`` or ``cancel``, signals the whole group: a shell and everything
the shell started. Stopping never waits without bound. A process that left the
group and still holds the job's output open is reported in the record's ``errors``
instead of being waited for.

Key components:
    - job_start: launch, return a handle
    - JobHandle: pid, poll, wait, terminate, cancel, result, toRecord

Typical usage:
    handle = job_start(JobSpec(["sleep", "30"]), sink=FileSink("/out/run"))
    handle.poll()        # None while running
    handle.wait()        # the JobResult

Dependencies:
    - hostlib.models, hostlib.sink, hostlib.facts, hostlib.proc.streams
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import threading
import time

from hostlib.facts.facts import facts, timestamp_now
from hostlib.models.facts import HostFacts
from hostlib.models.proc import JobLogs, JobResult, JobSpec, JobStarted
from hostlib.proc.streams import StreamReader
from hostlib.sink.file import FileSink
from hostlib.sink.null import NullSink
from hostlib.sink.protocol import JobSink
from hostlib.sink.tee import TeeSink

TERMINATE_GRACE: float = 2.0
DRAIN_LIMIT: float = 2.0
DRAIN_SETTLE: float = 0.2
PIPE_HELD_ERROR: str = "output incomplete: a process outside the job still holds its output open"


def environment_build(extra: dict[str, str] | None) -> dict[str, str] | None:
    """The caller's environment with ``extra`` laid over it; ``None`` when nothing is added."""
    if not extra:
        return None
    merged: dict[str, str] = dict(os.environ)
    merged.update(extra)
    return merged


def logs_find(sink: JobSink) -> JobLogs | None:
    """The file sink's log paths, if a file sink is attached directly or inside a tee."""
    if isinstance(sink, FileSink):
        return sink.logs
    if isinstance(sink, TeeSink):
        for inner in sink.sinks:
            found: JobLogs | None = logs_find(inner)
            if found is not None:
                return found
    return None


class JobHandle:
    """A running job.

    Attributes:
        spec: what was asked for.
        process: the process.
        sink: where its output goes.
        startedAt: when it started, ISO 8601.
        host: the host's facts at start.
        cwd: the working directory it runs in.

    Example:
        >>> handle = job_start(JobSpec(["true"]))
        >>> handle.wait().status
        True
    """

    def __init__(self, spec: JobSpec, process: subprocess.Popen[bytes], sink: JobSink, cwd: str) -> None:
        self.spec: JobSpec = spec
        self.process: subprocess.Popen[bytes] = process
        self.sink: JobSink = sink
        self.cwd: str = cwd
        self.startedAt: str = timestamp_now()
        self.startedClock: float = time.monotonic()
        self.host: HostFacts = facts(cwd)
        self.timedOut: bool = False
        self.cancelled: bool = False
        self.pipesHeld: bool = False
        self.resultRecord: JobResult | None = None
        self.resultLock: threading.Lock = threading.Lock()
        assert process.stdout is not None and process.stderr is not None
        self.stdoutReader: StreamReader = StreamReader(process.stdout, spec.encoding, sink.stdout_write)
        self.stderrReader: StreamReader = StreamReader(process.stderr, spec.encoding, sink.stderr_write)
        sink.began(list(spec.argv))
        self.stdoutReader.start()
        self.stderrReader.start()
        self.stdin_feed()

    def stdin_feed(self) -> None:
        """Write the spec's stdin text, if any, and close the pipe."""
        if self.process.stdin is None:
            return
        try:
            if self.spec.stdin is not None:
                self.process.stdin.write(self.spec.stdin.encode(self.spec.encoding))
        except BrokenPipeError:
            pass
        finally:
            with contextlib.suppress(BrokenPipeError):
                self.process.stdin.close()

    @property
    def pid(self) -> int:
        """The process id."""
        return self.process.pid

    def poll(self) -> int | None:
        """The exit status, or ``None`` while the program runs."""
        return self.process.poll()

    def wait(self, timeout: float | None = None) -> JobResult | None:
        """Wait for the program to exit and its output to be read to the end.

        The output ends when every process holding the program's pipes has closed
        them, which is normally the moment the program exits. A program that exits
        and leaves a child running with the same pipes has not ended its output, and
        the wait covers that too.

        Args:
            timeout: seconds to wait; ``None`` waits forever.

        Returns:
            The record once the program has exited and its output is complete;
            ``None`` if either is still pending when the timeout elapses. Nothing is
            terminated here.
        """
        deadline: float | None = None if timeout is None else time.monotonic() + timeout
        try:
            self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return None
        if not self.readers_join(None if deadline is None else max(deadline - time.monotonic(), 0.0)):
            return None
        return self.result()

    def readers_join(self, limit: float | None) -> bool:
        """Wait for both output readers to reach the end of their pipes.

        Args:
            limit: seconds to wait across both readers; ``None`` waits forever.

        Returns:
            True when both readers have finished.
        """
        deadline: float | None = None if limit is None else time.monotonic() + limit
        for reader in (self.stdoutReader, self.stderrReader):
            reader.join(None if deadline is None else max(deadline - time.monotonic(), 0.0))
        return not (self.stdoutReader.is_alive() or self.stderrReader.is_alive())

    def signal_send(self, signalNumber: int) -> None:
        """Signal the job: its whole process group under ``newSession``, else the program.

        A group that no longer exists, or a program that has already exited, is not
        an error: there is nothing left to signal.

        Args:
            signalNumber: the signal to send.
        """
        if self.spec.newSession:
            # The program called setsid, so its pid is also its group's id. The group
            # outlives the program for as long as any member is alive. macOS answers
            # EPERM, not ESRCH, for a group holding only zombies.
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(self.process.pid, signalNumber)
        elif self.process.poll() is None:
            self.process.send_signal(signalNumber)

    def terminate(self, grace: float = TERMINATE_GRACE, drain: float = DRAIN_LIMIT) -> JobResult:
        """Stop the job because its time is up: SIGTERM, then SIGKILL after ``grace`` seconds.

        Under ``newSession`` both signals go to the job's whole process group.

        Args:
            grace: seconds to wait between the two signals.
            drain: seconds to wait, after the job is dead, for its output to end.

        Returns:
            The record, marked as timed out; unmarked if the job had already ended
            on its own.
        """
        return self.job_stop(False, grace, drain)

    def cancel(self, grace: float = TERMINATE_GRACE, drain: float = DRAIN_LIMIT) -> JobResult:
        """Stop the job because someone asked: SIGTERM, then SIGKILL after ``grace`` seconds.

        The same stop as ``terminate``, recorded as a request and not as a timeout.

        Args:
            grace: seconds to wait between the two signals.
            drain: seconds to wait, after the job is dead, for its output to end.

        Returns:
            The record, marked as cancelled; unmarked if the job had already ended
            on its own.

        Example:
            >>> handle = job_start(JobSpec(["sleep", "30"], newSession=True))
            >>> handle.cancel().cancelled
            True
        """
        return self.job_stop(True, grace, drain)

    def job_stop(self, onRequest: bool, grace: float, drain: float) -> JobResult:
        """Stop the job and return its record, never waiting without bound.

        A job whose program has exited and whose output has ended is already over,
        and is returned unmarked. Otherwise the job is marked, signalled, and given
        ``grace`` seconds before SIGKILL. Output still open ``drain`` seconds after
        that is held by a process the signals could not reach, one that left the
        job's group or, without ``newSession``, any child of the program; the record
        is then built from what was read and says so.

        Args:
            onRequest: True marks the record cancelled, False marks it timed out.
            grace: seconds to wait between SIGTERM and SIGKILL.
            drain: seconds to wait for the output to end once the job is dead.

        Returns:
            The record.
        """
        with self.resultLock:
            if self.resultRecord is not None:
                return self.resultRecord
        exited: bool = self.process.poll() is not None
        if exited and self.readers_join(DRAIN_SETTLE):
            return self.record_finish()
        if onRequest:
            self.cancelled = True
        else:
            self.timedOut = True
        killed: bool = False
        self.signal_send(signal.SIGTERM)
        try:
            self.process.wait(timeout=grace)
        except subprocess.TimeoutExpired:
            self.signal_send(signal.SIGKILL)
            killed = True
            self.process.wait()
        if self.spec.newSession and not killed and not self.readers_join(grace):
            # The program is gone but a member of its group ignored SIGTERM.
            self.signal_send(signal.SIGKILL)
        self.pipesHeld = not self.readers_join(drain)
        return self.record_finish()

    def result(self) -> JobResult | None:
        """The record, built once the program has exited and the pipes are drained.

        Returns:
            The record; ``None`` while the program is still running.
        """
        if self.process.poll() is None:
            return None
        self.readers_join(None)
        return self.record_finish()

    def record_finish(self) -> JobResult:
        """Build the record if it has not been built, and tell the sink once."""
        with self.resultLock:
            if self.resultRecord is None:
                self.resultRecord = self.record_build()
                self.sink.ended(self.resultRecord)
            return self.resultRecord

    def record_build(self) -> JobResult:
        """Assemble the record from the exited process."""
        returncode: int = int(self.process.returncode)
        endedAt: str = timestamp_now()
        duration: float = time.monotonic() - self.startedClock
        errors: list[str] = []
        if self.timedOut:
            errors.append(f"timed out after {self.spec.timeout}s" if self.spec.timeout else "terminated")
        if self.cancelled:
            errors.append("cancelled")
        if returncode != 0 and not errors:
            errors.append(f"exit status {returncode}")
        if self.pipesHeld:
            errors.append(PIPE_HELD_ERROR)
        return JobResult(
            status=returncode == 0 and not self.timedOut and not self.cancelled,
            argv=list(self.spec.argv),
            returncode=returncode,
            stdout=self.stdoutReader.text,
            stderr=self.stderrReader.text,
            errors=errors,
            host=self.host,
            startedAt=self.startedAt,
            endedAt=endedAt,
            duration=round(duration, 6),
            cwd=self.cwd,
            pid=self.process.pid,
            timedOut=self.timedOut,
            cancelled=self.cancelled,
        )

    def toRecord(self) -> JobStarted:
        """What a service tells a client about this running job."""
        return JobStarted(
            pid=self.process.pid,
            argv=list(self.spec.argv),
            cwd=self.cwd,
            startedAt=self.startedAt,
            host=self.host,
            logs=logs_find(self.sink),
        )


def job_start(spec: JobSpec, sink: JobSink | None = None) -> JobHandle:
    """Start the program and return a handle to it without waiting.

    Args:
        spec: what to run.
        sink: where its output goes while it runs; ``NullSink`` by default.

    Returns:
        The handle; its readers are already draining the output pipes.

    Raises:
        ValueError: ``spec.argv`` is empty.
        OSError: the program cannot be started (not found, not executable, bad cwd).
    """
    if not spec.argv:
        raise ValueError("argv is empty")
    cwd: str = os.path.abspath(spec.cwd) if spec.cwd else os.getcwd()
    process: subprocess.Popen[bytes] = subprocess.Popen(
        spec.argv,
        cwd=spec.cwd,
        env=environment_build(spec.env),
        stdin=subprocess.PIPE if spec.stdin is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
        start_new_session=spec.newSession,
    )
    return JobHandle(spec, process, sink if sink is not None else NullSink(), cwd)
