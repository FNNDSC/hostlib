hostlib
=======

**Run a program from Python, see its output as it happens, and get back a record you can trust.**

``hostlib`` is a small, dependency-free library for the one thing almost every tool eventually does and almost nobody does well: run another program. It turns the question "what happened when I ran that?" into a single typed answer, streams the program's output wherever you point it while the program is still running, and gives background jobs a handle instead of a loose process.

.. code-block:: python

    from hostlib import JobSpec, job_run

    result = job_run(JobSpec(argv=["mri_convert", "in.dcm", "out.nii.gz"]))

    result.status        # True: the program ran and exited 0
    result.returncode    # 0
    result.stdout        # everything it printed, complete
    result.stderr        # everything it complained, complete
    result.argv          # exactly what was executed
    result.host.hostname # where, by whom, when, and how long

The gap
-------

Python's ``subprocess`` is correct and complete. It is also low-level, and every program that uses it grows the same forty lines around it: split a command string, start the process, read two pipes without deadlocking, decode bytes, notice when the last line goes missing, collect the exit status, write the output somewhere sensible, remember which machine and user this was, and hand the result back as a dictionary whose keys differ from the one in the next file over.

Those forty lines are where the bugs live. A file name with a space becomes two arguments. A chatty program fills its stderr pipe and both processes wait on each other forever. Output appears only after a two-hour job finishes, or is echoed live but dropped from the record. The exit code is lost because the caller only looked at stdout. A background job is started with ``&`` inside a generated shell script and nobody ever learns whether it finished.

``hostlib`` is those forty lines written once, correctly, with a result shaped so that the caller never has to parse text to learn what happened.

The record
----------

Every run returns a ``JobResult``. It is an *envelope*: a complete, self-describing account of one execution, carrying ground truth separately from printed text.

==================  ======================================================================
``status``          ``True`` when the program started and exited 0. Never inferred from output.
``argv``            The argument list actually executed, after any splitting. No ambiguity about what ran.
``returncode``      The exit status, or ``None`` if the program could not be started.
``stdout``          The complete standard output, decoded, last line included.
``stderr``          The complete standard error, read concurrently with stdout so neither can block the other.
``errors``          Why a failed job failed, in words: ``"cannot run mri_convert: No such file or directory"``, ``"exit status 1"``, ``"timed out after 30s"``, ``"cancelled"``.
``timedOut``        ``True`` when the job ran out of time and was stopped. ``cancelled`` is ``True`` when it was stopped on request.
``hostlib``            Facts about where it ran: hostname, user, pid, platform, working directory.
``startedAt``       When it started, when it ended, and ``duration`` in seconds.
==================  ======================================================================

The envelope is a dataclass. ``dataclasses.asdict`` turns it into JSON for a log, a message queue or a web client, and the same shape reads back. The text streams are *data inside* the record, not the record itself; a program that wants to know whether something worked reads ``status`` and ``returncode``, never ``stdout``.

Running and streaming
---------------------

``job_run`` starts the program, reads both output streams concurrently until it exits, and returns the envelope. While it runs, every chunk of output also goes to a *sink*.

.. code-block:: python

    from hostlib import JobSpec, job_run
    from hostlib.sink import ConsoleSink, FileSink, TeeSink

    spec = JobSpec(argv=["recon-all", "-s", "sub01", "-all"], cwd="/work")

    # Watch a long job as it runs, and keep its record beside its results.
    result = job_run(spec, sink=TeeSink(ConsoleSink(), FileSink("/work/sub01/recon-all")))

A sink is anything with six methods: ``began`` and ``ended`` around the run, and ``stdout_write``, ``stderr_write``, ``status_write`` and ``progress_write`` during it. ``SinkBase`` implements all six as no-ops, so a custom sink overrides only what it needs. The library ships six:

``NullSink``
    The default. Output is captured into the record and nowhere else.
``ConsoleSink``
    Streams stdout and stderr to the terminal as they arrive, keeping the two apart.
``JsonSink(path)``
    Appends the whole record to ``path`` as one line of JSON when the job ends. One file per batch or per directory, one line per job: the form ``pflog read`` prints as a table and a log collector indexes by field.
``FileSink(prefix)``
    Writes ``<prefix>-cmd``, ``<prefix>-stdout``, ``<prefix>-stderr`` and ``<prefix>-returncode`` beside the job's results, live, so a crash still leaves a partial log. For the case where someone will open the output in an editor; the JSON line holds the same four things.
``TeeSink(*sinks)``
    Fans out to several sinks at once.
``BarSink()``
    Draws a progress bar from a batch's status and progress events, and ignores the streams.

Write your own to feed a web socket, a progress bar or a log aggregator; the record you get back is the same regardless of where the output also went.

A program that draws a progress bar writes the same line many times behind carriage returns. The record keeps every frame, which is the truth; ``terminal_render(result.stderr)`` is the view a terminal would have shown, each line reduced to its last frame. ``FileSink(prefix, rendered=True)`` writes the stream files that way when the job ends, raw while it runs.

A batch, one sink
-----------------

The caller that runs many jobs is the one that knows there is a batch, so it emits the batch's progress through the same sink the jobs write into. ``BarSink`` listens to ``status_write`` and ``progress_write`` and draws one redrawn line; a console sink shows the streams; a tee shows both; the batch code is the same whichever is attached.

.. code-block:: python

    from hostlib import JobSpec, ProgressEvent, job_run
    from hostlib.sink import BarSink

    def batch_run(jobs: dict[str, JobSpec], sink) -> list:
        results = []
        total = len(jobs)
        for index, (name, spec) in enumerate(jobs.items(), start=1):
            sink.status_write(f"running {name}")
            results.append(job_run(spec, sink=sink))
            sink.progress_write(ProgressEvent("running", label=name, current=index, total=total))
        return results

    batch_run(jobs, BarSink())

``hostlib demo`` runs the complete version: four small jobs, one drawing its own carriage-return progress bar through the console sink, one failing, per-job records written beside the bar. ``--stream`` shows the lines instead of the bar, ``--both`` shows both. ``hostlib demo --progress`` runs one job that redraws a tqdm-style bar on its own stderr a hundred times, a tenth of a second apart, and shows it streaming through the console sink as it draws, then prints the record that captured every redraw. The source, ``hostlib/cli/demo.py``, is the worked example.

Background jobs
---------------

``job_start`` returns a ``JobHandle`` instead of waiting.

.. code-block:: python

    from hostlib import JobSpec, job_start
    from hostlib.sink import FileSink

    handle = job_start(JobSpec(argv=["long_pipeline.sh"]), sink=FileSink("/work/run42"))

    handle.pid              # the process
    handle.poll()           # None while running, the return code once done
    handle.wait(timeout=60) # block, then
    handle.result()         # the same JobResult a foreground run returns

The handle's output is read on background threads from the moment it starts, so a background job can never stall on a full pipe, and its sink receives output while it runs. ``handle.toRecord()`` is a ``JobStarted`` dataclass, pid, argv, start time and log locations, for a service that needs to answer "what is running?" to a client.

Stopping a job
--------------

A shell command is rarely one process. ``sh -c "make | tee log"`` is three, and stopping the shell leaves the other two running, holding the job's output open. ``JobSpec(newSession=True)`` starts the program as the leader of its own session and process group, and stopping the job then stops the whole group.

.. code-block:: python

    handle = job_start(JobSpec(argv=["sh", "-c", command], newSession=True))

    handle.terminate()      # time is up: the record is marked timedOut
    handle.cancel()         # someone asked: the record is marked cancelled

Both send SIGTERM, wait a grace period, send SIGKILL, and return the record. Neither waits without bound: if a process that left the group still holds the output open, the record is built from what was read and its ``errors`` say the output is incomplete. ``job_run`` stops a job the same way when ``spec.timeout`` elapses, and that timeout covers a program that exits but leaves a child writing. Without ``newSession`` the program runs in the caller's process group, as before, where a terminal's Ctrl-C reaches it directly; only the program itself is signalled.

A job in a session of its own has no controlling terminal, so the terminal's Ctrl-C reaches the caller and not the job. ``job_run`` accounts for that: when an interrupt cuts its wait short it cancels the job, tells the sink, and then passes the interrupt on. On the command line the same thing is ``--new-session``:

.. code-block:: console

    $ hostlib run --new-session --timeout 3600 -- sh -c 'make 2>&1 | tee build.log'

The timeout, Ctrl-C, and a SIGTERM sent to ``hostlib`` itself each stop the shell, ``make`` and ``tee`` together. The exit status is 124 for the timeout, 130 for Ctrl-C and 143 for SIGTERM.

Facts
-----

``hostlib.facts()`` returns a ``HostFacts`` dataclass: hostname, user, pid, platform, working directory and the current time. Every ``JobResult`` carries one. It is also useful on its own, wherever a program labels its output with where it came from.

``hostlib.memory_limit()`` returns a ``MemoryLimit``: the memory the process may use now, in bytes, and its source. A control group's limit, a container's memory limit or a Slurm job's ``--mem``, is ``cgroup``; with no tighter limit the figure is the machine's available memory, ``meminfo``. It returns ``None`` where neither can be read, as off Linux. ``hostlib.memorySize_parse("16Gi")`` turns a size as ChRIS, Kubernetes and Slurm write it into bytes. Together they let a program that runs several memory-hungry jobs at once decide how many fit.

Commands as text
----------------

Programs often receive the command to run as a single string. ``hostlib`` splits that string once, with ``shlex``, before anything is substituted into it, and runs the result without a shell:

.. code-block:: python

    from hostlib.proc import argv_fromTemplate

    argv = argv_fromTemplate('convert "%{in}" "%{out}"')   # ['convert', '%{in}', '%{out}']

Substitution is the caller's business (any templating library that works per argument will do); because it happens inside already-split arguments, a value containing a space, a quote or a semicolon can never change the shape of the command.

What hostlib is not
-------------------

It is not a shell: no pipes, redirection or globbing in ``argv``. A command that needs them is written explicitly as ``["sh", "-c", "..."]``, which makes the shell's involvement visible rather than implicit; add ``newSession=True`` so that stopping the shell stops what it started. It is not a scheduler, a queue or a retry loop; it runs one program and tells you what happened. It is not a replacement for ``subprocess``, which it uses underneath; it is the layer every program otherwise writes for itself on top of it.

The command
-----------

``hostlib run -- <program> [args...]`` runs a program through the library, streams its output, and exits with its status; ``--json`` prints the record, ``--timeout`` bounds the run, and ``--new-session`` makes a stop reach everything the program started. ``hostlib facts`` prints the host's facts. ``hostlib demo`` runs the batch above. All three exist to try the library from a terminal.

Install
-------

.. code-block:: console

    pip install hostlib

Python 3.11 or later, including free-threaded builds. No dependencies.

Layout
------

``hostlib.models``
    Dataclasses only, one module per domain: the shapes that cross a wire or land in a file.
``hostlib.proc``
    Running things: ``job_run``, ``job_start``, ``JobHandle``, argv handling.
``hostlib.sink``
    Where output goes while a job runs: the protocol and the four sinks.
``hostlib.facts``
    What the host is.
``hostlib.cli``
    The ``hostlib`` command.

``docs/purpose.adoc``, ``docs/architecture.adoc`` and ``docs/history.adoc`` describe why the library exists, how it is built, and where it came from.

Licence
-------

MIT.
