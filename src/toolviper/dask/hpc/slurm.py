"""Slurm jobs on TACC systems: job scripts that their submit filters accept, submission, waiting and cancelling.

Ported from RADPS's TACC benchmarks (``tacc_frontera_benchmarks_astroviper/bench_common.py``): a submission whose job
id survives TACC's banner, and a wait that survives an overloaded controller (squeue errors are never taken as the job
being gone; an absent job is checked with sacct, three times).
"""

from __future__ import annotations

import math
import os
import re
import shlex
import shutil
import signal
import subprocess
import time
from collections.abc import Callable, Iterable

import toolviper.utils.logger as logger

#: sbatch options TACC's systems reject or advise against; never written (node selection only when allowed).
FORBIDDEN = (
    "--mem",
    "--mem-per-cpu",
    "--mem-per-gpu",
    "--gres",
    "--gpus-per-task",
    "--export",
)
NODE_SELECTION = ("-w", "--nodelist", "-x", "--exclude")
ALIVE_STATES = frozenset(
    {
        "PENDING",
        "CONFIGURING",
        "RUNNING",
        "COMPLETING",
        "RESIZING",
        "SUSPENDED",
        "REQUEUED",
        "REQUEUE_HOLD",
        "STAGE_OUT",
        "SIGNALING",
    }
)

Runner = Callable[..., subprocess.CompletedProcess]


def expand_path(path: str) -> str:
    """An absolute path with ``~`` and environment variables expanded: ``#SBATCH`` lines cannot use variables. An
    unset variable is an error."""
    expanded = os.path.abspath(os.path.expanduser(os.path.expandvars(path)))
    if "$" in expanded:
        raise ValueError(f"{path!r}: an environment variable in it is not set")
    return expanded


def directive_name(option: str) -> str:
    return option.split("=", 1)[0].split()[0]


def header(
    *,
    job_name: str,
    queue: str,
    nodes: int,
    walltime: str,
    output: str,
    tasks_per_node: int = 1,
    cpus_per_task: int | None = None,
    account: str | None = None,
    extra: Iterable[str] = (),
    allow_node_selection: bool = False,
) -> list[str]:
    """The ``#SBATCH`` lines of a job: always -N, --ntasks-per-node, -t and -p; -A only when given; stdout and stderr
    to ``output`` (``%j`` is the job id; its folder is created). ``extra`` options are checked against TACC's rules."""
    for option in extra:
        name = directive_name(option)
        if name in FORBIDDEN or any(option.startswith(f + "=") for f in FORBIDDEN):
            raise ValueError(
                f"#SBATCH {option}: TACC's systems reject or advise against {name}"
            )
        if name in NODE_SELECTION and not allow_node_selection:
            raise ValueError(
                f"#SBATCH {option}: requesting or excluding nodes needs TACC's approval "
                "(allow_node_selection=True)"
            )
        if "$" in option:
            raise ValueError(
                f"#SBATCH {option}: #SBATCH lines cannot use environment variables"
            )
    output = expand_path(output)
    os.makedirs(os.path.dirname(output), exist_ok=True)
    lines = [
        f"#SBATCH -J {job_name}",
        f"#SBATCH -N {int(nodes)}",
        f"#SBATCH --ntasks-per-node={int(tasks_per_node)}",
    ]
    if cpus_per_task:
        lines.append(f"#SBATCH --cpus-per-task={int(cpus_per_task)}")
    lines += [
        f"#SBATCH -p {queue}",
        f"#SBATCH -t {walltime}",
        f"#SBATCH -o {output}",
        f"#SBATCH -e {output}",
    ]
    if account:
        lines.append(f"#SBATCH -A {account}")
    lines += [f"#SBATCH {option}" for option in extra]
    return lines


def env_exports(env: dict | None) -> list[str]:
    return [f"export {k}={shlex.quote(str(v))}" for k, v in (env or {}).items()]


def srun_line(
    nodes: int,
    cpus_per_task: int,
    command: str,
    output: str | None = None,
    wait_s: int = 120,
) -> str:
    """One task per node, each with the node's CPUs and no CPU binding (the workers place their own threads); a task
    that fails ends the step, and the others get ``wait_s`` seconds after the first one ends."""
    parts = [
        f"srun --nodes={int(nodes)} --ntasks-per-node=1 --cpus-per-task={int(cpus_per_task)} --cpu-bind=none",
        "--kill-on-bad-exit=1",
        f"--wait={int(wait_s)}",
    ]
    if output:
        parts.append(f"--output={shlex.quote(expand_path(output))}")
    return " ".join(parts) + " " + command


def warmup_line(python: str, modules: Iterable[str], nodes: int) -> str:
    """One process per node imports ``modules`` before the workers start, so that their imports read a warm page
    cache instead of storming the shared file system (RADPS measured ~220 s cold on 72 nodes). Best effort."""
    modules = list(modules)
    if not modules:
        return ""
    code = (
        "import time, socket; t = time.time(); "
        + "; ".join(f"import {m}" for m in modules)
        + "; print('warmed', socket.gethostname(), round(time.time() - t, 1), flush=True)"
    )
    return (
        f"srun --nodes={int(nodes)} --ntasks-per-node=1 {shlex.quote(python)} -c {shlex.quote(code)} "
        "|| echo 'import warm-up failed; continuing'"
    )


def libcrypto_preload(python: str) -> str | None:
    """The export that puts the environment's own libcrypto first in LD_PRELOAD, for TACC's XALT, which preloads
    a library that breaks Python's ssl module on some systems (seen on Vista); None when the environment has none."""
    library = os.path.join(
        os.path.dirname(os.path.dirname(os.path.realpath(python))),
        "lib",
        "libcrypto.so.3",
    )
    if not os.path.exists(library):
        return None
    return f'export LD_PRELOAD="{library}${{LD_PRELOAD:+:$LD_PRELOAD}}"'


def script(header_lines: list[str], body: Iterable[str]) -> str:
    return "\n".join(
        ["#!/bin/bash", *header_lines, "", *[line for line in body if line], ""]
    )


def parse_job_id(stdout: str) -> str | None:
    """The job id from ``sbatch --parsable`` output (JOBID or JOBID;CLUSTER), whatever banner TACC prints around it:
    the last line that is only a job id."""
    matches = re.findall(r"^\s*(\d+)(?:;\S+)?\s*$", stdout or "", flags=re.MULTILINE)
    return matches[-1] if matches else None


def submit(
    script_path: str, extra_args: Iterable[str] = (), run: Runner = subprocess.run
) -> str:
    """Submit with ``sbatch --parsable``; returns the job id. A rejection raises with sbatch's own reason."""
    command = ["sbatch", "--parsable", *extra_args, script_path]
    done = run(command, capture_output=True, text=True)
    if done.returncode != 0:
        raise RuntimeError(
            f"sbatch rejected the job (exit {done.returncode}): {(done.stderr or '').strip() or '(empty)'}"
            f"\n  stdout: {(done.stdout or '').strip() or '(empty)'}\n  reproduce: {shlex.join(command)}"
        )
    job_id = parse_job_id(done.stdout)
    if job_id is None:
        raise RuntimeError(
            f"no job id in sbatch's output for {script_path}:\n  stdout: {done.stdout.strip()}\n"
            f"  stderr: {(done.stderr or '').strip()}"
        )
    return job_id


def sacct_state(job_id: str, run: Runner = subprocess.run) -> str:
    """The job's state from the accounting database ("" when unknown). Parsable output (-P), so that a long state
    is not cut to sacct's column width ("CANCELLED by 123" -> "CANCELLED", not "CANCELLED+")."""
    try:
        done = run(
            ["sacct", "-n", "-X", "-P", "-j", str(job_id), "-o", "State"],
            capture_output=True,
            text=True,
            timeout=60,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    for line in (done.stdout or "").splitlines():
        if line.strip():
            return line.split()[0]
    return ""


def wait_for_job(
    job_id: str,
    poll_interval: float = 120.0,
    confirm_gone: int = 3,
    run: Runner = subprocess.run,
    sleep: Callable[[float], None] = time.sleep,
    settle_s: float = 1800.0,
) -> str:
    """Wait until the job has really ended; returns its sacct state.

    squeue errors (an overloaded controller) never end the wait. A job squeue does not list is checked with sacct
    (a blip can hide a running job), and only ``confirm_gone`` absent reads in a row end the wait. A purged job id
    ("Invalid job id": the controller forgot it, which never happens to a live job) counts as absent whatever sacct
    says, since a job whose end never reached the accounting database stays RUNNING there forever. Accounting may
    lag behind the controller, so the final state is then read from sacct for up to ``settle_s`` seconds more; a job
    accounting still shows as alive (or not at all) after that gets "UNKNOWN", with a warning."""
    absent, purged = 0, False
    while True:
        done = run(
            ["squeue", "-h", "-j", str(job_id), "-o", "%T"],
            capture_output=True,
            text=True,
        )
        purged = done.returncode != 0 and "Invalid job id" in (done.stderr or "")
        if done.returncode != 0 and not purged:
            logger.info(
                f"squeue failed for job {job_id} (still waiting): {(done.stderr or '').strip()[:160]}"
            )
            absent = 0
        elif done.returncode == 0 and done.stdout.strip():
            absent = 0
        elif not purged and sacct_state(job_id, run) in ALIVE_STATES:
            absent = 0
        else:
            absent += 1
            if absent >= confirm_gone:
                break
        sleep(poll_interval)
    state = sacct_state(job_id, run)
    if not purged:
        return state
    polls = (
        max(confirm_gone, math.ceil(settle_s / poll_interval))
        if poll_interval > 0
        else 2 * confirm_gone
    )
    for _ in range(polls):
        if state and state not in ALIVE_STATES:
            return state
        sleep(poll_interval)
        state = sacct_state(job_id, run)
    if state and state not in ALIVE_STATES:
        return state
    logger.warning(
        f"job {job_id} has left the Slurm controller, but accounting still says {state or 'nothing'} "
        f"after {settle_s / 60:.0f} minutes: its outcome is unknown"
    )
    return "UNKNOWN"


def cancel(job_id: str | None, run: Runner = subprocess.run) -> None:
    if job_id:
        run(["scancel", str(job_id)], capture_output=True, text=True)


def in_allocation(environ: dict | None = None) -> bool:
    """Whether this process runs inside a Slurm job (where TACC's sbatch does not work)."""
    environ = os.environ if environ is None else environ
    return bool(environ.get("SLURM_JOB_ID"))


def require_slurm() -> None:
    missing = [c for c in ("sbatch", "squeue", "scancel") if not shutil.which(c)]
    if missing:
        raise RuntimeError(
            f"Slurm's {', '.join(missing)} not found: run this on a cluster's login node"
        )


class CancelOnSignal:
    """While active, SIGHUP and SIGTERM cancel the job (``job_id``; None: none) and run ``cleanup`` before the process
    ends: a login-hosted scheduler must not leave its worker jobs running when the terminal goes away (run it in
    tmux). A signal that is ignored (``nohup``: the process survives the hangup) is left alone; a handler installed
    before is called after the cleanup."""

    def __init__(self, job_id: str | None, cleanup: Callable[[], None] | None = None):
        self.job_id, self.cleanup, self.previous = job_id, cleanup, {}

    def _handle(self, signum, frame):
        previous = self.previous.get(signum)
        cancel(self.job_id)
        if self.cleanup:
            self.cleanup()
        self.restore()
        if callable(previous) and previous not in (signal.default_int_handler,):
            previous(signum, frame)
        raise SystemExit(128 + signum)

    def install(self) -> CancelOnSignal:
        for sig in (signal.SIGHUP, signal.SIGTERM):
            if signal.getsignal(sig) is signal.SIG_IGN:
                continue
            self.previous[sig] = signal.signal(sig, self._handle)
        return self

    def restore(self) -> None:
        for sig, handler in self.previous.items():
            signal.signal(sig, handler)
        self.previous = {}
