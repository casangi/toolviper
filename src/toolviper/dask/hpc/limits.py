"""A queue's limits and this user's use of it, and whether a submission fits.

Each limit comes from the first source that gives it: TACC's ``qlimits``; Slurm (``scontrol show partition`` for nodes
and wall time, ``sacctmgr show qos`` for the per-user job and node counts); the system's profile, marked as possibly
stale. ``squeue`` gives the user's running and pending jobs in the queue.
"""

from __future__ import annotations

import dataclasses
import math
import os
import re
import shutil
import subprocess
from collections.abc import Callable

from toolviper.dask.hpc.profiles import SOURCE as PROFILE_SOURCE
from toolviper.dask.hpc.profiles import System

FIELDS = (
    "min_nodes",
    "max_nodes",
    "max_wall_s",
    "max_nodes_per_user",
    "max_jobs_per_user",
    "max_submit",
)
_QLIMITS_COLUMNS = {
    "minnode": "min_nodes",
    "maxnode": "max_nodes",
    "maxwall": "max_wall_s",
    "maxnodepu": "max_nodes_per_user",
    "maxjobspu": "max_jobs_per_user",
    "maxsubmit": "max_submit",
}


def slurm_seconds(text: str | None) -> float | None:
    """Seconds of a Slurm time, in Slurm's forms: "minutes", "minutes:seconds", "hours:minutes:seconds", and with
    days "days-hours", "days-hours:minutes", "days-hours:minutes:seconds". None for UNLIMITED, INVALID or empty."""
    text = (text or "").strip()
    if not text or text.upper() in ("UNLIMITED", "INFINITE", "INVALID", "NONE", "N/A"):
        return None
    if "-" in text:  # after the days come hours, not minutes
        day_text, text = text.split("-", 1)
        parts = [int(p) for p in text.split(":")] + [0, 0]
        hours, minutes, seconds = parts[:3]
        return float(int(day_text) * 86400 + hours * 3600 + minutes * 60 + seconds)
    parts = [int(p) for p in text.split(":")]
    if len(parts) == 1:  # minutes
        return float(parts[0] * 60)
    if len(parts) == 2:  # minutes:seconds
        return float(parts[0] * 60 + parts[1])
    return float(parts[0] * 3600 + parts[1] * 60 + parts[2])  # hours:minutes:seconds


def format_seconds(seconds: float | None) -> str:
    if seconds is None:
        return "unknown"
    seconds = int(seconds)
    days, rest = divmod(seconds, 86400)
    text = f"{rest // 3600:02d}:{rest % 3600 // 60:02d}:{rest % 60:02d}"
    return f"{days}-{text}" if days else text


@dataclasses.dataclass
class QueueLimits:
    queue: str
    min_nodes: int | None = None
    max_nodes: int | None = None
    max_wall_s: float | None = None
    max_nodes_per_user: int | None = None
    max_jobs_per_user: int | None = None
    max_submit: int | None = None
    sources: dict[str, str] = dataclasses.field(default_factory=dict)

    def fill(self, values: dict, source: str) -> None:
        """Take the values this one lacks from ``values`` (field -> value), recording where they came from."""
        for field, value in values.items():
            if field in FIELDS and getattr(self, field) is None and value is not None:
                setattr(self, field, value)
                self.sources[field] = source


def _int(text: str | None) -> int | None:
    text = (text or "").strip()
    return int(text) if re.fullmatch(r"\d+", text) else None


def parse_qlimits(text: str) -> dict[str, dict]:
    """TACC's ``qlimits`` table: {queue: {field: value}}."""
    lines = text.splitlines()
    header = None
    out = {}
    for line in lines:
        words = line.split()
        if not words:
            if header is not None and out:
                break
            continue
        keys = [w.lower() for w in words]
        if header is None:
            if keys[0] == "name" and "maxnode" in keys:
                header = keys
            continue
        if words[0].startswith("-") or len(words) != len(header):
            if out:
                break
            continue
        row = {}
        for key, value in zip(header[1:], words[1:], strict=True):
            field = _QLIMITS_COLUMNS.get(key)
            if field:
                row[field] = (
                    slurm_seconds(value) if field == "max_wall_s" else _int(value)
                )
        out[words[0]] = row
    return out


def parse_scontrol_partitions(text: str) -> dict[str, dict]:
    """``scontrol show partition -o``: {partition: {min_nodes, max_nodes, max_wall_s, qos}}."""
    out = {}
    for line in text.splitlines():
        fields = dict(item.split("=", 1) for item in line.split() if "=" in item)
        name = fields.get("PartitionName")
        if not name:
            continue
        out[name] = {
            "min_nodes": _int(fields.get("MinNodes")),
            "max_nodes": _int(fields.get("MaxNodes")),
            "max_wall_s": slurm_seconds(fields.get("MaxTime")),
            "qos": fields.get("QoS"),
        }
    return out


def parse_sacctmgr_qos(text: str) -> dict[str, dict]:
    """``sacctmgr -nP show qos format=Name,MaxJobsPU,MaxSubmitPU,MaxTRESPU``: {qos: {field: value}}."""
    out = {}
    for line in text.splitlines():
        parts = line.strip().split("|")
        if len(parts) < 4 or not parts[0]:
            continue
        nodes = re.search(r"(?:^|,)node=(\d+)", parts[3])
        out[parts[0]] = {
            "max_jobs_per_user": _int(parts[1]),
            "max_submit": _int(parts[2]),
            "max_nodes_per_user": int(nodes.group(1)) if nodes else None,
        }
    return out


Runner = Callable[..., subprocess.CompletedProcess]


def _output(run: Runner, command: list[str]) -> str | None:
    if not shutil.which(command[0]) and run is subprocess.run:
        return None
    try:
        done = run(command, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout if done.returncode == 0 else None


def queue_limits(
    queue: str, system: System | None = None, run: Runner = subprocess.run
) -> QueueLimits:
    """The queue's limits, each from the first source that gives it (qlimits, Slurm, the profile)."""
    limits = QueueLimits(queue)
    text = _output(run, ["qlimits"])
    if text:
        limits.fill(parse_qlimits(text).get(queue, {}), "qlimits")
    text = _output(run, ["scontrol", "show", "partition", "-o", queue])
    partition = parse_scontrol_partitions(text).get(queue, {}) if text else {}
    limits.fill(partition, "scontrol")
    if partition.get("qos") and partition["qos"] not in ("N/A", "(null)"):
        text = _output(
            run,
            [
                "sacctmgr",
                "-nP",
                "show",
                "qos",
                partition["qos"],
                "format=Name,MaxJobsPU,MaxSubmitPU,MaxTRESPU",
            ],
        )
        if text:
            limits.fill(
                parse_sacctmgr_qos(text).get(partition["qos"], {}),
                f"sacctmgr (qos {partition['qos']})",
            )
    if system is not None and queue in system.queues:
        q = system.queues[queue]
        limits.fill(
            {
                "min_nodes": q.min_nodes,
                "max_nodes": q.max_nodes,
                "max_wall_s": slurm_seconds(q.max_wall),
                "max_nodes_per_user": q.max_nodes_per_user,
                "max_jobs_per_user": q.max_jobs_per_user,
                "max_submit": q.max_submit,
            },
            f"{system.name} profile: {PROFILE_SOURCE}",
        )
    return limits


@dataclasses.dataclass
class Usage:
    running_jobs: int = 0
    pending_jobs: int = 0
    running_nodes: int = 0
    known: bool = True


def queue_usage(
    queue: str, user: str | None = None, run: Runner = subprocess.run
) -> Usage:
    """This user's running and pending jobs (and running nodes) in ``queue``, from squeue."""
    user = user or os.environ.get("USER") or ""
    text = _output(run, ["squeue", "-h", "-u", user, "-p", queue, "-o", "%T %D"])
    if text is None:
        return Usage(known=False)
    usage = Usage()
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 2:
            continue
        state, nodes = parts[0].upper(), _int(parts[1]) or 0
        if state in ("RUNNING", "COMPLETING", "CONFIGURING"):
            usage.running_jobs += 1
            usage.running_nodes += nodes
        elif state == "PENDING":
            usage.pending_jobs += 1
    return usage


def check(
    limits: QueueLimits,
    usage: Usage,
    nodes_per_job: int,
    n_jobs: int = 1,
    walltime_s: float | None = None,
    max_jobs_if_unknown: int | None = None,
    n_queued: int | None = None,
) -> list[str]:
    """Why ``n_jobs`` new jobs of ``nodes_per_job`` nodes each would not run at once in the queue (empty: they fit).
    ``n_queued`` new jobs are queued (default ``n_jobs``; more when a chain runs one after another)."""
    n_queued = n_jobs if n_queued is None else n_queued
    found = []
    q = limits.queue
    if limits.min_nodes is not None and nodes_per_job < limits.min_nodes:
        found.append(
            f"{q}: a job needs at least {limits.min_nodes} nodes ({limits.sources['min_nodes']}); "
            f"this one has {nodes_per_job}"
        )
    if limits.max_nodes is not None and nodes_per_job > limits.max_nodes:
        found.append(
            f"{q}: a job may have at most {limits.max_nodes} nodes ({limits.sources['max_nodes']}); "
            f"this one has {nodes_per_job}"
        )
    if (
        walltime_s is not None
        and limits.max_wall_s is not None
        and walltime_s > limits.max_wall_s
    ):
        found.append(
            f"{q}: the wall time is at most {format_seconds(limits.max_wall_s)} "
            f"({limits.sources['max_wall_s']}); asked for {format_seconds(walltime_s)}"
        )
    if limits.max_jobs_per_user is not None:
        if usage.running_jobs + n_jobs > limits.max_jobs_per_user:
            found.append(
                f"{q}: at most {limits.max_jobs_per_user} jobs run at once ({limits.sources['max_jobs_per_user']}); "
                f"{usage.running_jobs} of yours run and {n_jobs} would be added"
            )
    elif max_jobs_if_unknown is not None and n_jobs > max_jobs_if_unknown:
        found.append(
            f"{q}: the per-user job limit is unknown, so at most {max_jobs_if_unknown} jobs are submitted at "
            f"once; this needs {n_jobs} (use more nodes per job)"
        )
    if (
        limits.max_submit is not None
        and usage.running_jobs + usage.pending_jobs + n_queued > limits.max_submit
    ):
        found.append(
            f"{q}: at most {limits.max_submit} jobs may be queued ({limits.sources['max_submit']}); "
            f"{usage.running_jobs + usage.pending_jobs} of yours are and {n_queued} would be added"
        )
    if (
        limits.max_nodes_per_user is not None
        and usage.running_nodes + nodes_per_job * n_jobs > limits.max_nodes_per_user
    ):
        found.append(
            f"{q}: at most {limits.max_nodes_per_user} nodes run at once per user "
            f"({limits.sources['max_nodes_per_user']}); {usage.running_nodes} of yours run and "
            f"{nodes_per_job * n_jobs} would be added"
        )
    return found


def report(
    limits: QueueLimits,
    usage: Usage,
    nodes_per_job: int,
    n_jobs: int,
    walltime_s: float | None,
) -> str:
    """The limits that apply, each with its source, this user's use of the queue and the planned jobs (dry runs)."""
    lines = [
        f"queue {limits.queue}: {n_jobs} job(s) x {nodes_per_job} node(s), wall {format_seconds(walltime_s)}"
    ]
    for field in FIELDS:
        value = getattr(limits, field)
        shown = (
            format_seconds(value)
            if field == "max_wall_s" and value is not None
            else value
        )
        lines.append(
            f"  {field}: {'unknown' if value is None else shown}"
            + (f"  [{limits.sources[field]}]" if field in limits.sources else "")
        )
    lines.append(
        f"  yours now: {usage.running_jobs} running ({usage.running_nodes} nodes), {usage.pending_jobs} pending"
        if usage.known
        else "  yours now: unknown (no squeue)"
    )
    return "\n".join(lines)


def jobs_needed(number_of_nodes: int, nodes_per_job: int) -> int:
    return math.ceil(number_of_nodes / nodes_per_job)
