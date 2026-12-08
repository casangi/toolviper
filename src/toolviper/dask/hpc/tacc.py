"""``tacc_client``: a Dask cluster on a TACC system (Horizon, Vista, Stampede3, Lonestar6), from RADPS's TACC
benchmarks.

Three ways to run (``jobs`` and ``scheduler``):

``jobs="single", scheduler="dedicated_node"`` (the default)
    One job of N+1 nodes. Node 0 runs the Dask scheduler and your script (the driver, with graph construction);
    nodes 1..N run the workers. Called on a login node, ``tacc_client`` submits that job and ends this process: the
    job runs the same command again (``sys.orig_argv``, from the same folder), and on node 0 ``tacc_client`` returns
    the client. So call it first, under ``if __name__ == "__main__":``, in a script (not ``python -c``, a REPL or a
    notebook). ``wait=True`` waits for the job and exits with its outcome. :func:`submit_dedicated` submits one job per
    point of a sweep, each after the previous one (``afterany``); :func:`current_point` gives the driver its point.
``jobs="single", scheduler="login"``
    The scheduler and your script run in this process on the login node (``allow_login_node=True``); the workers are
    one N-node job. Run it in tmux: SIGHUP and SIGTERM cancel the job.
``jobs="per_node"``
    dask-jobqueue's SLURMCluster made TACC-safe: one job per ``nodes_per_job`` nodes, so the cluster can scale (more
    jobs count against the per-user job limits; ``nodes_per_job > 1`` gets past them). Scheduler on the login node
    (``allow_login_node=True``). Scale through ``client.tacc_cluster`` (``.scale(jobs=n)``, ``.adapt(minimum_jobs=,
    maximum_jobs=)``): adapting retires whole jobs, never one younger than the 15 billed minutes.

Inside a job (an idev session or a batch script) sbatch does not work: ``number_of_nodes=1`` gives a
``local_client`` with the same worker placement there, and the other modes refuse.

Every mode places one worker per GPU by default, pinned to an equal share of its GPU's socket
(``worker_gpus="all"``, ``worker_cpu_affinity="gpu_socket"``; ignored on queues without NVIDIA GPUs), and checks
each worker after start-up (toolviper.dask.placement). Before submitting, the queue's limits are checked
(``check_queue_limits``; toolviper.dask.hpc.limits). Multi-node clusters use TLS with a certificate made for the run
(``security=True``; needs the ``cryptography`` package), kept in the run's folder, which only you can read; a Dask
scheduler without it would run code from anyone on the cluster who connects to it. The scheduler's HTTP server has no
authentication: it listens on the loopback interface only, and without ``dashboard_port`` it serves only its health
check (on a login node, every user of that node can reach its loopback ports). ``dry_run=True`` returns the job
scripts and the limits report and submits nothing.
"""

from __future__ import annotations

import atexit
import dataclasses
import functools
import json
import os
import shlex
import subprocess
import sys
import threading
import time
import uuid
import weakref
from typing import Any

import dask
import dask.utils
import distributed

import toolviper.dask.menrva
import toolviper.utils.logger as logger
import toolviper.utils.parameter as parameter
from toolviper.dask import placement
from toolviper.dask.hpc import limits, network, profiles, slurm

ROLE = "TOOLVIPER_TACC_ROLE"  # "driver" on node 0 of a dedicated-node job
RUN_DIR = "TOOLVIPER_TACC_RUN_DIR"
JOB_INDEX = "TOOLVIPER_TACC_JOB_INDEX"
POINT = "TOOLVIPER_TACC_POINT"
#: in per_node mode with unknown per-user job limits, at most this many jobs are submitted at once
MAX_JOBS_IF_UNKNOWN = 4


@dataclasses.dataclass
class Settings:
    """tacc_client's arguments, resolved against the system's profile."""

    number_of_nodes: int
    queue: str
    walltime: str
    walltime_s: float
    account: str | None
    system: profiles.System
    jobs: str
    scheduler: str
    nodes_per_job: int
    workers_per_node: int
    cores_per_node: int
    memory_per_worker: str
    numeric_threads: int
    worker_gpus: Any
    worker_cpu_affinity: Any
    cpu_map: dict | None
    worker_env: dict[str, str]
    scheduler_interface: str | None
    worker_interface: str | None
    python: str
    dask_local_dir: str
    log_dir: str
    security: bool
    dashboard_port: int | None
    death_timeout: float
    worker_start_timeout: float
    poll_interval: float
    check_queue_limits: str
    worker_preload: list[str]
    warm_imports: list[str]
    xalt_libcrypto_fix: bool
    dry_run: bool

    @property
    def n_workers(self) -> int:
        return self.number_of_nodes * self.workers_per_node


def _node_plan(
    queue: profiles.Queue, cores: int, workers: int | None, gpus, affinity
) -> list[placement.Placement]:
    """The placements one node of ``queue`` would get, planned on the profile's node (its GPU count, CPU map and
    cores) before anything is submitted: a combination that cannot hold fails here, not on the compute nodes."""
    fake = [
        placement.Gpu(i, f"GPU-profile-{i}", f"0000:{i + 1:02x}:00.0")
        for i in range(queue.gpus)
    ]
    return placement.plan(
        workers,
        gpus,
        affinity,
        environ={},
        gpus=fake,
        topo={},
        cpu_map=queue.gpu_cpu_map,
        online=list(range(cores)),
        allowed=list(range(cores)),
        sysfs="/nonexistent-sysfs",
    )


def resolve(args: dict) -> Settings:
    """tacc_client's arguments checked against the system's profile and resolved: everything that can be known on
    the login node is checked here, before any folder is made or job submitted."""
    system = profiles.get_system(args["system"])
    queue = system.queue(args["queue"])
    walltime_s = limits.slurm_seconds(args["walltime"])
    if walltime_s is None:
        raise ValueError(
            f"walltime={args['walltime']!r}: a Slurm time such as 02:00:00"
        )
    if args["number_of_nodes"] < 1:
        raise ValueError("number_of_nodes must be at least 1")
    gpus = placement._positions(args["worker_gpus"])
    affinity = args["worker_cpu_affinity"]
    if affinity is not None and not isinstance(affinity, str):
        affinity = list(affinity)
    nvidia = queue.gpus > 0 and queue.gpu_vendor == "nvidia"
    if not nvidia and (gpus is not None or affinity == "gpu_socket"):
        logger.info(
            f"{system.name} queue {queue.name} has no NVIDIA GPUs: the workers get no GPU of their own"
        )
        gpus = None
        affinity = None if affinity == "gpu_socket" else affinity
    if gpus is None and affinity == "gpu_socket":
        logger.info(
            "worker_gpus=None: no GPU socket to pin to, so worker_cpu_affinity='gpu_socket' is dropped"
        )
        affinity = None
    cores = args["cores_per_node"] or queue.cores
    asked = args["workers_per_node"]
    if gpus is not None or isinstance(affinity, list):
        plan = _node_plan(
            queue, cores, asked, gpus, affinity
        )  # raises on GPU/CPU settings that cannot hold
        workers = len(plan)
        shares = [len(p.cpus) for p in plan if p.cpus is not None]
    else:
        workers = asked or 1
        plan, shares = None, []
    memory = (
        args["memory_per_node"] or f"{int(queue.memory_gb * 0.9)}GB"
    )  # leave the OS and page cache a share
    per_worker = dask.utils.parse_bytes(memory) // workers
    if per_worker <= 0:
        raise ValueError(
            f"memory_per_node={memory!r} gives the {workers} workers no memory"
        )
    env = placement.check_worker_env(
        args["worker_env"], gpus, affinity
    )  # the login environment goes to the jobs
    # one value for every worker (it is set before the worker processes start): the smallest CPU share, so no
    # worker runs more numeric threads than it has cores
    numeric = args["worker_numeric_threads"] or (
        min(shares) if shares else max(1, cores // workers)
    )
    if args["jobs"] == "per_node" and args["number_of_nodes"] % args["nodes_per_job"]:
        raise ValueError(
            f"number_of_nodes={args['number_of_nodes']} is not a multiple of nodes_per_job="
            f"{args['nodes_per_job']}: every job has nodes_per_job nodes"
        )
    scratch = os.environ.get("SCRATCH") or os.path.expanduser("~")
    return Settings(
        number_of_nodes=args["number_of_nodes"],
        queue=queue.name,
        walltime=args["walltime"],
        walltime_s=walltime_s,
        account=args["account"],
        system=system,
        jobs=args["jobs"],
        scheduler=args["scheduler"],
        nodes_per_job=args["nodes_per_job"],
        workers_per_node=workers,
        cores_per_node=cores,
        memory_per_worker=dask.utils.format_bytes(per_worker).replace(" ", ""),
        numeric_threads=numeric,
        worker_gpus=gpus,
        worker_cpu_affinity=affinity,
        cpu_map=queue.gpu_cpu_map,
        worker_env=env,
        scheduler_interface=args["scheduler_interface"],
        worker_interface=args["worker_interface"],
        python=args["python_env_dir"] or sys.executable,
        dask_local_dir=args["dask_local_dir"],
        log_dir=slurm.expand_path(
            args["log_dir"] or os.path.join(scratch, "toolviper-tacc")
        ),
        security=args["security"],
        dashboard_port=args["dashboard_port"],
        death_timeout=args["death_timeout"],
        worker_start_timeout=args["worker_start_timeout"],
        poll_interval=args["poll_interval"],
        check_queue_limits=args["check_queue_limits"],
        worker_preload=list(args["worker_preload"] or []),
        warm_imports=list(args["warm_imports"] or []),
        xalt_libcrypto_fix=args["xalt_libcrypto_fix"],
        dry_run=args["dry_run"],
    )


def check_security_support(settings: Settings) -> None:
    """TLS (``security=True``) makes a certificate with ``cryptography``, which no dependency of toolviper brings:
    refuse before anything is made or submitted."""
    if settings.security:
        try:
            import cryptography  # noqa: F401
        except ImportError:
            raise RuntimeError(
                "security=True makes a TLS certificate for the run, which needs the cryptography "
                "package: pip install cryptography (or toolviper[hpc])"
            ) from None


def warn_about_pythonpath() -> None:
    """The jobs run with PYTHONPATH unset (TACC's python modules set it to their own packages)."""
    if os.environ.get("PYTHONPATH"):
        logger.warning(
            f"PYTHONPATH={os.environ['PYTHONPATH']} is not passed to the jobs (their scripts unset it): "
            "install what it provides into the environment (pip install -e ...)"
        )


# ------------------------------------------------------------------ shared pieces


def new_run_dir(settings: Settings, label: str) -> str:
    """A folder for this run's scripts, scheduler files, certificates and logs, readable by its owner only."""
    path = os.path.join(
        settings.log_dir,
        f"{time.strftime('%Y%m%d-%H%M%S')}-{label}-{uuid.uuid4().hex[:6]}",
    )
    os.makedirs(path, mode=0o700)
    os.chmod(path, 0o700)
    return path


def write_tls(run_dir: str) -> dict[str, str]:
    """A certificate and key for this run (Security.temporary) in ``<run_dir>/tls``: {"ca": path, "cert": path, "key":
    path}. Every scheduler, worker and client of the run uses them; nobody else can connect."""
    from distributed.security import Security

    temporary = Security.temporary()
    folder = os.path.join(run_dir, "tls")
    os.makedirs(folder, mode=0o700, exist_ok=True)
    paths = {}
    for name, text in (
        ("ca", temporary.tls_ca_file),
        ("cert", temporary.tls_scheduler_cert),
        ("key", temporary.tls_scheduler_key),
    ):
        paths[name] = os.path.join(folder, f"{name}.pem")
        descriptor = os.open(paths[name], os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "w") as f:
            f.write(text)
    return paths


def tls_security(paths: dict[str, str] | None):
    if not paths:
        return None
    from distributed.security import Security

    return Security(
        tls_ca_file=paths["ca"],
        tls_scheduler_cert=paths["cert"],
        tls_scheduler_key=paths["key"],
        tls_worker_cert=paths["cert"],
        tls_worker_key=paths["key"],
        tls_client_cert=paths["cert"],
        tls_client_key=paths["key"],
        require_encryption=True,
    )


def tls_paths(run_dir: str) -> dict[str, str] | None:
    folder = os.path.join(run_dir, "tls")
    if not os.path.isdir(folder):
        return None
    return {name: os.path.join(folder, f"{name}.pem") for name in ("ca", "cert", "key")}


def check_limits(
    settings: Settings,
    nodes_per_job: int,
    n_jobs: int,
    max_jobs_if_unknown: int | None = None,
    run=subprocess.run,
    n_queued: int | None = None,
) -> str:
    """The limits report; raises (``check_queue_limits="error"``) or logs (``"warn"``) when the jobs would not run at
    once. ``"off"`` skips the check."""
    if settings.check_queue_limits == "off":
        return "queue limits not checked (check_queue_limits='off')"
    found_limits = limits.queue_limits(settings.queue, settings.system, run)
    usage = limits.queue_usage(settings.queue, run=run)
    text = limits.report(
        found_limits, usage, nodes_per_job, n_jobs, settings.walltime_s
    )
    found = limits.check(
        found_limits,
        usage,
        nodes_per_job,
        n_jobs,
        settings.walltime_s,
        max_jobs_if_unknown,
        n_queued=n_queued,
    )
    if found:
        message = (
            "the jobs would not run at once:\n  " + "\n  ".join(found) + "\n" + text
        )
        if settings.check_queue_limits == "error" and not settings.dry_run:
            raise ValueError(message + "\n(check_queue_limits='warn' submits anyway)")
        logger.warning(message)
        text += "\nproblems:\n  " + "\n  ".join(found)
    return text


def node_worker_command(
    settings: Settings,
    *,
    scheduler_file: str,
    name: str,
    node_offset: int = 0,
    tls: dict | None = None,
    scheduler_file_timeout: float | None = None,
) -> list[str]:
    """``python -m toolviper.dask.hpc.node_worker ...`` for this run's workers (names ``<name>-<node>-<i>``)."""
    command = [
        settings.python,
        "-m",
        "toolviper.dask.hpc.node_worker",
        "--scheduler-file",
        scheduler_file,
        "--name",
        name,
        "--nthreads",
        "1",
        "--memory-limit",
        settings.memory_per_worker,
        "--death-timeout",
        str(int(settings.death_timeout)),
        "--node-offset",
        str(node_offset),
    ]
    if scheduler_file_timeout:
        command += ["--scheduler-file-timeout", str(int(scheduler_file_timeout))]
    if settings.dask_local_dir:
        command += ["--local-directory", settings.dask_local_dir]
    if tls:
        command += [
            "--tls-ca-file",
            tls["ca"],
            "--tls-cert",
            tls["cert"],
            "--tls-key",
            tls["key"],
        ]
    return command + node_worker_options(settings)


def node_worker_options(settings: Settings) -> list[str]:
    """The node_worker options of the placement, environment and preloads (dask-jobqueue gives the others)."""
    command = [
        "--nworkers",
        str(settings.workers_per_node),
        "--numeric-threads",
        str(settings.numeric_threads),
    ]
    if settings.worker_interface:
        command += ["--interface", settings.worker_interface]
    gpus = settings.worker_gpus
    command += [
        "--gpus",
        "none"
        if gpus is None
        else "all"
        if gpus == "all"
        else ",".join(map(str, gpus)),
    ]
    affinity = settings.worker_cpu_affinity
    command += [
        "--cpu-affinity",
        "none"
        if affinity is None
        else affinity
        if isinstance(affinity, str)
        else ";".join(
            placement.format_cpulist(placement.parse_cpulist(a)) for a in affinity
        ),
    ]
    if settings.cpu_map and affinity == "gpu_socket":
        command += ["--cpu-map", json.dumps(settings.cpu_map, separators=(",", ":"))]
    for key, value in settings.worker_env.items():
        command += ["--env", f"{key}={value}"]
    for module in settings.worker_preload:
        command += ["--preload", module]
    return command


def job_prologue(settings: Settings) -> list[str]:
    """Lines before the launch: no PYTHONPATH from modules, the toolviper worker settings, XALT's libcrypto fix-up."""
    from toolviper.dask.client import _worker_settings_prologue

    lines = ["unset PYTHONPATH", *_worker_settings_prologue()]
    if settings.xalt_libcrypto_fix:
        line = slurm.libcrypto_preload(settings.python)
        if line is None:
            raise FileNotFoundError(
                f"xalt_libcrypto_fix: no lib/libcrypto.so.3 next to {settings.python}"
            )
        lines.append(line)
    return lines


def _scheduler_cluster(
    settings: Settings,
    interface: str,
    tls: dict | None,
    scheduler_file: str,
    dashboard_address: str,
    dashboard: bool,
):
    """A cluster that is only a scheduler (its workers come from jobs), writing its address to ``scheduler_file``.
    The scheduler's HTTP server (the dashboard if wanted, and always the /info pages with worker logs and errors,
    /json and /metrics) has no authentication, and TLS covers only Dask's own connections: it binds
    ``dashboard_address``, on the loopback interface. Reach it through an SSH tunnel."""
    security = tls_security(tls)
    with dask.config.set(_http_routes(dashboard)):
        return distributed.LocalCluster(
            n_workers=0,
            interface=interface,
            protocol="tls://" if security else "tcp://",
            security=security,
            dashboard_address=None,
            scheduler_kwargs={
                "scheduler_file": scheduler_file,
                "dashboard": dashboard,
                "dashboard_address": dashboard_address,
            },
        )


def _http_routes(dashboard: bool) -> dict:
    """Without a dashboard the scheduler's HTTP server serves its health check only: its /info pages (worker logs,
    exceptions, call stacks), /json, /metrics and /eventstream have no authentication, and on a shared login node
    every user of that node can reach its loopback port."""
    return (
        {}
        if dashboard
        else {"distributed.scheduler.http.routes": ["distributed.http.health"]}
    )


def _log_dashboard(cluster, where: str) -> None:
    port = getattr(getattr(cluster.scheduler, "http_server", None), "port", None)
    if port:
        logger.info(
            f"dashboard on {where}'s loopback port {port}: ssh -L {port}:localhost:{port} {where}, then "
            f"http://localhost:{port}/status"
        )


def _wait_and_check(client, settings: Settings) -> None:
    """Wait for every worker (bounded: a worker that cannot start must not burn the allocation), then check each
    one's placement."""
    from distributed.exceptions import WorkerStartTimeoutError

    try:
        client.wait_for_workers(
            n_workers=settings.n_workers, timeout=settings.worker_start_timeout
        )
    except (TimeoutError, WorkerStartTimeoutError) as e:
        workers = client.scheduler_info().get("workers", {})
        hosts = sorted({w.get("host") for w in workers.values()})
        raise RuntimeError(
            f"{len(workers)} of {settings.n_workers} workers started in {settings.worker_start_timeout:.0f} s "
            f"(hosts {hosts}): see the job's node logs"
        ) from e
    reports = client.run(
        placement.worker_report, list(settings.worker_env), on_error="return"
    )
    found = []
    for address, report in reports.items():
        found += (
            [f"worker {address}: {report!r}"]
            if isinstance(report, BaseException)
            else placement.problems(report)
        )
    if found:
        raise RuntimeError(
            "the workers do not run where they were placed:\n  " + "\n  ".join(found)
        )
    client.worker_placement = reports


# ------------------------------------------------------------------ dedicated scheduler and driver node


def _driver_command() -> list[str]:
    """The command that started this process, to run again on node 0; refuses what cannot be run again."""
    argv = list(getattr(sys, "orig_argv", []) or [])
    interactive = (
        hasattr(sys, "ps1")
        or "ipykernel" in sys.modules
        or not argv
        or sys.argv[:1] in ([""], ["-c"])
    )
    if interactive or "-c" in argv[1:2]:
        raise ValueError(
            "scheduler='dedicated_node' runs your script again on the job's first node, so it must be a "
            "script (python script.py ...): from python -c, a REPL or a notebook use scheduler='login'"
        )
    script = sys.argv[0]
    if (
        script
        and script != "-m"
        and not os.path.isabs(script)
        and not os.path.exists(script)
    ):
        raise ValueError(f"cannot find the script {script!r} from {os.getcwd()}")
    return [sys.executable, *argv[1:]]


def current_point() -> Any:
    """In a job of :func:`submit_dedicated`: this job's point of the sweep (None elsewhere)."""
    text = os.environ.get(POINT)
    return json.loads(text) if text else None


def _dedicated_scripts(
    settings: Settings, run_dir: str, tls: dict | None, points: list
) -> list[tuple[str, str]]:
    """(sbatch script path, text) per point; each job's wrapper runs the driver on node 0 and the workers elsewhere."""
    driver = _driver_command()
    out = []
    for index, point in enumerate(points):
        scheduler_file = os.path.join(run_dir, f"scheduler-{index}.json")
        exports = {RUN_DIR: run_dir, JOB_INDEX: str(index)}
        if point is not None:
            exports[POINT] = json.dumps(point)
        # the driver writes the scheduler file once your script reaches tacc_client, after its imports, which can take
        # minutes on a cold shared file system: the workers wait for it as long as the job may run
        worker = node_worker_command(
            settings,
            scheduler_file=scheduler_file,
            name=f"tacc{index}",
            node_offset=1,
            tls=tls,
            scheduler_file_timeout=max(settings.walltime_s, settings.death_timeout),
        )
        wrapper = os.path.join(run_dir, f"node-{index}.sh")
        with open(wrapper, "w") as f:
            f.write(
                "\n".join(
                    [
                        "#!/bin/bash",
                        "# generated by toolviper.dask.hpc: node 0 runs the scheduler and the driver, the others the workers",
                        f"cd {shlex.quote(os.getcwd())}",
                        *slurm.env_exports(exports),
                        'if [ "${SLURM_NODEID}" -eq 0 ]; then',
                        f"    export {ROLE}=driver",
                        f"    exec {shlex.join(driver)}",
                        "else",
                        f"    exec {shlex.join(worker)}",
                        "fi",
                        "",
                    ]
                )
            )
        os.chmod(wrapper, 0o700)
        nodes = settings.number_of_nodes + 1
        lines = slurm.header(
            job_name="dask-dedicated",
            queue=settings.queue,
            nodes=nodes,
            walltime=settings.walltime,
            output=os.path.join(run_dir, f"job-{index}-%j.out"),
            account=settings.account,
        )
        body = [
            *job_prologue(settings),
            slurm.warmup_line(settings.python, settings.warm_imports, nodes),
            slurm.srun_line(
                nodes,
                settings.cores_per_node,
                wrapper,
                output=os.path.join(run_dir, f"job-{index}-%j-node%n.out"),
            ),
        ]
        path = os.path.join(run_dir, f"job-{index}.sbatch")
        out.append((path, slurm.script(lines, body)))
    return out


def _submit_dedicated(settings: Settings, points: list | None, wait: bool):
    points = list(points) if points else [None]
    if slurm.in_allocation():
        raise RuntimeError(
            "sbatch does not work inside a job on TACC's systems: submit from a login node"
        )
    if not settings.dry_run:
        slurm.require_slurm()
    check_security_support(settings)
    report = check_limits(
        settings, settings.number_of_nodes + 1, 1, n_queued=len(points)
    )
    warn_about_pythonpath()
    run_dir = new_run_dir(settings, "dedicated")
    tls = write_tls(run_dir) if settings.security else None
    scripts = _dedicated_scripts(settings, run_dir, tls, points)
    for path, text in scripts:
        with open(path, "w") as f:
            f.write(text)
    if settings.dry_run:
        return {"run_dir": run_dir, "scripts": dict(scripts), "limits": report}
    jobs = []
    for index, (path, _) in enumerate(scripts):
        dependency = [f"--dependency=afterany:{jobs[-1]}"] if jobs else []
        try:
            jobs.append(slurm.submit(path, dependency))
        except RuntimeError as e:
            if not jobs:
                raise
            raise RuntimeError(
                f"job {index + 1} of {len(scripts)} was rejected; jobs {', '.join(jobs)} are already "
                f"queued and will run (scancel {' '.join(jobs)} to drop them):\n{e}"
            ) from e
        print(
            f"submitted job {jobs[-1]} ({index + 1} of {len(scripts)}): {settings.number_of_nodes + 1} nodes, "
            "node 0 runs the scheduler and your script",
            flush=True,
        )
    print(f"logs: {run_dir}/job-*.out (node 0: job-*-node0.out)", flush=True)
    if not wait:
        raise SystemExit(0)
    states = [slurm.wait_for_job(job, settings.poll_interval) for job in jobs]
    print(
        f"job states: {dict(zip(jobs, states, strict=True))}"
        + (
            " (UNKNOWN: Slurm's accounting never recorded the end; see the job logs)"
            if "UNKNOWN" in states
            else ""
        ),
        flush=True,
    )
    raise SystemExit(0 if all(s == "COMPLETED" for s in states) else 1)


def _driver(settings: Settings):
    """Node 0 of a dedicated-node job: start the scheduler, wait for the workers, return the client."""
    from toolviper.dask.client import _set_up_dask

    run_dir, index = os.environ[RUN_DIR], os.environ.get(JOB_INDEX, "0")
    tls = tls_paths(run_dir)
    if (
        settings.security and tls is None
    ):  # never fall back to a scheduler anyone on the cluster could use
        raise RuntimeError(
            f"security=True but the run's certificate is missing ({run_dir}/tls; purged from $SCRATCH?): "
            "submit again"
        )
    _set_up_dask(settings.dask_local_dir, settings.numeric_threads)
    interface = (
        settings.scheduler_interface
        or settings.system.compute_interface
        or network.scheduler_interface()
    )
    address = f"127.0.0.1:{settings.dashboard_port or 0}"  # loopback only: ssh -L <port>:localhost:<port> <node>
    cluster = _scheduler_cluster(
        settings,
        interface,
        tls,
        os.path.join(run_dir, f"scheduler-{index}.json"),
        address,
        dashboard=settings.dashboard_port is not None,
    )
    if settings.dashboard_port is not None:
        _log_dashboard(cluster, os.uname().nodename)
    client = toolviper.dask.menrva.MenrvaClient(cluster, connect_by_address=True)
    try:
        _wait_and_check(client, settings)
    except BaseException:
        client.shutdown()
        raise

    def shutdown():  # the workers end with the scheduler, so the job's other tasks finish too
        try:
            client.shutdown()
        except Exception:
            pass

    atexit.register(shutdown)
    logger.info(
        f"driver on {os.uname().nodename}: {settings.n_workers} workers on {settings.number_of_nodes} nodes"
    )
    return client


# ------------------------------------------------------------------ scheduler on the login node


def _login(settings: Settings):
    if slurm.in_allocation():
        raise RuntimeError(
            "sbatch does not work inside a job on TACC's systems: run scheduler='login' on a login node"
        )
    if not settings.dry_run:
        slurm.require_slurm()
    check_security_support(settings)
    report = check_limits(settings, settings.number_of_nodes, 1)
    warn_about_pythonpath()
    run_dir = new_run_dir(settings, "login")
    tls = write_tls(run_dir) if settings.security else None
    scheduler_file = os.path.join(run_dir, "scheduler.json")
    worker = node_worker_command(
        settings, scheduler_file=scheduler_file, name="tacc", tls=tls
    )
    lines = slurm.header(
        job_name="dask-workers",
        queue=settings.queue,
        nodes=settings.number_of_nodes,
        walltime=settings.walltime,
        output=os.path.join(run_dir, "job-%j.out"),
        account=settings.account,
    )
    body = [
        *job_prologue(settings),
        slurm.warmup_line(
            settings.python, settings.warm_imports, settings.number_of_nodes
        ),
        slurm.srun_line(
            settings.number_of_nodes,
            settings.cores_per_node,
            shlex.join(worker),
            output=os.path.join(run_dir, "job-%j-node%n.out"),
        ),
    ]
    path = os.path.join(run_dir, "workers.sbatch")
    text = slurm.script(lines, body)
    with open(path, "w") as f:
        f.write(text)
    if settings.dry_run:
        return {"run_dir": run_dir, "scripts": {path: text}, "limits": report}

    from toolviper.dask.client import _set_up_dask

    _set_up_dask(settings.dask_local_dir, settings.numeric_threads)
    interface = (
        settings.scheduler_interface
        or settings.system.login_interface
        or network.scheduler_interface()
    )
    cluster = _scheduler_cluster(
        settings,
        interface,
        tls,
        scheduler_file,
        f"localhost:{settings.dashboard_port or 0}",
        dashboard=settings.dashboard_port is not None,
    )
    if settings.dashboard_port is not None:
        _log_dashboard(
            cluster, "this login node (other users of the node can reach it too)"
        )
    job_id = None
    guard = None
    client = None
    try:
        job_id = slurm.submit(path)
        guard = _signal_guard(job_id, cluster)
        print(
            f"submitted worker job {job_id} ({settings.number_of_nodes} nodes); logs: {run_dir}",
            flush=True,
        )
        client = toolviper.dask.menrva.MenrvaClient(cluster, connect_by_address=True)
        _wait_and_check(client, settings)
    except BaseException:
        slurm.cancel(job_id)
        if guard:
            guard.restore()
        if client is not None:
            client.close()
        cluster.close()
        raise
    client.tacc_job_id = job_id
    client.on_shutdown += [lambda: slurm.cancel(job_id)] + (
        [guard.restore] if guard else []
    )
    weakref.finalize(client, slurm.cancel, job_id)
    atexit.register(slurm.cancel, job_id)
    return client


def _signal_guard(job_id: str | None, cluster) -> slurm.CancelOnSignal | None:
    """SIGHUP/SIGTERM cancel the job and close the cluster; signal handlers can be installed from the main thread
    only, so elsewhere the run is unguarded (logged)."""
    if threading.current_thread() is not threading.main_thread():
        logger.info(
            "not on the main thread: SIGHUP and SIGTERM will not cancel this run's jobs"
        )
        return None
    return slurm.CancelOnSignal(job_id, cleanup=cluster.close).install()


# ------------------------------------------------------------------ one job per node group (dask-jobqueue)


def _jobqueue():
    """dask_jobqueue, imported here only: its import replaces the SIGINT handler, which is put back. Its config
    defaults (``jobqueue.*``, registered when it is first imported) are registered again when the Dask config no
    longer has them (a config replaced after that import)."""
    from toolviper.dask.client import _import_keeping_sigint

    dask_jobqueue = _import_keeping_sigint("dask_jobqueue")
    if dask.config.get("jobqueue", default=None) is None:
        import yaml

        with open(
            os.path.join(os.path.dirname(dask_jobqueue.__file__), "jobqueue.yaml")
        ) as f:
            dask.config.update_defaults(yaml.safe_load(f))
    return dask_jobqueue


def job_name(worker_name, grouped: bool) -> str:
    """The job (worker spec name) of a dask-jobqueue worker: ``<job>-<j>`` when the job has several workers, else
    ``<job>`` itself."""
    name = str(worker_name)
    return name.rsplit("-", 1)[0] if grouped else name


def job_key(worker_state, grouped: bool) -> str:
    """Adaptive's ``worker_key``: workers of one job are retired together."""
    return job_name(worker_state.name, grouped)


def note_jobs(first_seen: dict, worker_names, grouped: bool, now: float) -> None:
    """Record when each running job (from its workers' names) was first seen; forget jobs that are gone."""
    running = {job_name(name, grouped) for name in worker_names if name is not None}
    for job in running:
        first_seen.setdefault(job, now)
    for job in list(first_seen):
        if job not in running:
            del first_seen[job]


def spare_young(
    names, first_seen: dict, grouped: bool, now: float, minimum_billed_s: float
) -> tuple[list, list]:
    """(kept, closing): the workers of jobs seen less than ``minimum_billed_s`` ago are kept."""
    young = {job for job, seen in first_seen.items() if now - seen < minimum_billed_s}
    kept = [n for n in names if job_name(n, grouped) in young]
    return kept, [n for n in names if n not in kept]


def tacc_slurm_cluster_class():
    """dask-jobqueue's SLURMCluster for TACC: ``sbatch --parsable`` and a banner-proof job id, -N and
    --ntasks-per-node=1 instead of -n 1, no --mem, node_worker as the worker command, and ``adapt`` that retires
    whole jobs and spares a job until it has run TACC's billed minimum (15 minutes)."""
    dask_jobqueue = _jobqueue()
    from distributed.deploy.adaptive import Adaptive

    class TaccSLURMJob(dask_jobqueue.slurm.SLURMJob):
        submit_command = "sbatch --parsable"

        def _job_id_from_submit_output(self, out):
            job_id = slurm.parse_job_id(out)
            if job_id is None:
                raise ValueError(f"no job id in sbatch's output:\n{out}")
            return job_id

    class TaccAdaptive(Adaptive):
        """Scales by whole jobs (``worker_key``), and does not retire the workers of a job that started less than
        ``minimum_billed_s`` ago (it is billed for that long anyway). A job's start is when one of its workers first
        appeared, noted on every adapt cycle; a job still pending has no workers and is dropped at once."""

        def __init__(
            self, *args, minimum_billed_s: float = 900.0, grouped: bool = True, **kwargs
        ):
            self._minimum_billed_s, self._grouped, self._first_seen = (
                minimum_billed_s,
                grouped,
                {},
            )
            super().__init__(
                *args, worker_key=functools.partial(job_key, grouped=grouped), **kwargs
            )

        def _note(self) -> None:
            names = [
                info.get("name")
                for info in (self.cluster.scheduler_info.get("workers") or {}).values()
            ]
            note_jobs(self._first_seen, names, self._grouped, time.time())

        async def recommendations(self, target):
            self._note()
            return await super().recommendations(target)

        async def workers_to_close(self, target):
            names = await super().workers_to_close(target)
            self._note()
            kept, closing = spare_young(
                names,
                self._first_seen,
                self._grouped,
                time.time(),
                self._minimum_billed_s,
            )
            if kept:
                logger.info(
                    f"not retiring {len(kept)} workers of jobs younger than the billed "
                    f"{self._minimum_billed_s / 60:.0f} minutes"
                )
            return closing

    class TaccSLURMCluster(dask_jobqueue.SLURMCluster):
        job_cls = TaccSLURMJob

        def __init__(self, *args, minimum_billed_s: float = 900.0, **kwargs):
            self._minimum_billed_s = minimum_billed_s
            super().__init__(*args, **kwargs)

        def adapt(self, *args, **kwargs):
            grouped = self._dummy_job.worker_processes > 1
            kwargs.setdefault(
                "Adaptive",
                functools.partial(
                    TaccAdaptive,
                    minimum_billed_s=self._minimum_billed_s,
                    grouped=grouped,
                ),
            )
            return super().adapt(*args, **kwargs)

    return TaccSLURMCluster


def _per_node(settings: Settings):
    if slurm.in_allocation():
        raise RuntimeError(
            "sbatch does not work inside a job on TACC's systems: run jobs='per_node' on a login node"
        )
    check_security_support(settings)
    n_jobs = (
        settings.number_of_nodes // settings.nodes_per_job
    )  # resolve() checked it divides
    report = check_limits(settings, settings.nodes_per_job, n_jobs, MAX_JOBS_IF_UNKNOWN)
    warn_about_pythonpath()
    run_dir = new_run_dir(settings, "per-node")
    tls = write_tls(run_dir) if settings.security else None
    per_job = settings.workers_per_node * settings.nodes_per_job
    # jobqueue gives the scheduler, --name, --nthreads, --memory-limit, --death-timeout, --local-directory, the
    # protocol and the TLS files itself, and joins every argument with spaces, unquoted: quote ours
    options = [
        "--names",
        "jobqueue",
        "--job-workers",
        str(per_job),
        *node_worker_options(settings),
    ]
    options = [shlex.quote(str(option)) for option in options]
    python = settings.python
    if settings.nodes_per_job > 1:
        python = slurm.srun_line(
            settings.nodes_per_job,
            settings.cores_per_node,
            settings.python,
            output=os.path.join(run_dir, "job-%j-node%n.out"),
        )
    prologue = job_prologue(settings)
    warmup = slurm.warmup_line(
        settings.python, settings.warm_imports, settings.nodes_per_job
    )
    if warmup:
        prologue.append(warmup)
    interface = (
        settings.scheduler_interface
        or settings.system.login_interface
        or (None if settings.dry_run else network.scheduler_interface())
    )
    if not settings.dry_run:  # a dry run leaves this process's Dask config alone
        from toolviper.dask.client import _set_up_dask

        _set_up_dask(
            settings.dask_local_dir, settings.numeric_threads
        )  # the scheduler runs in this process
    cluster_class = tacc_slurm_cluster_class()
    dashboard = settings.dashboard_port is not None
    # no authentication: loopback only, and without a dashboard only the health check
    scheduler_options = {
        "dashboard": dashboard,
        "dashboard_address": f"localhost:{settings.dashboard_port or 0}",
    }
    if interface:
        scheduler_options["interface"] = interface
    with dask.config.set(_http_routes(dashboard)):
        cluster = _make_cluster(
            cluster_class,
            settings,
            per_job,
            run_dir,
            python,
            options,
            prologue,
            tls,
            scheduler_options,
        )
    if settings.dry_run:
        text = cluster.job_script()
        cluster.close()
        return {"run_dir": run_dir, "scripts": {"per job": text}, "limits": report}
    if dashboard:
        _log_dashboard(
            cluster, "this login node (other users of the node can reach it too)"
        )
    guard = None
    client = None
    try:
        guard = _signal_guard(None, cluster)  # closing the cluster cancels its jobs
        client = toolviper.dask.menrva.MenrvaClient(cluster, connect_by_address=True)
        # submit now and wait for sbatch: queued through scale(), a rejection would only be logged in the background
        for _ in range(n_jobs):
            cluster.worker_spec.update(cluster.new_worker_spec())
        cluster.sync(cluster._correct_state)
        unsubmitted = [
            name
            for name, job in cluster.workers.items()
            if not getattr(job, "job_id", None)
        ]
        if unsubmitted:
            raise RuntimeError(f"jobs {unsubmitted} were not submitted")
        _wait_and_check(client, settings)
    except BaseException:
        if guard:
            guard.restore()
        if client is not None:
            client.close()
        cluster.close()
        raise
    client.tacc_cluster = cluster  # scale with client.tacc_cluster.scale(jobs=...) or .adapt(minimum_jobs=...)
    if guard:
        client.on_shutdown.append(guard.restore)
    return client


def _make_cluster(
    cluster_class,
    settings: Settings,
    per_job: int,
    run_dir: str,
    python: str,
    options: list,
    prologue: list,
    tls: dict | None,
    scheduler_options: dict,
):
    return cluster_class(
        minimum_billed_s=settings.system.minimum_billed_s,
        processes=per_job,
        cores=per_job,
        memory=dask.utils.format_bytes(
            dask.utils.parse_bytes(settings.memory_per_worker) * per_job
        ).replace(" ", ""),
        job_cpu=settings.cores_per_node,
        queue=settings.queue,
        account=settings.account,
        walltime=settings.walltime,
        job_name="toolviper",
        log_directory=run_dir,
        local_directory=settings.dask_local_dir,
        python=python,
        worker_command="toolviper.dask.hpc.node_worker",
        worker_extra_args=options,
        job_directives_skip=["--mem", "-n 1"],
        job_extra_directives=[f"-N {settings.nodes_per_job}", "--ntasks-per-node=1"],
        job_script_prologue=prologue,
        death_timeout=settings.death_timeout,
        protocol="tls://" if tls else None,
        security=tls_security(tls),
        scheduler_options=scheduler_options,
    )


# ------------------------------------------------------------------ the entry points

_ARGUMENTS = (
    "number_of_nodes",
    "queue",
    "walltime",
    "account",
    "system",
    "jobs",
    "scheduler",
    "nodes_per_job",
    "workers_per_node",
    "cores_per_node",
    "memory_per_node",
    "worker_numeric_threads",
    "worker_gpus",
    "worker_cpu_affinity",
    "worker_env",
    "scheduler_interface",
    "worker_interface",
    "python_env_dir",
    "dask_local_dir",
    "log_dir",
    "security",
    "dashboard_port",
    "death_timeout",
    "worker_start_timeout",
    "poll_interval",
    "check_queue_limits",
    "allow_login_node",
    "dry_run",
    "wait",
    "worker_preload",
    "warm_imports",
    "xalt_libcrypto_fix",
)


@parameter.validate()
def tacc_client(
    number_of_nodes: int,
    queue: str,
    walltime: str,
    account: str | None = None,
    system: str | None = None,
    jobs: str = "single",
    scheduler: str = "dedicated_node",
    nodes_per_job: int = 1,
    workers_per_node: int | None = None,
    cores_per_node: int | None = None,
    memory_per_node: str | None = None,
    worker_numeric_threads: int | None = None,
    worker_gpus: str | list[int] | None = "all",
    worker_cpu_affinity: str | list | None = "gpu_socket",
    worker_env: dict[str, Any] | None = None,
    scheduler_interface: str | None = None,
    worker_interface: str | None = None,
    python_env_dir: str | None = None,
    dask_local_dir: str = "/tmp",
    log_dir: str | None = None,
    security: bool = True,
    dashboard_port: int | None = None,
    death_timeout: float = 300,
    worker_start_timeout: float = 900,
    poll_interval: float = 120,
    check_queue_limits: str = "error",
    allow_login_node: bool = False,
    dry_run: bool = False,
    wait: bool = False,
    worker_preload: list[str] | None = None,
    warm_imports: list[str] | None = None,
    xalt_libcrypto_fix: bool = False,
):
    """A Dask client on a TACC system's compute nodes (see the module's documentation for the modes).

    Parameters
    ----------
    number_of_nodes : int
        Worker nodes (the dedicated-node mode adds one node for the scheduler and driver).
    queue : str
        The queue (Slurm partition), e.g. "gpu" on Horizon or "gg" on Vista.
    walltime : str
        The jobs' wall time, e.g. "02:00:00".
    account : str, optional
        The project to charge (-A); needed only when your login has several.
    system : str, optional
        "horizon", "vista", "stampede3" or "lonestar6". Default: detected from the host name.
    jobs : {"single", "per_node"}
        One job for every node, or one job per ``nodes_per_job`` nodes (dask-jobqueue; can scale).
    scheduler : {"dedicated_node", "login"}
        With ``jobs="single"``: the scheduler and driver on node 0 of the job, or in this process on the login node.
    nodes_per_job : int
        Nodes per job with ``jobs="per_node"``.
    workers_per_node : int, optional
        Default: one per GPU with ``worker_gpus="all"``, one per entry of a ``worker_gpus`` or
        ``worker_cpu_affinity`` list, else 1.
    cores_per_node, memory_per_node : optional
        Default: the queue's node (memory: 90 % of it), split evenly among the node's workers.
    worker_numeric_threads : int, optional
        OMP_NUM_THREADS, MKL_NUM_THREADS and OPENBLAS_NUM_THREADS of every worker (one value for all: they are set
        before the worker processes start). Default: the smallest worker CPU share on the node.
    worker_gpus, worker_cpu_affinity, worker_env : optional
        As in ``local_client``. Ignored (GPU settings) on queues without NVIDIA GPUs.
    scheduler_interface, worker_interface : str, optional
        Default: an InfiniBand interface for the scheduler, and for each worker the interface on the scheduler's
        subnet.
    python_env_dir : str, optional
        The Python of the jobs. Default: this one (``sys.executable``).
    dask_local_dir : str
        Dask's local directory on every node (default /tmp, node-local on TACC).
    log_dir : str, optional
        Where each run's folder goes (scripts, logs, scheduler files, certificates). Default: $SCRATCH/toolviper-tacc.
    security : bool
        TLS with a certificate made for the run (multi-node modes); needs the ``cryptography`` package.
    dashboard_port : int, optional
        Serve a dashboard on this port (0: a free one) of the scheduler's loopback interface; the log says how to
        tunnel to it. Default: no dashboard, and the scheduler's HTTP server serves only its health check (it has no
        authentication; on a login node every user of that node can reach its loopback ports).
    death_timeout, worker_start_timeout, poll_interval : float
        Seconds: a worker without its scheduler stops; the driver gives up waiting for the workers; between job
        state checks.
    check_queue_limits : {"error", "warn", "off"}
        Before submitting, whether the jobs would run at once within the queue's limits.
    allow_login_node : bool
        Needed for the modes that run the scheduler (and your script) on a login node.
    dry_run : bool
        Return {"run_dir", "scripts", "limits"} and submit nothing.
    wait : bool
        Dedicated-node mode: wait for the job(s) and exit with their outcome.
    worker_preload : list of str, optional
        Worker preload modules.
    warm_imports : list of str, optional
        Modules imported once per node before the workers start (a warm page cache for many workers).
    xalt_libcrypto_fix : bool
        Put the environment's libcrypto first in LD_PRELOAD (TACC's XALT breaks Python's ssl on some systems).

    Returns
    -------
    MenrvaClient, or dict with ``dry_run``. In the dedicated-node mode the login node's process exits after
    submitting; the client is returned on the job's node 0. Workers' placements are in ``client.worker_placement``;
    with ``jobs="per_node"`` the cluster is ``client.tacc_cluster``.
    """
    args = {name: value for name, value in locals().items() if name in _ARGUMENTS}
    return _dispatch(args, points=None)


@parameter.validate()
def submit_dedicated(
    points: list,
    number_of_nodes: int,
    queue: str,
    walltime: str,
    account: str | None = None,
    system: str | None = None,
    workers_per_node: int | None = None,
    cores_per_node: int | None = None,
    memory_per_node: str | None = None,
    worker_numeric_threads: int | None = None,
    worker_gpus: str | list[int] | None = "all",
    worker_cpu_affinity: str | list | None = "gpu_socket",
    worker_env: dict[str, Any] | None = None,
    scheduler_interface: str | None = None,
    worker_interface: str | None = None,
    python_env_dir: str | None = None,
    dask_local_dir: str = "/tmp",
    log_dir: str | None = None,
    security: bool = True,
    dashboard_port: int | None = None,
    death_timeout: float = 300,
    worker_start_timeout: float = 900,
    poll_interval: float = 120,
    check_queue_limits: str = "error",
    dry_run: bool = False,
    wait: bool = False,
    worker_preload: list[str] | None = None,
    warm_imports: list[str] | None = None,
    xalt_libcrypto_fix: bool = False,
):
    """Sweeps in the dedicated-node mode: one job per point (any JSON value), each starting after the previous one
    ends (``afterany``), checked against the queue's limit on queued jobs. In each job, node 0 runs your script with
    :func:`current_point` giving its point, and calls ``tacc_client`` with the same arguments (``points`` aside) to
    get its client. Arguments as ``tacc_client``."""
    if not points:
        raise ValueError("points: at least one point")
    args = {name: value for name, value in locals().items() if name in _ARGUMENTS}
    args |= {
        "jobs": "single",
        "scheduler": "dedicated_node",
        "nodes_per_job": 1,
        "allow_login_node": False,
    }
    return _dispatch(args, points=list(points))


def _dispatch(args: dict, points: list | None):
    if args["jobs"] not in ("single", "per_node"):
        raise ValueError(f"jobs={args['jobs']!r}: 'single' or 'per_node'")
    if args["scheduler"] not in ("dedicated_node", "login"):
        raise ValueError(
            f"scheduler={args['scheduler']!r}: 'dedicated_node' or 'login'"
        )
    if args["check_queue_limits"] not in ("error", "warn", "off"):
        raise ValueError(
            f"check_queue_limits={args['check_queue_limits']!r}: 'error', 'warn' or 'off'"
        )
    if args["jobs"] == "single" and args["nodes_per_job"] != 1:
        raise ValueError("nodes_per_job applies to jobs='per_node'")
    settings = resolve(args)
    if os.environ.get(ROLE) == "driver":
        return _driver(settings)
    if slurm.in_allocation() and not settings.dry_run:
        if settings.number_of_nodes == 1 and settings.jobs == "single":
            return _local(settings)
        raise RuntimeError(
            "inside a job sbatch does not work on TACC's systems: use number_of_nodes=1 here (a "
            "local cluster on this node), or call tacc_client on a login node"
        )
    login_modes = settings.jobs == "per_node" or settings.scheduler == "login"
    if login_modes and not args["allow_login_node"] and not settings.dry_run:
        raise ValueError(
            "this mode runs the Dask scheduler and your script on the login node: pass "
            "allow_login_node=True (keep the script light; heavy work belongs on compute nodes), or use "
            "scheduler='dedicated_node'"
        )
    if settings.jobs == "per_node":
        return _per_node(settings)
    if settings.scheduler == "login":
        return _login(settings)
    return _submit_dedicated(settings, points, args["wait"])


def merged_preloads(extra: list[str], config=None) -> dict:
    """Dask config entries that add ``extra`` worker preloads to the configured ones ({} without any): a single
    configured preload may be a string, and a per-preload argv list gets an empty argv for each added module."""
    if not extra:
        return {}
    get = (
        (lambda key: config.get(key))
        if config is not None
        else (lambda key: dask.config.get(key, default=None))
    )
    preload = get("distributed.worker.preload")
    preload = [preload] if isinstance(preload, str) else list(preload or [])
    argv = get("distributed.worker.preload-argv")
    out = {"distributed.worker.preload": preload + list(extra)}
    if argv and not isinstance(
        argv[0], str
    ):  # one argv per preload: keep the lengths equal
        out["distributed.worker.preload-argv"] = list(argv) + [[] for _ in extra]
    return out


def _local(settings: Settings):
    """Inside a one-node job: a local cluster with the same worker placement as the multi-node modes (the profile's
    GPU-to-CPU map as the last source) and the same worker preloads."""
    from toolviper.dask.client import local_client

    # the thread counts as worker_env, which wins over inherited values (TACC presets OMP_NUM_THREADS=1)
    threads = {
        k: str(settings.numeric_threads)
        for k in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS")
    }
    env = {**threads, **settings.worker_env}
    with (
        dask.config.set(merged_preloads(settings.worker_preload)),
        placement.profile_cpu_map(settings.cpu_map),
    ):
        return local_client(
            cores=settings.workers_per_node,
            memory_limit=settings.memory_per_worker,
            dask_local_dir=settings.dask_local_dir,
            dashboard_address=None,
            worker_numeric_threads=settings.numeric_threads,
            worker_gpus=settings.worker_gpus,
            worker_cpu_affinity=settings.worker_cpu_affinity,
            worker_env=env,
        )
