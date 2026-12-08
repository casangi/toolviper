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
    (``allow_login_node=True``).

Inside a job (an idev session or a batch script) sbatch does not work: ``number_of_nodes=1`` gives a
``local_client`` with the same worker placement there, and the other modes refuse.

Every mode places one worker per GPU by default, pinned to an equal share of its GPU's socket
(``worker_gpus="all"``, ``worker_cpu_affinity="gpu_socket"``; ignored on queues without NVIDIA GPUs), and checks
each worker after start-up (toolviper.dask.placement). Before submitting, the queue's limits are checked
(``check_queue_limits``; toolviper.dask.hpc.limits). Multi-node clusters use TLS with a certificate made for the run
(``security=True``), kept in the run's folder, which only you can read; a Dask scheduler without it would run code
from anyone on the cluster who connects to it. ``dry_run=True`` returns the job scripts and the limits report and
submits nothing.
"""

from __future__ import annotations

import atexit
import dataclasses
import json
import math
import os
import shlex
import signal
import subprocess
import sys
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


def resolve(args: dict) -> Settings:
    system = profiles.get_system(args["system"])
    queue = system.queue(args["queue"])
    walltime_s = limits.slurm_seconds(args["walltime"])
    if walltime_s is None:
        raise ValueError(f"walltime={args['walltime']!r}: a Slurm time such as 02:00:00")
    if args["number_of_nodes"] < 1:
        raise ValueError("number_of_nodes must be at least 1")
    gpus, affinity = args["worker_gpus"], args["worker_cpu_affinity"]
    nvidia = queue.gpus > 0 and queue.gpu_vendor == "nvidia"
    if not nvidia and (gpus is not None or affinity == "gpu_socket"):
        logger.info(f"{system.name} queue {queue.name} has no NVIDIA GPUs: the workers get no GPU of their own")
        gpus = None
        affinity = None if affinity == "gpu_socket" else affinity
    workers = args["workers_per_node"] or (queue.gpus if gpus == "all" else len(gpus) if isinstance(gpus, list) else 1)
    cores = args["cores_per_node"] or queue.cores
    memory = args["memory_per_node"] or f"{int(queue.memory_gb * 0.9)}GB"  # leave the OS and page cache a share
    per_worker = dask.utils.parse_bytes(memory) // workers
    if per_worker <= 0:
        raise ValueError(f"memory_per_node={memory!r} gives the {workers} workers no memory")
    scratch = os.environ.get("SCRATCH") or os.path.expanduser("~")
    env = {str(k): str(v) for k, v in (args["worker_env"] or {}).items()}
    return Settings(
        number_of_nodes=args["number_of_nodes"], queue=queue.name, walltime=args["walltime"], walltime_s=walltime_s,
        account=args["account"], system=system, jobs=args["jobs"], scheduler=args["scheduler"],
        nodes_per_job=args["nodes_per_job"], workers_per_node=workers, cores_per_node=cores,
        memory_per_worker=dask.utils.format_bytes(per_worker).replace(" ", ""),
        numeric_threads=args["worker_numeric_threads"] or max(1, cores // workers),
        worker_gpus=gpus, worker_cpu_affinity=affinity, cpu_map=queue.gpu_cpu_map, worker_env=env,
        scheduler_interface=args["scheduler_interface"], worker_interface=args["worker_interface"],
        python=args["python_env_dir"] or sys.executable, dask_local_dir=args["dask_local_dir"],
        log_dir=slurm.expand_path(args["log_dir"] or os.path.join(scratch, "toolviper-tacc")),
        security=args["security"], dashboard_port=args["dashboard_port"], death_timeout=args["death_timeout"],
        worker_start_timeout=args["worker_start_timeout"], poll_interval=args["poll_interval"],
        check_queue_limits=args["check_queue_limits"], worker_preload=list(args["worker_preload"] or []),
        warm_imports=list(args["warm_imports"] or []), xalt_libcrypto_fix=args["xalt_libcrypto_fix"],
        dry_run=args["dry_run"],
    )


# ------------------------------------------------------------------ shared pieces


def new_run_dir(settings: Settings, label: str) -> str:
    """A folder for this run's scripts, scheduler files, certificates and logs, readable by its owner only."""
    path = os.path.join(settings.log_dir, f"{time.strftime('%Y%m%d-%H%M%S')}-{label}-{uuid.uuid4().hex[:6]}")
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
    for name, text in (("ca", temporary.tls_ca_file), ("cert", temporary.tls_scheduler_cert),
                       ("key", temporary.tls_scheduler_key)):
        paths[name] = os.path.join(folder, f"{name}.pem")
        descriptor = os.open(paths[name], os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "w") as f:
            f.write(text)
    return paths


def tls_security(paths: dict[str, str] | None):
    if not paths:
        return None
    from distributed.security import Security

    return Security(tls_ca_file=paths["ca"], tls_scheduler_cert=paths["cert"], tls_scheduler_key=paths["key"],
                    tls_worker_cert=paths["cert"], tls_worker_key=paths["key"], tls_client_cert=paths["cert"],
                    tls_client_key=paths["key"], require_encryption=True)


def tls_paths(run_dir: str) -> dict[str, str] | None:
    folder = os.path.join(run_dir, "tls")
    if not os.path.isdir(folder):
        return None
    return {name: os.path.join(folder, f"{name}.pem") for name in ("ca", "cert", "key")}


def check_limits(settings: Settings, nodes_per_job: int, n_jobs: int, max_jobs_if_unknown: int | None = None,
                 run=subprocess.run, n_queued: int | None = None) -> str:
    """The limits report; raises (``check_queue_limits="error"``) or logs (``"warn"``) when the jobs would not run at
    once. ``"off"`` skips the check."""
    if settings.check_queue_limits == "off":
        return "queue limits not checked (check_queue_limits='off')"
    found_limits = limits.queue_limits(settings.queue, settings.system, run)
    usage = limits.queue_usage(settings.queue, run=run)
    text = limits.report(found_limits, usage, nodes_per_job, n_jobs, settings.walltime_s)
    found = limits.check(found_limits, usage, nodes_per_job, n_jobs, settings.walltime_s, max_jobs_if_unknown,
                         n_queued=n_queued)
    if found:
        message = "the jobs would not run at once:\n  " + "\n  ".join(found) + "\n" + text
        if settings.check_queue_limits == "error" and not settings.dry_run:
            raise ValueError(message + "\n(check_queue_limits='warn' submits anyway)")
        logger.warning(message)
        text += "\nproblems:\n  " + "\n  ".join(found)
    return text


def node_worker_command(settings: Settings, *, scheduler_file: str, name: str, node_offset: int = 0,
                        tls: dict | None = None) -> list[str]:
    """``python -m toolviper.dask.hpc.node_worker ...`` for this run's workers (names ``<name>-<node>-<i>``)."""
    command = [settings.python, "-m", "toolviper.dask.hpc.node_worker", "--scheduler-file", scheduler_file,
               "--name", name, "--nthreads", "1", "--memory-limit", settings.memory_per_worker,
               "--death-timeout", str(int(settings.death_timeout)), "--node-offset", str(node_offset)]
    if settings.dask_local_dir:
        command += ["--local-directory", settings.dask_local_dir]
    if tls:
        command += ["--tls-ca-file", tls["ca"], "--tls-cert", tls["cert"], "--tls-key", tls["key"]]
    return command + node_worker_options(settings)


def node_worker_options(settings: Settings) -> list[str]:
    """The node_worker options of the placement, environment and preloads (dask-jobqueue gives the others)."""
    command = ["--nworkers", str(settings.workers_per_node), "--numeric-threads", str(settings.numeric_threads)]
    if settings.worker_interface:
        command += ["--interface", settings.worker_interface]
    gpus = settings.worker_gpus
    command += ["--gpus", "none" if gpus is None else "all" if gpus == "all" else ",".join(map(str, gpus))]
    affinity = settings.worker_cpu_affinity
    command += ["--cpu-affinity", "none" if affinity is None else affinity if isinstance(affinity, str)
                else ";".join(placement.format_cpulist(placement.parse_cpulist(a)) for a in affinity)]
    if settings.cpu_map and affinity == "gpu_socket":
        command += ["--cpu-map", json.dumps(settings.cpu_map)]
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
            raise FileNotFoundError(f"xalt_libcrypto_fix: no lib/libcrypto.so.3 next to {settings.python}")
        lines.append(line)
    return lines


def _scheduler_cluster(settings: Settings, interface: str, tls: dict | None, scheduler_file: str,
                       dashboard_address: str | None):
    """A cluster that is only a scheduler (its workers come from jobs), writing its address to ``scheduler_file``."""
    security = tls_security(tls)
    return distributed.LocalCluster(n_workers=0, interface=interface, protocol="tls://" if security else "tcp://",
                                    security=security, dashboard_address=dashboard_address,
                                    scheduler_kwargs={"scheduler_file": scheduler_file})


def _wait_and_check(client, settings: Settings) -> None:
    """Wait for every worker (bounded: a worker that cannot start must not burn the allocation), then check each
    one's placement."""
    from distributed.exceptions import WorkerStartTimeoutError

    try:
        client.wait_for_workers(n_workers=settings.n_workers, timeout=settings.worker_start_timeout)
    except (TimeoutError, WorkerStartTimeoutError) as e:
        workers = client.scheduler_info().get("workers", {})
        hosts = sorted({w.get("host") for w in workers.values()})
        raise RuntimeError(f"{len(workers)} of {settings.n_workers} workers started in {settings.worker_start_timeout:.0f} s "
                           f"(hosts {hosts}): see the job's node logs") from e
    reports = client.run(placement.worker_report, list(settings.worker_env), on_error="return")
    found = []
    for address, report in reports.items():
        found += ([f"worker {address}: {report!r}"] if isinstance(report, BaseException) else placement.problems(report))
    if found:
        raise RuntimeError("the workers do not run where they were placed:\n  " + "\n  ".join(found))
    client.worker_placement = reports


# ------------------------------------------------------------------ dedicated scheduler and driver node


def _driver_command() -> list[str]:
    """The command that started this process, to run again on node 0; refuses what cannot be run again."""
    argv = list(getattr(sys, "orig_argv", []) or [])
    interactive = hasattr(sys, "ps1") or "ipykernel" in sys.modules or not argv or sys.argv[:1] in ([""], ["-c"])
    if interactive or "-c" in argv[1:2]:
        raise ValueError("scheduler='dedicated_node' runs your script again on the job's first node, so it must be a "
                         "script (python script.py ...): from python -c, a REPL or a notebook use scheduler='login'")
    script = sys.argv[0]
    if script and script != "-m" and not os.path.isabs(script) and not os.path.exists(script):
        raise ValueError(f"cannot find the script {script!r} from {os.getcwd()}")
    return [sys.executable, *argv[1:]]


def current_point() -> Any:
    """In a job of :func:`submit_dedicated`: this job's point of the sweep (None elsewhere)."""
    text = os.environ.get(POINT)
    return json.loads(text) if text else None


def _dedicated_scripts(settings: Settings, run_dir: str, tls: dict | None, points: list) -> list[tuple[str, str]]:
    """(sbatch script path, text) per point; each job's wrapper runs the driver on node 0 and the workers elsewhere."""
    driver = _driver_command()
    out = []
    for index, point in enumerate(points):
        scheduler_file = os.path.join(run_dir, f"scheduler-{index}.json")
        exports = {RUN_DIR: run_dir, JOB_INDEX: str(index)}
        if point is not None:
            exports[POINT] = json.dumps(point)
        worker = node_worker_command(settings, scheduler_file=scheduler_file, name=f"tacc{index}", node_offset=1, tls=tls)
        wrapper = os.path.join(run_dir, f"node-{index}.sh")
        with open(wrapper, "w") as f:
            f.write("\n".join([
                "#!/bin/bash",
                "# generated by toolviper.dask.hpc: node 0 runs the scheduler and the driver, the others the workers",
                f"cd {shlex.quote(os.getcwd())}",
                *slurm.env_exports(exports),
                'if [ "${SLURM_NODEID}" -eq 0 ]; then',
                f"    export {ROLE}=driver",
                f"    exec {shlex.join(driver)}",
                "else",
                f"    exec {shlex.join(worker)}",
                "fi", ""]))
        os.chmod(wrapper, 0o700)
        nodes = settings.number_of_nodes + 1
        lines = slurm.header(job_name="dask-dedicated", queue=settings.queue, nodes=nodes, walltime=settings.walltime,
                             output=os.path.join(run_dir, f"job-{index}-%j.out"), account=settings.account)
        body = [*job_prologue(settings), slurm.warmup_line(settings.python, settings.warm_imports, nodes),
                slurm.srun_line(nodes, settings.cores_per_node, wrapper,
                                output=os.path.join(run_dir, f"job-{index}-%j-node%n.out"))]
        path = os.path.join(run_dir, f"job-{index}.sbatch")
        out.append((path, slurm.script(lines, body)))
    return out


def _submit_dedicated(settings: Settings, points: list | None, wait: bool):
    points = list(points) if points else [None]
    if slurm.in_allocation():
        raise RuntimeError("sbatch does not work inside a job on TACC's systems: submit from a login node")
    if not settings.dry_run:
        slurm.require_slurm()
    report = check_limits(settings, settings.number_of_nodes + 1, 1, n_queued=len(points))
    run_dir = new_run_dir(settings, "dedicated")
    tls = write_tls(run_dir) if settings.security else None
    scripts = _dedicated_scripts(settings, run_dir, tls, points)
    for path, text in scripts:
        with open(path, "w") as f:
            f.write(text)
    if settings.dry_run:
        return {"run_dir": run_dir, "scripts": dict(scripts), "limits": report}
    jobs = []
    for path, _ in scripts:
        dependency = [f"--dependency=afterany:{jobs[-1]}"] if jobs else []
        jobs.append(slurm.submit(path, dependency))
    print(f"submitted {len(jobs)} job(s) of {settings.number_of_nodes + 1} nodes (node 0: scheduler and driver): "
          f"{', '.join(jobs)}\nlogs: {run_dir}/job-*.out (node 0: job-*-node0.out)", flush=True)
    if not wait:
        raise SystemExit(0)
    states = [slurm.wait_for_job(job, settings.poll_interval) for job in jobs]
    print(f"job states: {dict(zip(jobs, states))}", flush=True)
    raise SystemExit(0 if all(s == "COMPLETED" for s in states) else 1)


def _driver(settings: Settings):
    """Node 0 of a dedicated-node job: start the scheduler, wait for the workers, return the client."""
    from toolviper.dask.client import _set_up_dask

    run_dir, index = os.environ[RUN_DIR], os.environ.get(JOB_INDEX, "0")
    _set_up_dask(settings.dask_local_dir, settings.numeric_threads)
    interface = settings.scheduler_interface or settings.system.compute_interface or network.scheduler_interface()
    dashboard = f":{settings.dashboard_port}" if settings.dashboard_port else None
    cluster = _scheduler_cluster(settings, interface, tls_paths(run_dir), os.path.join(run_dir, f"scheduler-{index}.json"),
                                 dashboard)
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
    logger.info(f"driver on {os.uname().nodename}: {settings.n_workers} workers on {settings.number_of_nodes} nodes")
    return client


# ------------------------------------------------------------------ scheduler on the login node


def _login(settings: Settings):
    if slurm.in_allocation():
        raise RuntimeError("sbatch does not work inside a job on TACC's systems: run scheduler='login' on a login node")
    if not settings.dry_run:
        slurm.require_slurm()
    report = check_limits(settings, settings.number_of_nodes, 1)
    run_dir = new_run_dir(settings, "login")
    tls = write_tls(run_dir) if settings.security else None
    scheduler_file = os.path.join(run_dir, "scheduler.json")
    worker = node_worker_command(settings, scheduler_file=scheduler_file, name="tacc", tls=tls)
    lines = slurm.header(job_name="dask-workers", queue=settings.queue, nodes=settings.number_of_nodes,
                         walltime=settings.walltime, output=os.path.join(run_dir, "job-%j.out"), account=settings.account)
    body = [*job_prologue(settings), slurm.warmup_line(settings.python, settings.warm_imports, settings.number_of_nodes),
            slurm.srun_line(settings.number_of_nodes, settings.cores_per_node, shlex.join(worker),
                            output=os.path.join(run_dir, "job-%j-node%n.out"))]
    path = os.path.join(run_dir, "workers.sbatch")
    text = slurm.script(lines, body)
    with open(path, "w") as f:
        f.write(text)
    if settings.dry_run:
        return {"run_dir": run_dir, "scripts": {path: text}, "limits": report}

    from toolviper.dask.client import _set_up_dask

    _set_up_dask(settings.dask_local_dir, settings.numeric_threads)
    interface = settings.scheduler_interface or settings.system.login_interface or network.scheduler_interface()
    cluster = _scheduler_cluster(settings, interface, tls, scheduler_file, "localhost:0")
    job_id = None
    guard = None
    try:
        job_id = slurm.submit(path)
        guard = slurm.CancelOnSignal(job_id, cleanup=cluster.close).install()
        print(f"submitted worker job {job_id} ({settings.number_of_nodes} nodes); logs: {run_dir}", flush=True)
        client = toolviper.dask.menrva.MenrvaClient(cluster, connect_by_address=True)
        _wait_and_check(client, settings)
    except BaseException:
        slurm.cancel(job_id)
        if guard:
            guard.restore()
        cluster.close()
        raise
    client.tacc_job_id = job_id
    weakref.finalize(client, slurm.cancel, job_id)
    atexit.register(slurm.cancel, job_id)
    return client


# ------------------------------------------------------------------ one job per node group (dask-jobqueue)


def _jobqueue():
    """dask_jobqueue, imported here only: its import replaces the SIGINT handler, which is put back. Its config
    defaults (``jobqueue.*``, registered when it is first imported) are registered again when the Dask config no
    longer has them (a config replaced after that import)."""
    previous = signal.getsignal(signal.SIGINT)
    import dask_jobqueue

    if previous is not None:
        signal.signal(signal.SIGINT, previous)
    if dask.config.get("jobqueue", default=None) is None:
        import yaml

        with open(os.path.join(os.path.dirname(dask_jobqueue.__file__), "jobqueue.yaml")) as f:
            dask.config.update_defaults(yaml.safe_load(f))
    return dask_jobqueue


def tacc_slurm_cluster_class():
    """dask-jobqueue's SLURMCluster for TACC: ``sbatch --parsable`` and a banner-proof job id, -N and
    --ntasks-per-node=1 instead of -n 1, no --mem, node_worker as the worker command, ``adapt`` only with one node per
    job, and no job scaled down before TACC's billed minimum (15 minutes)."""
    dask_jobqueue = _jobqueue()

    class TaccSLURMJob(dask_jobqueue.slurm.SLURMJob):
        submit_command = "sbatch --parsable"

        def _job_id_from_submit_output(self, out):
            job_id = slurm.parse_job_id(out)
            if job_id is None:
                raise ValueError(f"no job id in sbatch's output:\n{out}")
            return job_id

    class TaccSLURMCluster(dask_jobqueue.SLURMCluster):
        job_cls = TaccSLURMJob

        def __init__(self, *args, nodes_per_job: int = 1, minimum_billed_s: float = 900.0, **kwargs):
            self._nodes_per_job, self._minimum_billed_s, self._started = nodes_per_job, minimum_billed_s, {}
            super().__init__(*args, **kwargs)

        def new_worker_spec(self):
            spec = super().new_worker_spec()
            for name in spec:
                self._started.setdefault(name, time.time())
            return spec

        def adapt(self, *args, **kwargs):
            if self._nodes_per_job > 1:
                raise ValueError("adapt works with nodes_per_job=1 only: a job's workers come and go together")
            return super().adapt(*args, **kwargs)

        def scale_down(self, workers):
            jobs = {}
            for name, spec in self.worker_spec.items():
                for suffix in spec.get("group", [""]):
                    jobs[str(name) + suffix] = name
            now = time.time()
            keep = [w for w in workers if now - self._started.get(jobs.get(w, w), 0) < self._minimum_billed_s]
            if keep:
                logger.info(f"not scaling down {len(keep)} workers of jobs younger than the billed "
                            f"{self._minimum_billed_s / 60:.0f} minutes")
            return super().scale_down([w for w in workers if w not in keep])

    return TaccSLURMCluster


def _per_node(settings: Settings):
    if slurm.in_allocation():
        raise RuntimeError("sbatch does not work inside a job on TACC's systems: run jobs='per_node' on a login node")
    n_jobs = math.ceil(settings.number_of_nodes / settings.nodes_per_job)
    report = check_limits(settings, settings.nodes_per_job, n_jobs, MAX_JOBS_IF_UNKNOWN)
    run_dir = new_run_dir(settings, "per-node")
    tls = write_tls(run_dir) if settings.security else None
    per_job = settings.workers_per_node * settings.nodes_per_job
    # jobqueue gives the scheduler, --name, --nthreads, --memory-limit, --death-timeout, --local-directory, the
    # protocol and the TLS files itself; node_worker names the job's workers as jobqueue expects
    options = ["--names", "jobqueue", *node_worker_options(settings)]
    python = settings.python
    if settings.nodes_per_job > 1:
        python = slurm.srun_line(settings.nodes_per_job, settings.cores_per_node, settings.python,
                                 output=os.path.join(run_dir, "job-%j-node%n.out"))
    interface = settings.scheduler_interface or settings.system.login_interface or (
        None if settings.dry_run else network.scheduler_interface())
    cluster_class = tacc_slurm_cluster_class()
    cluster = cluster_class(
        nodes_per_job=settings.nodes_per_job, minimum_billed_s=settings.system.minimum_billed_s,
        processes=per_job, cores=per_job, memory=dask.utils.format_bytes(
            dask.utils.parse_bytes(settings.memory_per_worker) * per_job).replace(" ", ""),
        job_cpu=settings.cores_per_node, queue=settings.queue, account=settings.account, walltime=settings.walltime,
        job_name="toolviper", log_directory=run_dir, local_directory=settings.dask_local_dir, python=python,
        worker_command="toolviper.dask.hpc.node_worker", worker_extra_args=options,
        job_directives_skip=["--mem", "-n 1"],
        job_extra_directives=[f"-N {settings.nodes_per_job}", "--ntasks-per-node=1"],
        job_script_prologue=job_prologue(settings), death_timeout=settings.death_timeout,
        protocol="tls://" if tls else None, security=tls_security(tls),
        scheduler_options={"interface": interface, "dashboard_address": "localhost:0"} if interface else
        {"dashboard_address": "localhost:0"},
    )
    if settings.dry_run:
        text = cluster.job_script()
        cluster.close()
        return {"run_dir": run_dir, "scripts": {"per job": text}, "limits": report}
    client = toolviper.dask.menrva.MenrvaClient(cluster, connect_by_address=True)
    try:
        cluster.scale(jobs=n_jobs)
        _wait_and_check(client, settings)
    except BaseException:
        client.close()
        cluster.close()
        raise
    return client


# ------------------------------------------------------------------ the entry points

_ARGUMENTS = ("number_of_nodes", "queue", "walltime", "account", "system", "jobs", "scheduler", "nodes_per_job",
              "workers_per_node", "cores_per_node", "memory_per_node", "worker_numeric_threads", "worker_gpus",
              "worker_cpu_affinity", "worker_env", "scheduler_interface", "worker_interface", "python_env_dir",
              "dask_local_dir", "log_dir", "security", "dashboard_port", "death_timeout", "worker_start_timeout",
              "poll_interval", "check_queue_limits", "allow_login_node", "dry_run", "wait", "worker_preload",
              "warm_imports", "xalt_libcrypto_fix")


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
        Default: one per GPU (with ``worker_gpus="all"``), else 1.
    cores_per_node, memory_per_node : optional
        Default: the queue's node (memory: 90 % of it), split evenly among the node's workers.
    worker_numeric_threads : int, optional
        OMP_NUM_THREADS, MKL_NUM_THREADS and OPENBLAS_NUM_THREADS of each worker. Default: the worker's cores.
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
        TLS with a certificate made for the run (multi-node modes).
    dashboard_port : int, optional
        The dedicated-node scheduler's dashboard port (default: none). A login-node scheduler's dashboard listens
        on localhost only.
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
    submitting; the client is returned on the job's node 0. Workers' placements are in ``client.worker_placement``.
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
    args |= {"jobs": "single", "scheduler": "dedicated_node", "nodes_per_job": 1, "allow_login_node": False}
    return _dispatch(args, points=list(points))


def _dispatch(args: dict, points: list | None):
    if args["jobs"] not in ("single", "per_node"):
        raise ValueError(f"jobs={args['jobs']!r}: 'single' or 'per_node'")
    if args["scheduler"] not in ("dedicated_node", "login"):
        raise ValueError(f"scheduler={args['scheduler']!r}: 'dedicated_node' or 'login'")
    if args["check_queue_limits"] not in ("error", "warn", "off"):
        raise ValueError(f"check_queue_limits={args['check_queue_limits']!r}: 'error', 'warn' or 'off'")
    if args["jobs"] == "single" and args["nodes_per_job"] != 1:
        raise ValueError("nodes_per_job applies to jobs='per_node'")
    settings = resolve(args)
    if os.environ.get(ROLE) == "driver":
        return _driver(settings)
    if slurm.in_allocation() and not settings.dry_run:
        if settings.number_of_nodes == 1 and settings.jobs == "single":
            return _local(settings)
        raise RuntimeError("inside a job sbatch does not work on TACC's systems: use number_of_nodes=1 here (a "
                           "local cluster on this node), or call tacc_client on a login node")
    login_modes = settings.jobs == "per_node" or settings.scheduler == "login"
    if login_modes and not args["allow_login_node"] and not settings.dry_run:
        raise ValueError("this mode runs the Dask scheduler and your script on the login node: pass "
                         "allow_login_node=True (keep the script light; heavy work belongs on compute nodes), or use "
                         "scheduler='dedicated_node'")
    if settings.jobs == "per_node":
        return _per_node(settings)
    if settings.scheduler == "login":
        return _login(settings)
    return _submit_dedicated(settings, points, args["wait"])


def _local(settings: Settings):
    """Inside a one-node job: a local cluster with the same worker placement."""
    from toolviper.dask.client import local_client

    return local_client(cores=settings.workers_per_node, memory_limit=settings.memory_per_worker,
                        dask_local_dir=settings.dask_local_dir, dashboard_address=None,
                        worker_numeric_threads=settings.numeric_threads, worker_gpus=settings.worker_gpus,
                        worker_cpu_affinity=settings.worker_cpu_affinity, worker_env=settings.worker_env or None)
