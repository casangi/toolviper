"""The Dask workers of one node: ``python -m toolviper.dask.hpc.node_worker``.

Starts one Nanny per worker in this process, each with its own placement (toolviper.dask.placement): one GPU of the
node (``--gpus all``) and an equal share of that GPU's socket (``--cpu-affinity gpu_socket``), plus ``--env`` variables
and the toolviper worker settings of ``local_client`` (no spilling, no pausing, numeric threads). It takes the
arguments dask-jobqueue gives ``distributed.cli.dask_worker`` (scheduler address, --name, --nthreads,
--memory-limit, --death-timeout, --local-directory), so it also serves as a jobqueue worker command.

Worker names: ``--names node`` (the default) gives ``<name>-<node>-<i>``; ``--names jobqueue`` gives ``<name>-<j>`` with
j = node x workers per node + i, the names dask-jobqueue expects of a job's workers (one job may span nodes), or the
bare ``<name>`` when the job has a single worker (``--job-workers 1``), as dask-jobqueue names it then.

The worker environment (placement, ``--env``, ``--numeric-threads``) reaches each worker process before its Worker
and tasks start; variables a library reads when it loads (thread counts, MALLOC_*) are also set before the processes
start, so they must be the same for every worker of the node.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sys
import time

import dask
from dask.utils import parse_bytes

from toolviper.dask import placement
from toolviper.dask.hpc import network


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m toolviper.dask.hpc.node_worker",
        description=__doc__.split("\n")[0],
    )
    p.add_argument(
        "scheduler",
        nargs="?",
        help="the scheduler's address (or give --scheduler-file)",
    )
    p.add_argument("--scheduler-file", help="a JSON file with the scheduler's address")
    p.add_argument(
        "--scheduler-file-timeout",
        type=float,
        default=None,
        help="seconds to wait for --scheduler-file (default: --death-timeout); a dedicated-node job's driver "
        "may need many minutes to import its modules before it writes the file",
    )
    p.add_argument("--name", default="worker", help="the base of the worker names")
    p.add_argument("--names", choices=("node", "jobqueue"), default="node")
    p.add_argument(
        "--job-workers",
        type=int,
        help="with --names jobqueue: the job's workers on all its nodes",
    )
    p.add_argument(
        "--nworkers",
        type=int,
        help="workers on this node (default: one per GPU with --gpus all, else 1)",
    )
    p.add_argument("--nthreads", type=int, default=1, help="Dask threads per worker")
    p.add_argument(
        "--memory-limit",
        required=True,
        help="memory per worker (e.g. 200GB); never auto or 0",
    )
    p.add_argument(
        "--numeric-threads",
        type=int,
        help="OMP_NUM_THREADS, MKL_NUM_THREADS and OPENBLAS_NUM_THREADS",
    )
    p.add_argument(
        "--gpus", default="none", help="all, none, or GPU positions such as 0,1,2,3"
    )
    p.add_argument(
        "--cpu-affinity",
        default="none",
        help="gpu_socket, none, or CPU lists per worker: '0-35;36-71'",
    )
    p.add_argument(
        "--cpu-map",
        help="JSON {gpu index: cpu list}: a profile's map, the last source for gpu_socket",
    )
    p.add_argument(
        "--env",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="a variable of every worker",
    )
    p.add_argument(
        "--viper-local-dir",
        help="VIPER_LOCAL_DIR of every worker (the node-local cache)",
    )
    p.add_argument(
        "--preload", action="append", default=[], help="a worker preload module"
    )
    p.add_argument("--local-directory", help="Dask's local directory")
    p.add_argument(
        "--interface",
        help="the network interface (default: the one on the scheduler's subnet)",
    )
    p.add_argument(
        "--protocol", help="tcp or tls (default: from the scheduler's address)"
    )
    p.add_argument("--death-timeout", type=float, default=300.0)
    p.add_argument(
        "--node-index",
        type=int,
        help="this node's index (default: SLURM_NODEID less --node-offset)",
    )
    p.add_argument(
        "--node-offset",
        type=int,
        default=0,
        help="subtracted from SLURM_NODEID (1 when node 0 runs the driver)",
    )
    p.add_argument(
        "--stagger-seconds",
        type=float,
        default=0.5,
        help="start delay per node index (at most 60 s)",
    )
    p.add_argument("--tls-ca-file")
    p.add_argument("--tls-cert")
    p.add_argument("--tls-key")
    p.add_argument("--nanny", dest="nanny", action="store_true", default=True)
    p.add_argument("--no-nanny", dest="nanny", action="store_false")
    args = p.parse_args(argv)
    if not args.scheduler and not args.scheduler_file:
        p.error("give the scheduler's address or --scheduler-file")
    if not args.nanny:
        p.error(
            "--no-nanny is not supported: each worker's GPU and environment are set by its Nanny"
        )
    if (
        str(args.memory_limit).lower() in ("auto", "0", "none")
        or parse_bytes(str(args.memory_limit)) <= 0
    ):
        p.error("--memory-limit must be an explicit size per worker (never auto or 0)")
    return args


def _gpus(text: str):
    text = (text or "none").strip().lower()
    if text in ("none", ""):
        return None
    if text == "all":
        return "all"
    return [int(part) for part in text.split(",") if part.strip()]


def _affinity(text: str):
    text = (text or "none").strip()
    if text.lower() in ("none", ""):
        return None
    if text.lower() == "gpu_socket":
        return "gpu_socket"
    return [part for part in text.split(";") if part.strip()]


def node_index(args, environ=None) -> int:
    environ = os.environ if environ is None else environ
    if args.node_index is not None:
        return args.node_index
    return int(environ.get("SLURM_NODEID", "0")) - args.node_offset


def worker_names(args, count: int, index: int) -> list[str]:
    if args.names == "jobqueue":
        if args.job_workers == 1:
            return [args.name]  # dask-jobqueue's name for a job with one worker
        return [f"{args.name}-{index * count + i}" for i in range(count)]
    return [f"{args.name}-{index}-{i}" for i in range(count)]


def scheduler_address(args) -> str:
    if args.scheduler:
        return args.scheduler
    from distributed.utils import json_load_robust

    timeout = args.scheduler_file_timeout or args.death_timeout
    print(
        f"waiting up to {timeout:.0f} s for the scheduler file {args.scheduler_file}",
        flush=True,
    )
    return json_load_robust(args.scheduler_file, timeout=timeout)["address"]


def security(args):
    if not (args.tls_ca_file or args.tls_cert or args.tls_key):
        return None
    from toolviper.dask.hpc.tls import Security

    return Security(
        tls_ca_file=args.tls_ca_file,
        tls_worker_cert=args.tls_cert,
        tls_worker_key=args.tls_key,
        tls_client_cert=args.tls_cert,
        tls_client_key=args.tls_key,
        require_encryption=True,
    )


def user_env(args) -> dict[str, str]:
    """The --env pairs, the numeric threads and VIPER_LOCAL_DIR, after refusing what would undo the placement."""
    env = {}
    for item in args.env:
        if "=" not in item:
            raise SystemExit(f"--env {item!r}: KEY=VALUE")
        key, value = item.split("=", 1)
        env[key] = value
    if args.numeric_threads:
        for name in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS"):
            env.setdefault(name, str(args.numeric_threads))
    if args.viper_local_dir:
        env["VIPER_LOCAL_DIR"] = args.viper_local_dir
    gpus, affinity = _gpus(args.gpus), _affinity(args.cpu_affinity)
    try:
        return placement.check_worker_env(env, gpus, affinity)
    except ValueError as e:
        raise SystemExit(f"node_worker: {e}") from None


def worker_envs(args, placements) -> list[dict[str, str]]:
    env = user_env(args)
    return [
        {**env, **p.env()} for p in placements
    ]  # the placement last: nothing overrides it


async def scheduler_reachable(address: str, security, timeout: float = 5.0) -> bool:
    """Whether a connection to the scheduler opens (False once it has closed)."""
    from distributed.comm import connect

    connection_args = security.get_connection_args("worker") if security else {}
    try:
        comm = await connect(address, timeout=timeout, **connection_args)
    except (OSError, TimeoutError):
        return False
    await comm.close()
    return True


async def run_nannies(args, address: str, placements, envs, names) -> None:
    from distributed import Nanny

    kwargs = {
        "nthreads": args.nthreads,
        "memory_limit": args.memory_limit,
        "local_directory": args.local_directory,
        "death_timeout": args.death_timeout,
        "security": security(args),
    }
    if args.interface:
        kwargs["interface"] = args.interface
    if args.protocol:
        kwargs["protocol"] = args.protocol
    preload = list(dict.fromkeys([*args.preload, placement.PRELOAD]))
    nannies = [
        Nanny(
            address,
            name=name,
            env=env,
            preload=preload,
            preload_argv=[[] for _ in preload],
            **kwargs,
        )
        for name, env in zip(names, envs, strict=True)
    ]
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        await asyncio.gather(*nannies)
    except Exception:
        await asyncio.gather(
            *(n.close(timeout=30) for n in nannies), return_exceptions=True
        )
        # A scheduler that closed while a Nanny was still starting ended the run (a short driver script, or one that
        # stopped early): the node is done, not failed. A Nanny that failed while the scheduler is up is an error.
        if await scheduler_reachable(address, kwargs["security"]):
            raise
        print(
            f"node_worker: the scheduler {address} closed (or cannot be reached) while this node's workers were "
            "starting: done",
            flush=True,
        )
        return
    finished = asyncio.ensure_future(asyncio.gather(*(n.finished() for n in nannies)))
    stopped = asyncio.ensure_future(stop.wait())
    await asyncio.wait([finished, stopped], return_when=asyncio.FIRST_COMPLETED)
    if stop.is_set():
        await asyncio.gather(
            *(n.close(timeout=30) for n in nannies), return_exceptions=True
        )
    finished.cancel()
    stopped.cancel()


def main(argv=None) -> int:
    from toolviper.dask.client import _keep_glibc_dynamic_mmap_threshold, _set_up_dask

    args = parse_args(argv)
    index = node_index(args)
    address = scheduler_address(args)
    if not args.interface:
        args.interface = network.worker_interface(address)
    cpu_map = (
        {int(k): v for k, v in json.loads(args.cpu_map).items()}
        if args.cpu_map
        else None
    )
    gpus, affinity = _gpus(args.gpus), _affinity(args.cpu_affinity)
    if gpus is None and affinity is None:
        placements = [
            placement.Placement(i, None, None) for i in range(args.nworkers or 1)
        ]
    else:
        placements = placement.plan(args.nworkers, gpus, affinity, cpu_map=cpu_map)
    names = worker_names(args, len(placements), index)
    envs = worker_envs(args, placements)
    # The workers run with local_client's settings (no spilling or pausing, glibc's dynamic mmap threshold); the
    # variables a library reads when it loads are set before the worker processes start (the same for all).
    _set_up_dask(args.local_directory, args.numeric_threads or 1)
    _keep_glibc_dynamic_mmap_threshold()
    # A Nanny takes these from this process's environment before its Dask config, so they go there (this process
    # only runs the node's workers): an inherited value, such as TACC's OMP_NUM_THREADS=1, must not win.
    load_time, remove = placement.start_environment(user_env(args))
    os.environ.update(load_time)
    for k in (
        remove
    ):  # an OpenMP placement variable given empty: the workers start without it
        os.environ.pop(k, None)
    dask.config.set(
        {f"distributed.nanny.pre-spawn-environ.{k}": v for k, v in load_time.items()}
    )
    for p, name in zip(placements, names, strict=True):
        print(
            f"node {index} ({os.uname().nodename}): {name} GPU {p.gpu.index if p.gpu else '-'} "
            f"CPUs {placement.format_cpulist(p.cpus) if p.cpus else '-'} ({p.cpu_source or 'unchanged'}), "
            f"interface {args.interface}, scheduler {address}",
            flush=True,
        )
    time.sleep(min(60.0, max(0.0, index) * args.stagger_seconds))
    asyncio.run(run_nannies(args, address, placements, envs, names))
    return 0


if __name__ == "__main__":
    sys.exit(main())
