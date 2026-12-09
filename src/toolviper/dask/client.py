import functools
import multiprocessing
import os
import pathlib
import shlex
import signal
from importlib import import_module
from importlib.util import find_spec
from typing import Any

import dask
import distributed
import psutil

import toolviper.dask.menrva
import toolviper.dask.placement as placement
import toolviper.utils.console as console
import toolviper.utils.logger as logger
import toolviper.utils.parameter as parameter

colorize = console.Colorize()

DEFAULT_CLIENT_LOG_PARAMS = {
    "logger_name": "client",
    "log_to_term": True,
    "log_level": "INFO",
    "log_to_file": False,
    "log_file": "client.log",
}

DEFAULT_WORKER_LOG_PARAMS = {
    "logger_name": "worker",
    "log_to_term": True,
    "log_level": "INFO",
    "log_to_file": False,
    "log_file": "client_worker.log",
}


def _get_log_params(
    log_params: dict[str, Any] | None, defaults: dict[str, Any]
) -> dict[str, Any]:
    if log_params is None:
        log_params = {}
    return {**defaults, **log_params}


# Dask's Nanny sets every key of distributed.nanny.pre-spawn-environ in the
# environment of each worker process it spawns, and Dask ships
# MALLOC_TRIM_THRESHOLD_=65536 there. Setting any MALLOC_* tunable through the
# environment turns off glibc's dynamic mmap threshold for the life of the
# worker. Every buffer above 128 KiB is then mmapped, unmapped when freed and
# faulted in again by the next task.
# https://github.com/dask/distributed/issues/9345
_MALLOC_TRIM_THRESHOLD_KEY = (
    "distributed.nanny.pre-spawn-environ.MALLOC_TRIM_THRESHOLD_"
)
_DASK_DEFAULT_MALLOC_TRIM_THRESHOLD = 65536

# Nannies on other hosts (SLURM jobs) read their own Dask config, so the job
# script sets it through the environment. The value is a dict because Dask
# lowercases nested keys taken from DASK_* variable names, and a lowercase key
# does not match MALLOC_TRIM_THRESHOLD_.
_NANNY_UNSETS_MALLOC_TRIM_THRESHOLD_PROLOGUE = (
    "export DASK_DISTRIBUTED__NANNY__PRE_SPAWN_ENVIRON="
    "\"{'MALLOC_TRIM_THRESHOLD_': None}\""
)

# Workers on other hosts read their own Dask config as well, so the job script
# hands them these settings of the calling process.
_WORKER_SETTINGS = (
    "distributed.worker.memory.target",
    "distributed.worker.memory.spill",
    "distributed.worker.memory.pause",
    "distributed.worker.memory.terminate",
    "distributed.comm.timeouts.connect",
    "distributed.comm.timeouts.tcp",
)


def _keep_glibc_dynamic_mmap_threshold() -> bool:
    """Stop the Dask Nanny from setting MALLOC_TRIM_THRESHOLD_ in its workers.

    Replaces Dask's built-in default (65536) with None in the Dask config. The
    Nanny then leaves the variable unset, and glibc keeps adapting its mmap
    threshold in the workers. A value the user chose is kept: a
    MALLOC_TRIM_THRESHOLD_ already in the environment, or another value in
    the Dask config.

    Returns
    -------
    bool
        True if Nannies started from now on leave the variable unset.
    """
    if "MALLOC_TRIM_THRESHOLD_" in os.environ:
        return False

    value = dask.config.get(_MALLOC_TRIM_THRESHOLD_KEY, default=None)
    if value is not None and str(value) != str(_DASK_DEFAULT_MALLOC_TRIM_THRESHOLD):
        return False

    dask.config.set({_MALLOC_TRIM_THRESHOLD_KEY: None})
    return True


def _worker_settings_prologue() -> list[str]:
    """Job script lines that export the settings of this process for the workers."""
    return [
        f"export DASK_{key.upper().replace('.', '__')}="
        + shlex.quote(str(dask.config.get(key)))
        for key in _WORKER_SETTINGS
    ]


def load_libraries(name: str, libs: str | list[str]) -> dict[str, bool]:
    """Load libraries if they were installed and can be loaded.

    Parameters
    ----------
    name : str
        A library group name based on a function of a distributed environment.
    libs : Union[str, list[str]]
        A library or a list of libraries to import.

    Returns
    -------
    dict[str, bool]
        A dictionary mapping the group name to a boolean indicating if all libraries were loaded successfully.
    """

    def _load_library(_lib):
        if find_spec(_lib) is not None:
            _import_keeping_sigint(_lib)
            return True, f"   {colorize.blue(_lib)} is available"
        return False, f"   {colorize.blue(_lib)} is unavailable"

    if isinstance(libs, str):
        libs = [libs]

    results = [_load_library(lib) for lib in libs]
    all_available = all(res[0] for res in results)

    logger.info(f"Loading module: {name} -- {'Success' if all_available else 'Fail'}")
    for _, message in results:
        logger.info(message)

    return {name: all_available}


def _import_keeping_sigint(name: str):
    """Import a module and put back the SIGINT handler it replaced: importing dask_jobqueue installs its own,
    which changes what Ctrl-C does in every program that imports toolviper."""
    previous = signal.getsignal(signal.SIGINT)
    module = import_module(name)
    if previous is not None and signal.getsignal(signal.SIGINT) is not previous:
        signal.signal(signal.SIGINT, previous)
    return module


def _dask_jobqueue():
    """dask_jobqueue, imported only when a SLURM cluster is made."""
    return _import_keeping_sigint("dask_jobqueue")


def print_libraries_availability(spec: dict[str, bool]):
    """Print the contents of available_specs.

    Parameters
    ----------
    spec : dict[str, bool]
        an instance of available_specs
    """
    loaded_lib = [k for k, v in spec.items() if v]
    logger.debug(
        f"{colorize.green('Available functions of this environment')}: {', '.join(loaded_lib)}"
    )


def get_thread_info() -> dict[str, float]:
    # This just brings the built-in thread info function into the client module.
    return toolviper.dask.menrva.MenrvaClient.thread_info()


def get_client() -> None | distributed.Client:
    """
    Get a toolviper client instance
    Returns: None or a toolviper client instance

    """
    try:
        client = distributed.Client.current()

    except ValueError:
        client = None

    if client is None:
        logger.info("There are currently no client instances.")
        return None

    return client


def get_cluster() -> None | distributed.LocalCluster:
    """
    Get a toolviper cluster instance
    Returns: None or a toolviper cluster instance

    """
    cluster = None

    if get_client() is not None:
        cluster = distributed.Client.current().cluster

    if cluster is None:
        logger.info("There are currently no cluster instances.")
        return None

    return cluster


@parameter.validate()
def local_client(
    cores: int | None = None,
    memory_limit: str | None = None,
    autorestrictor: bool = False,
    dask_local_dir: str | None = None,
    local_dir: str | None = None,
    wait_for_workers: bool = True,
    log_params: dict[str, Any] | None = None,
    worker_log_params: dict[str, Any] | None = None,
    dashboard_address: str = ":8787",
    serial_execution: bool = False,
    asynchronous: bool = False,
    worker_numeric_threads: int = 1,
    worker_gpus: str | list[int] | None = None,
    worker_cpu_affinity: str | list | None = None,
    worker_env: dict[str, Any] | None = None,
) -> distributed.Client | None:
    """Create a local client, scheduler and workers using Dask Distributed LocalCluster.

    With Dask configuration tuned for VIPER and the option to use autorestrictor plugin and local cache.
    See https://docs.dask.org/en/stable/deploying-python.html#reference for more details.

    Parameters
    ----------
    cores : int, optional
        Number of cores in Dask cluster. Defaults to number of physical cores.
    memory_limit : str, optional
        Amount of memory per core. Suggested: '8GB'. Defaults to available memory divided by cores.
    autorestrictor : bool, optional
        Whether to use the autorestrictor plugin. Defaults to False.
    dask_local_dir : str, optional
        Temporary files directory for Dask. Defaults to None.
    local_dir : str, optional
        Node-local directory for the local-disk cache. When set, it is
        exported as the ``VIPER_LOCAL_DIR`` environment variable, which the
        tasks that cache data on a node's local disk read. Defaults to None.
    wait_for_workers : bool, optional
        Whether to wait for workers to start. Defaults to True.
    log_params : dict, optional
        Logger configuration for the main process.
    worker_log_params : dict, optional
        Logger configuration for workers.
    dashboard_address : str, optional
        Address for the Bokeh diagnostics server (e.g., 'localhost:8787'). Defaults to ':8787'.
    serial_execution : bool, optional
        If True, runs Dask in serial mode (synchronous) for debugging. Defaults to False.
    worker_numeric_threads : int, optional
        ``OMP_NUM_THREADS`` and ``MKL_NUM_THREADS`` of every worker, which size the
        thread pools of the numerical libraries (scipy.fft, pyfftw, BLAS). Set
        before the worker process starts (``distributed.nanny.pre-spawn-environ``)
        and in it (``distributed.nanny.environ``). Defaults to 1.
    worker_gpus : str or list of int, optional
        Gives each worker one GPU of its own. ``"all"``: one worker per GPU this
        process may use (``cores`` must then be None or that number). A list gives
        worker i the GPU at position ``worker_gpus[i]`` among those GPUs; a position
        may repeat, so that workers share a GPU. Each worker starts with
        ``CUDA_VISIBLE_DEVICES`` set to its GPU's UUID and
        ``CUDA_DEVICE_ORDER=PCI_BUS_ID`` (CUDA must not be initialized at a
        script's top level: keep it under ``if __name__ == "__main__":``). Needs
        ``nvidia-smi``. Defaults to None: every worker sees every GPU.
    worker_cpu_affinity : str or list, optional
        Pins each worker, every one of its threads, to a CPU set before it runs a
        task. ``"gpu_socket"`` (with ``worker_gpus``): an equal share of whole
        cores near the worker's GPU, the GPU's socket, split among the workers of
        that socket. A list gives worker i its CPUs: a CPU list such as
        ``"0-35"``, or a list of CPU numbers. The CPUs are limited to those this
        process may use. Linux only. Defaults to None: unchanged.
    worker_env : dict, optional
        Environment variables of every worker process, set before its Worker and
        tasks start and over inherited variables. Variables a library reads when
        it loads (OMP_NUM_THREADS, MKL_NUM_THREADS, OPENBLAS_NUM_THREADS,
        NUMEXPR_NUM_THREADS, MALLOC_*) are also set before the processes start,
        so they take effect, over ``worker_numeric_threads``. Defaults to None.

    Returns
    -------
    distributed.Client or None
        Dask Distributed Client, or None if serial_execution is True.

    Notes
    -----
    Dask's Nanny would set MALLOC_TRIM_THRESHOLD_=65536 in every worker, which
    turns off glibc's dynamic mmap threshold. toolviper leaves it unset. To
    keep Dask's behaviour, set MALLOC_TRIM_THRESHOLD_ in the environment before
    calling local_client, or set
    distributed.nanny.pre-spawn-environ.MALLOC_TRIM_THRESHOLD_ to another value
    in your Dask config.

    With ``worker_gpus``, ``worker_cpu_affinity`` or ``worker_env`` the client
    starts a new cluster (it refuses to reuse a running client) and checks every
    worker after start-up: CUDA must show the worker exactly its GPU, and every
    thread must run on its CPUs. A mismatch raises RuntimeError. The workers'
    reports, with each one's placement, are in ``client.worker_placement``
    ({worker address: report}).
    """

    log_params = _get_log_params(log_params, DEFAULT_CLIENT_LOG_PARAMS)
    worker_log_params = _get_log_params(worker_log_params, DEFAULT_WORKER_LOG_PARAMS)

    # If the user wants to change the global logger name from the
    # default value of toolviper
    os.environ["VIPER_LOGGER_NAME"] = log_params["logger_name"]

    if local_dir:
        os.environ["VIPER_LOCAL_DIR"] = local_dir
        local_cache = True
    else:
        local_cache = False

    logger.setup_logger(**log_params)

    if dask_local_dir is None:
        logger.warning(
            f"It is recommended that the local cache directory be set using "
            f"the {colorize.blue('dask_local_dir')} parameter."
        )

    _set_up_dask(dask_local_dir, worker_numeric_threads)

    # This will work as long as the scheduler path isn't in some outside directory. Being that it is a plugin specific
    # to this module, I think keeping it static in the module directory it good.
    plugin_path = str(pathlib.Path(__file__).parent.resolve().joinpath("plugins/"))

    if local_cache or autorestrictor:
        dask.config.set(
            {"distributed.scheduler.preload": os.path.join(plugin_path, "scheduler.py")}
        )

        dask.config.set(
            {
                "distributed.scheduler.preload-argv": [
                    "--local_cache",
                    local_cache,
                    "--autorestrictor",
                    autorestrictor,
                ]
            }
        )

    if serial_execution:
        # Override the default behavior for debugging purposes and run synchronous
        dask.config.set(scheduler="synchronous")

        logger.info("Running client in synchronous mode.")

        return None

    placements = None
    if worker_gpus is not None or worker_cpu_affinity is not None or worker_env:
        placements = _plan_placements(
            cores, worker_gpus, worker_cpu_affinity, worker_env, asynchronous
        )
        cores = len(placements)

    # setup dask.distributed based multiprocessing environment
    if cores is None:
        cores = multiprocessing.cpu_count()

    if memory_limit is None:
        memory_limit = "".join(
            (str(round((psutil.virtual_memory().available / (1024**2)) / cores)), "MB")
        )

    _keep_glibc_dynamic_mmap_threshold()

    if placements is not None:
        return _placed_client(
            placements,
            worker_env,
            memory_limit,
            dashboard_address,
            local_cache,
            worker_log_params,
            plugin_path,
        )

    try:
        cluster = distributed.Client.current().cluster

    except ValueError:
        cluster = distributed.LocalCluster(
            n_workers=cores,
            threads_per_worker=1,
            processes=True,
            memory_limit=memory_limit,
            asynchronous=asynchronous,
            dashboard_address=dashboard_address,
        )

    try:
        client = distributed.Client.current()

    except ValueError:
        client = toolviper.dask.menrva.MenrvaClient(cluster)
        client.get_versions(check=True)

    # When constructing a graph that has local-cache enabled, all workers need to be up and running.
    if local_cache or wait_for_workers:
        client.wait_for_workers(n_workers=cores)

    # logger.debug(f"These are the worker log parameters:\n")
    # logger.debug(f"{display.DataDict.from_dict(worker_log_params).display(interactive=False)}")

    if local_cache or worker_log_params:
        # Use the client-agnostic helper rather than client.load_plugin(): the
        # client returned by distributed.Client.current() above may be a plain
        # distributed.Client (e.g. one created elsewhere in the session), which
        # does not have the MenrvaClient.load_plugin method.
        toolviper.dask.menrva.load_plugin(
            client,
            directory=plugin_path,
            plugin="worker",
            name="worker_logger",
            local_cache=local_cache,
            log_params=worker_log_params,
        )

    logger.info("Client " + str(client))

    return client


def _plan_placements(cores, worker_gpus, worker_cpu_affinity, worker_env, asynchronous):
    """The workers' placements for local_client, after refusing what contradicts them."""
    if asynchronous:
        raise ValueError(
            "worker_gpus, worker_cpu_affinity and worker_env need a synchronous client (asynchronous=False)"
        )
    try:
        distributed.Client.current()
    except ValueError:
        pass
    else:
        raise ValueError(
            "a Dask client is already running: close it before asking for worker_gpus, "
            "worker_cpu_affinity or worker_env (its workers were started without them)"
        )
    placement.check_worker_env(worker_env, worker_gpus, worker_cpu_affinity)
    if worker_gpus is None and worker_cpu_affinity is None:
        count = cores or multiprocessing.cpu_count()
        return [placement.Placement(i, None, None) for i in range(count)]
    return placement.plan(cores, worker_gpus, worker_cpu_affinity)


#: How long local_client waits for its placed workers after they started (they start before this wait)
_PLACED_WORKER_TIMEOUT_S = 600


def _placed_client(
    placements,
    worker_env,
    memory_limit,
    dashboard_address,
    local_cache,
    worker_log_params,
    plugin_path,
):
    """local_client's cluster of placed workers: start every worker (an error raises here), wait for them, and
    check each one. Variables a library reads when it loads (placement.LOAD_TIME_ENV, MALLOC_*) also go into the
    environment before the worker processes start, where they take effect."""
    env = {str(k): str(v) for k, v in (worker_env or {}).items()}
    load_time, remove = placement.start_environment(env)
    pre_spawn = {
        f"distributed.nanny.pre-spawn-environ.{k}": v for k, v in load_time.items()
    }
    # A Nanny spawns its worker from this process's environment and takes its pre-spawn variables from it before its
    # Dask config (distributed's _get_env_variables), so an inherited value (TACC presets OMP_NUM_THREADS=1) would
    # win: set (or, for OpenMP placement variables given empty, remove) them here while the workers start, and put
    # the environment back after.
    saved = {k: os.environ.get(k) for k in [*load_time, *remove]}
    cluster = None
    client = None
    try:
        os.environ.update(load_time)
        for k in remove:
            os.environ.pop(k, None)
        try:
            with dask.config.set(pre_spawn):
                cluster = placement.PlacedCluster(
                    worker_envs=[{**p.env(), **env} for p in placements],
                    threads_per_worker=1,
                    processes=True,
                    memory_limit=memory_limit,
                    dashboard_address=dashboard_address,
                )
                cluster.start_planned()
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        client = toolviper.dask.menrva.MenrvaClient(cluster)
        client.get_versions(check=True)
        client.wait_for_workers(
            n_workers=len(placements), timeout=_PLACED_WORKER_TIMEOUT_S
        )
        client.worker_placement = placement.check_workers(client, placements, env)
    except BaseException as e:
        if client is not None:
            client.close()
        if cluster is not None:
            cluster.close()
        from distributed.exceptions import WorkerStartTimeoutError

        if isinstance(e, WorkerStartTimeoutError):
            raise RuntimeError(f"the placed workers did not all start: {e}") from e
        raise
    for report in client.worker_placement.values():
        planned = report["placement"] or {}
        logger.info(
            f"worker {report['name']}: GPU {planned.get('gpu_index')}, CPUs {planned.get('cpus')} "
            f"({planned.get('cpu_source') or 'unchanged'}), pid {report['pid']}"
        )
    if local_cache or worker_log_params:
        toolviper.dask.menrva.load_plugin(
            client,
            directory=plugin_path,
            plugin="worker",
            name="worker_logger",
            local_cache=local_cache,
            log_params=worker_log_params,
        )
    logger.info("Client " + str(client))
    return client


@parameter.validate()
def distributed_client(
    cluster: Any,
    dask_local_dir: str | None = None,
    log_params: dict[str, Any] | None = None,
    worker_log_params: dict[str, Any] | None = None,
) -> distributed.Client:
    """Setup dask cluster and logger.

    Parameters
    ----------
    cluster : Any
        An existing dask cluster instance.
    dask_local_dir : str, optional
        Where Dask should store temporary files.
    log_params : dict, optional
        The logger for the main process.
    worker_log_params : dict, optional
        The logger for the workers.

    Returns
    -------
    distributed.Client
        Dask Distributed Client
    """

    log_params = _get_log_params(log_params, DEFAULT_CLIENT_LOG_PARAMS)
    worker_log_params = _get_log_params(worker_log_params, DEFAULT_WORKER_LOG_PARAMS)

    # If the user wants to change the global logger name from the
    # default value of toolviper
    os.environ["VIPER_LOGGER_NAME"] = log_params["logger_name"]

    logger.setup_logger(**log_params)

    if dask_local_dir is None:
        logger.warning(
            f"It is recommended that the local cache directory be set using "
            f"the {colorize.blue('dask_local_dir')} parameter."
        )

    _set_up_dask(dask_local_dir)
    # The cluster already exists, so this reaches only workers that Nannies in
    # this process spawn later, for example when a LocalCluster scales up.
    _keep_glibc_dynamic_mmap_threshold()

    logger.debug(colorize.green("Checking functions availability:"))
    available_specs = {
        **load_libraries("slurm", "dask_jobqueue"),
        **load_libraries("dask_ssh", ["asyncssh", "jupyter_server_proxy", "paramiko"]),
        **load_libraries("CUDA", "dask_cuda"),
    }

    print_libraries_availability(available_specs)

    client = toolviper.dask.menrva.MenrvaClient(cluster)
    client.get_versions(check=True)
    logger.info("Created client " + str(client))
    return client


@parameter.validate()
def slurm_cluster_client(
    workers_per_node: int,
    cores_per_node: int,
    memory_per_node: str,
    number_of_nodes: int,
    queue: str,
    interface: str,
    python_env_dir: str,
    dask_local_dir: str,
    dask_log_dir: str,
    exclude_nodes: str = "",
    dashboard_port: int = 8787,
    local_dir: str | None = None,
    autorestrictor: bool = False,
    wait_for_workers: bool = True,
    log_params: dict[str, Any] | None = None,
    worker_log_params: dict[str, Any] | None = None,
    walltime: str = "24:00:00",
) -> distributed.Client:
    """Create a SLURM cluster and return a client.

    Parameters
    ----------
    workers_per_node : int
        Number of workers per node.
    cores_per_node : int
        Number of cores per node.
    memory_per_node : str
        Memory per node (e.g., '64GB').
    number_of_nodes : int
        Number of nodes to request.
    queue : str
        SLURM queue name.
    interface : str
        Network interface to use (e.g., 'ib0').
    python_env_dir : str
        Path to the python executable in the environment.
    dask_local_dir : str
        Local directory for dask workers.
    dask_log_dir : str
        Directory for dask logs.
    exclude_nodes : str, optional
        Comma-separated list of nodes to exclude.
    dashboard_port : int, optional
        Port for the dask dashboard.
    local_dir : str, optional
        Client local directory.
    autorestrictor : bool, optional
        Whether to use the autorestrictor plugin.
    wait_for_workers : bool, optional
        Whether to wait for workers to start.
    log_params : dict, optional
        Logger parameters for the client.
    worker_log_params : dict, optional
        Logger parameters for the workers.
    walltime : str, optional
        The wall time of each worker job. Defaults to "24:00:00".

    Returns
    -------
    distributed.Client
        The dask client connected to the SLURM cluster.

    Notes
    -----
    The job script makes the worker Nannies leave MALLOC_TRIM_THRESHOLD_ unset,
    as local_client does, by exporting DASK_DISTRIBUTED__NANNY__PRE_SPAWN_ENVIRON.
    The export is left out when MALLOC_TRIM_THRESHOLD_ is set in the environment
    of the calling process, or set to another value in its Dask config.

    The job script also exports the worker memory settings
    (distributed.worker.memory.target, spill, pause and terminate) and the comm
    timeouts (distributed.comm.timeouts.connect and tcp) of the calling process.
    A worker on another host reads its own Dask config and would run with Dask's
    defaults.
    """

    # https://github.com/dask/dask/issues/5577

    # from distributed import Client

    log_params = _get_log_params(log_params, DEFAULT_CLIENT_LOG_PARAMS)
    worker_log_params = _get_log_params(worker_log_params, DEFAULT_WORKER_LOG_PARAMS)

    if local_dir:
        os.environ["VIPER_LOCAL_DIR"] = local_dir
        local_cache = True
    else:
        local_cache = False

    logger.setup_logger(**log_params)

    _set_up_dask(dask_local_dir)

    """
    load libraries related functions of a distributed environment
    'available_specs' contains the function name and a flag that the function was loaded successfully
    """

    logger.debug(colorize.green("Checking functions availability:"))
    available_specs = {
        **load_libraries("slurm", "dask_jobqueue"),
        **load_libraries("dask_ssh", ["asyncssh", "jupyter_server_proxy", "paramiko"]),
        **load_libraries("CUDA", "dask_cuda"),
    }

    print_libraries_availability(available_specs)

    plugin_path = str(pathlib.Path(__file__).parent.resolve().joinpath("plugins/"))

    if local_cache or autorestrictor:
        dask.config.set(
            {"distributed.scheduler.preload": os.path.join(plugin_path, "scheduler.py")}
        )
        dask.config.set(
            {
                "distributed.scheduler.preload-argv": [
                    "--local_cache",
                    local_cache,
                    "--autorestrictor",
                    autorestrictor,
                ]
            }
        )

    # Passing job_script_prologue replaces the configured one, so keep it.
    job_script_prologue = list(
        dask.config.get("jobqueue.slurm.job-script-prologue", default=None)
        or dask.config.get("jobqueue.slurm.env-extra", default=None)
        or []
    )
    job_script_prologue += _worker_settings_prologue()
    if _keep_glibc_dynamic_mmap_threshold():
        job_script_prologue.append(_NANNY_UNSETS_MALLOC_TRIM_THRESHOLD_PROLOGUE)

    cluster = _dask_jobqueue().SLURMCluster(
        processes=workers_per_node,
        cores=cores_per_node,
        interface=interface,
        memory=memory_per_node,
        walltime=walltime,
        queue=queue,
        name="viper",
        python=python_env_dir,
        local_directory=dask_local_dir,
        log_directory=dask_log_dir,
        job_extra_directives=["--exclude=" + exclude_nodes],
        job_script_prologue=job_script_prologue,
        scheduler_options={"dashboard_address": ":" + str(dashboard_port)},
    )

    client = toolviper.dask.menrva.MenrvaClient(cluster)
    cluster.scale(workers_per_node * number_of_nodes)

    # When constructing a graph that has local cache enabled all workers need to be up and running.
    if local_cache or wait_for_workers:
        client.wait_for_workers(n_workers=workers_per_node * number_of_nodes)

    if local_cache or worker_log_params:
        toolviper.dask.menrva.load_plugin(
            client,
            directory=plugin_path,
            plugin="worker",
            name="worker_logger",
            local_cache=local_cache,
            log_params=worker_log_params,
        )

    logger.info("Created client " + str(client))

    return client


def auto_client():
    """
    A decorator that automatically manages a Dask client for the decorated function.

    If a client already exists, it uses the existing one.
    Otherwise, it creates a new local_client and shuts it down after the function completes.
    """

    def function_wrapper(function):
        @functools.wraps(function)
        def wrapper(*args, **kwargs):
            client = get_client()
            persistent_client = client is not None

            if not persistent_client:
                # Get client inputs if they exist
                if "client" in kwargs:
                    client_kwargs = kwargs["client"]
                    if isinstance(client_kwargs, dict):
                        client = local_client(**client_kwargs)
                    else:
                        client = local_client()
                else:
                    client = local_client()

            try:
                if client:
                    logger.info(f"Dask dashboard started at: {client.dashboard_link}")

                # Run the decorated function
                return function(*args, **kwargs)
            finally:
                # Ensure the client is closed even if the function raises an exception
                if not persistent_client and client:
                    client.shutdown()

        return wrapper

    return function_wrapper


def _set_up_dask(local_directory, worker_numeric_threads=1):
    if local_directory:
        dask.config.set({"temporary_directory": local_directory})

    dask.config.set({"distributed.scheduler.allowed-failures": 10})
    dask.config.set({"distributed.scheduler.work-stealing": True})
    # One root task per worker thread. Dask's default of 1.1 parks a second task
    # on every worker, where it waits behind the running one while other
    # workers are idle.
    dask.config.set({"distributed.scheduler.worker-saturation": 1.0})
    dask.config.set({"distributed.scheduler.unknown-task-duration": "99m"})
    dask.config.set({"distributed.worker.memory.pause": False})
    dask.config.set({"distributed.worker.memory.terminate": False})
    # Task results stay in memory: a worker spills nothing to disk.
    dask.config.set({"distributed.worker.memory.target": False})
    dask.config.set({"distributed.worker.memory.spill": False})
    # dask.config.set({"distributed.worker.memory.recent-to-old-time": "999s"})
    dask.config.set({"distributed.comm.timeouts.connect": "3600s"})
    dask.config.set({"distributed.comm.timeouts.tcp": "3600s"})
    # The scheduler restarts a worker that sends no heartbeat for this long. A
    # task that keeps the GIL or whose module is slow to import stops them.
    dask.config.set({"distributed.scheduler.worker-ttl": "3600s"})
    for variable in ("OMP_NUM_THREADS", "MKL_NUM_THREADS"):
        for environ in ("pre-spawn-environ", "environ"):
            dask.config.set(
                {f"distributed.nanny.{environ}.{variable}": worker_numeric_threads}
            )
    # https://docs.dask.org/en/stable/how-to/customize-initialization.html
