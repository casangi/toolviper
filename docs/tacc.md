## Running on TACC

`toolviper.dask.hpc.tacc_client` starts a Dask cluster on TACC's Slurm systems: Horizon, Vista, Stampede3 and Lonestar6. It writes job scripts that TACC's submit filters accept, checks the queue's limits before it submits, gives each worker one GPU on a GPU node, and encrypts every connection.

### One node: `local_client` with one GPU per worker

Inside a job on one node (an `idev` session or a batch script), use `local_client` directly:

```python
from toolviper.dask.client import local_client

client = local_client(
    worker_gpus="all", worker_cpu_affinity="gpu_socket", memory_limit="200GB"
)
```

- **`worker_gpus="all"`.** One worker per GPU. Each worker starts with `CUDA_VISIBLE_DEVICES` set to its GPU's UUID. Code that uses "the current device", such as AstroVIPER's GPU kernels, then uses that worker's GPU.
- **`worker_cpu_affinity="gpu_socket"`.** Pins every thread of each worker to an equal share of the cores near its GPU. On a Horizon GB node, workers 0-1 get cores 0-35 and 36-71, and workers 2-3 get 72-107 and 108-143.
- **`worker_env`.** Sets environment variables in every worker, over inherited ones (TACC sets `OMP_NUM_THREADS=1`). Thread counts and `MALLOC_*`, which libraries read when they load, are set before the worker processes start, so they take effect.
- **Keep CUDA out of a script's top level.** Each worker's GPU is set before its Worker starts but after the interpreter's start-up imports; code that initializes CUDA at import time would see every GPU (the check then fails and says so).
- **The start-up check.** After start-up, every worker is checked: CUDA must show it exactly its GPU, and every thread must run on its CPUs. `client.worker_placement` holds each worker's report.

`tacc_client(number_of_nodes=1, ...)` called inside a job does the same.

### Many nodes: `tacc_client`

```python
from toolviper.dask.hpc import tacc_client

if __name__ == "__main__":
    client = tacc_client(
        number_of_nodes=4, queue="gpu", walltime="02:00:00"
    )  # on Horizon
    ...  # build and compute the graph
```

- **`scheduler="dedicated_node"`** (the default): the scheduler and your script run on node 0 of one job of N+1 nodes.
- **`scheduler="login", allow_login_node=True`**: the scheduler and your script run in this process on the login node; the workers are one N-node job.
- **`jobs="per_node", allow_login_node=True`**: the scheduler runs on the login node; one job per `nodes_per_job` nodes (dask-jobqueue), so the cluster can scale.

**Dedicated node (the default).** `tacc_client` called on a login node submits one job and ends the process. That job runs your script again on node 0, from the same folder, where `tacc_client` returns the client. Call it first, under `if __name__ == "__main__":`, in a script; `python -c`, a REPL and notebooks need `scheduler="login"`. With `wait=True` it waits for the job and exits with its outcome. For sweeps, `submit_dedicated(points=[...], ...)` submits one job per point, each after the previous one, and `current_point()` gives the script its point on node 0.

**Login node.** The scheduler and your script stay on the login node, so keep the script light. Run it in tmux: SIGHUP and SIGTERM cancel the worker job.

**One job per node group.** Every job counts against the per-user job limits; `nodes_per_job > 1` gets past them (`number_of_nodes` must be a multiple of it).

### What it checks and writes

- **Queue limits.** Before submitting, the job sizes, wall time and counts are checked against the queue's limits. Each limit comes from `qlimits`, else from `scontrol`/`sacctmgr`, else from toolviper's profile of the system (marked as possibly stale). `check_queue_limits` is `"error"` (default), `"warn"` or `"off"`.
- **Job scripts.** No `--mem`, `--gres`, `--gpus-per-task` or `--export`. Always `-N`, `--ntasks-per-node`, `-t` and `-p`; `-A` only when given. Paths are expanded before they go into `#SBATCH` lines. Requesting or excluding nodes needs `allow_node_selection=True` in `slurm.header`.
- **The run's folder.** Under `log_dir` (default `$SCRATCH/toolviper-tacc`), readable by you only. It holds the scripts, the job logs (one file per node), the scheduler file and the run's TLS certificate. Without TLS, anyone on the cluster who reached the scheduler could run code as you. TLS needs the `cryptography` package (`pip install toolviper[hpc]`).
- **Dashboards.** The scheduler's HTTP server has no authentication. It listens on the loopback interface only, and without `dashboard_port` it serves only its health check: no dashboard, no `/info` pages with worker logs and errors. With `dashboard_port`, the log prints the SSH tunnel to use. On a login node every user of that node can reach its loopback ports, so ask for a dashboard there only when you need it.
- **Scaling (`jobs="per_node"`).** `client.tacc_cluster.scale(jobs=n)` or `.adapt(minimum_jobs=..., maximum_jobs=...)`. Adapting retires whole jobs, never one that started less than 15 minutes ago (it is billed for that long anyway).
- **Workers.** `python -m toolviper.dask.hpc.node_worker` starts the workers of each node with their GPUs, CPU sets and environment. Each worker takes the interface on the scheduler's subnet, which picks one InfiniBand rail on dual-rail nodes.
- **`dry_run=True`.** Returns the job scripts and the limits report and submits nothing.

### TACC's rules these follow

Slurm on these systems rejects `--mem`, `--gres` and `--gpus-per-task`; `--export` is to be avoided. sbatch does not work on compute nodes, and nodes are never requested by name. Jobs are billed for at least 15 minutes, and `$SCRATCH` is purged after 10 days without access.
