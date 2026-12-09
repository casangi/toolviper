"""What toolviper knows about TACC's systems: node shapes per queue, the published queue limits, GPU-to-CPU maps,
network interface names and launch rules.

The published limits are a fallback only: :mod:`toolviper.dask.hpc.limits` asks ``qlimits`` first, then Slurm
(``scontrol``, ``sacctmgr``), and marks profile values as possibly stale. The values come from TACC's user guides
(docs.tacc.utexas.edu/hpc/<system>/, read 2026-12-08); Horizon is an early-user system whose limits change.

Rules common to these systems (their user guides): Slurm rejects ``--mem``, ``--gres`` and ``--gpus-per-task``;
``--export`` is to be avoided; ``-N``, ``-n`` or ``--ntasks-per-node``, ``-t`` and ``-p`` are given; ``#SBATCH`` lines
cannot use environment variables; specific nodes are never requested or excluded without TACC's approval; sbatch does
not work on compute nodes (stated for Horizon and Vista).
"""

from __future__ import annotations

import dataclasses
import os
import socket

#: Where the published limits come from (shown by the limits report).
SOURCE = "TACC user guide, read 2026-12-08 (may be stale)"


@dataclasses.dataclass(frozen=True)
class Queue:
    """One queue (Slurm partition) and the nodes it runs on."""

    name: str
    node_type: str
    cores: int  # physical cores per node (one hardware thread per core on all of these systems)
    memory_gb: float  # host memory per node
    gpus: int = 0
    gpu_model: str | None = None
    gpu_vendor: str | None = (
        None  # "nvidia": worker_gpus works; others are not supported
    )
    #: nvidia-smi GPU index -> the CPUs near it (the last fallback of placement.gpu_cpus)
    gpu_cpu_map: dict[int, str] | None = None
    min_nodes: int | None = None
    max_nodes: int | None = None  # per job
    max_wall: str | None = None
    max_nodes_per_user: int | None = None
    max_jobs_per_user: int | None = None
    max_submit: int | None = None
    charge_su_per_node_hour: float | None = None


@dataclasses.dataclass(frozen=True)
class System:
    name: str
    #: host name suffixes of its login and compute nodes (``hostname -f``)
    host_suffixes: tuple[str, ...]
    #: values of SLURM_CLUSTER_NAME
    cluster_names: tuple[str, ...]
    queues: dict[str, Queue]
    #: network interfaces of the login and compute nodes, when known (None: chosen automatically)
    login_interface: str | None = None
    compute_interface: str | None = None
    #: billed minimum per job, in seconds
    minimum_billed_s: float = 900.0
    notes: str = ""

    def queue(self, name: str) -> Queue:
        if name not in self.queues:
            raise ValueError(
                f"{self.name} has no queue {name!r} in toolviper's profile: one of {sorted(self.queues)}"
            )
        return self.queues[name]


def _queues(*queues: Queue) -> dict[str, Queue]:
    return {q.name: q for q in queues}


_HORIZON_GB = dict(
    node_type="Grace Blackwell (GB)",
    cores=144,
    memory_gb=956.0,
    gpus=4,
    gpu_model="GB200",
    gpu_vendor="nvidia",
    gpu_cpu_map={0: "0-71", 1: "0-71", 2: "72-143", 3: "72-143"},
    charge_su_per_node_hour=2.0,
)
_VISTA_GH = dict(
    node_type="Grace Hopper (GH)",
    cores=72,
    memory_gb=116.0,
    gpus=1,
    gpu_model="H200",
    gpu_vendor="nvidia",
    charge_su_per_node_hour=1.0,
)
_S3_SKX = dict(node_type="SKX", cores=48, memory_gb=192.0, charge_su_per_node_hour=1.0)
_LS6_A100 = dict(
    node_type="A100 GPU",
    cores=128,
    memory_gb=256.0,
    gpus=3,
    gpu_model="A100 PCIe 40GB",
    gpu_vendor="nvidia",
    gpu_cpu_map={0: "0-63", 1: "64-127", 2: "64-127"},
    charge_su_per_node_hour=3.0,
)
_LS6_CPU = dict(
    node_type="Compute (EPYC 7763)",
    cores=128,
    memory_gb=256.0,
    charge_su_per_node_hour=1.0,
)

SYSTEMS: dict[str, System] = {
    "horizon": System(
        name="horizon",
        host_suffixes=("horizon.tacc.utexas.edu",),
        cluster_names=("horizon",),
        queues=_queues(
            Queue("gpu-dev", max_nodes=8, max_wall="02:00:00", **_HORIZON_GB),
            Queue("gpu", max_nodes=64, max_wall="48:00:00", **_HORIZON_GB),
            Queue("gpu-large", max_nodes=256, max_wall="48:00:00", **_HORIZON_GB),
        ),
        notes="Early-user system: only the Grace Blackwell queues are open; per-user job limits are not published "
        "(qlimits). Each GB node has two 800 Gb/s InfiniBand rails, one per socket.",
    ),
    "vista": System(
        name="vista",
        host_suffixes=("vista.tacc.utexas.edu",),
        cluster_names=("vista",),
        queues=_queues(
            Queue(
                "gg",
                node_type="Grace Grace (GG)",
                cores=144,
                memory_gb=237.0,
                min_nodes=1,
                max_nodes=32,
                max_wall="48:00:00",
                max_nodes_per_user=128,
                max_jobs_per_user=20,
                max_submit=40,
                charge_su_per_node_hour=0.33,
            ),
            Queue(
                "gh",
                min_nodes=1,
                max_nodes=64,
                max_wall="48:00:00",
                max_nodes_per_user=192,
                max_jobs_per_user=20,
                max_submit=40,
                **_VISTA_GH,
            ),
            Queue(
                "gh-dev",
                min_nodes=1,
                max_nodes=8,
                max_wall="02:00:00",
                max_nodes_per_user=8,
                max_jobs_per_user=1,
                max_submit=3,
                **_VISTA_GH,
            ),
        ),
        login_interface="ibp1s0",  # RADPS's Vista runs: InfiniBand is ibp1s0 on login nodes, ib0 on compute nodes
        compute_interface="ib0",
    ),
    "stampede3": System(
        name="stampede3",
        host_suffixes=("stampede3.tacc.utexas.edu",),
        cluster_names=("stampede3",),
        queues=_queues(
            Queue(
                "skx",
                max_nodes=256,
                max_wall="48:00:00",
                max_nodes_per_user=256,
                max_jobs_per_user=40,
                max_submit=60,
                **_S3_SKX,
            ),
            Queue(
                "skx-dev",
                max_nodes=16,
                max_wall="02:00:00",
                max_nodes_per_user=16,
                max_jobs_per_user=2,
                max_submit=4,
                **_S3_SKX,
            ),
            Queue(
                "icx",
                node_type="ICX",
                cores=80,
                memory_gb=256.0,
                max_nodes=32,
                max_wall="48:00:00",
                max_nodes_per_user=48,
                max_jobs_per_user=12,
                max_submit=20,
                charge_su_per_node_hour=1.5,
            ),
            Queue(
                "spr",
                node_type="SPR HBM",
                cores=112,
                memory_gb=128.0,
                max_nodes=32,
                max_wall="48:00:00",
                max_nodes_per_user=40,
                max_jobs_per_user=24,
                max_submit=36,
                charge_su_per_node_hour=2.0,
            ),
            Queue(
                "nvdimm",
                node_type="ICX large memory",
                cores=80,
                memory_gb=4096.0,
                max_nodes=1,
                max_wall="48:00:00",
                max_nodes_per_user=1,
                max_jobs_per_user=2,
                max_submit=4,
                charge_su_per_node_hour=4.0,
            ),
            Queue(
                "h100",
                node_type="H100",
                cores=96,
                memory_gb=1024.0,
                gpus=4,
                gpu_model="H100 SXM5",
                gpu_vendor="nvidia",
                max_nodes=4,
                max_wall="48:00:00",
                max_nodes_per_user=4,
                max_jobs_per_user=2,
                max_submit=4,
                charge_su_per_node_hour=4.0,
            ),
            Queue(
                "pvc",
                node_type="PVC",
                cores=96,
                memory_gb=1024.0,
                gpus=4,
                gpu_model="Intel Data Center GPU Max 1550",
                gpu_vendor="intel",
                max_nodes=4,
                max_wall="48:00:00",
                max_nodes_per_user=4,
                max_jobs_per_user=2,
                max_submit=4,
                charge_su_per_node_hour=3.0,
            ),
        ),
        notes="Omni-Path fabric (InfiniBand on the H100 nodes).",
    ),
    "lonestar6": System(
        name="lonestar6",
        host_suffixes=("ls6.tacc.utexas.edu", "lonestar6.tacc.utexas.edu"),
        cluster_names=("ls6", "lonestar6"),
        queues=_queues(
            Queue(
                "normal",
                min_nodes=1,
                max_nodes=64,
                max_wall="48:00:00",
                max_nodes_per_user=64,
                max_jobs_per_user=20,
                max_submit=100,
                **_LS6_CPU,
            ),
            Queue(
                "development",
                max_nodes=8,
                max_wall="02:00:00",
                max_nodes_per_user=8,
                max_jobs_per_user=1,
                max_submit=3,
                **_LS6_CPU,
            ),
            Queue(
                "large",
                min_nodes=65,
                max_nodes=256,
                max_wall="48:00:00",
                max_nodes_per_user=256,
                max_jobs_per_user=1,
                max_submit=4,
                **_LS6_CPU,
            ),
            Queue(
                "gpu-a100",
                max_nodes=8,
                max_wall="48:00:00",
                max_nodes_per_user=12,
                max_jobs_per_user=8,
                max_submit=32,
                **_LS6_A100,
            ),
            Queue(
                "gpu-a100-dev",
                max_nodes=2,
                max_wall="02:00:00",
                max_nodes_per_user=2,
                max_jobs_per_user=1,
                max_submit=3,
                **_LS6_A100,
            ),
            Queue(
                "gpu-h100",
                node_type="H100 GPU",
                cores=96,
                memory_gb=384.0,
                gpus=2,
                gpu_model="H100 PCIe 80GB",
                gpu_vendor="nvidia",
                gpu_cpu_map={0: "0-47", 1: "48-95"},
                max_nodes=1,
                max_wall="48:00:00",
                max_nodes_per_user=1,
                max_jobs_per_user=1,
                max_submit=4,
                charge_su_per_node_hour=6.0,
            ),
        ),
        notes="The large queue needs a help desk request. GPU-to-socket maps assume socket-contiguous CPU numbers; "
        "sysfs and nvidia-smi take precedence.",
    ),
}


def detect_system(
    environ: dict | None = None, hostname: str | None = None
) -> System | None:
    """The TACC system this process runs on: from SLURM_CLUSTER_NAME, else from the host name's domain; None when
    neither matches."""
    environ = os.environ if environ is None else environ
    cluster = (environ.get("SLURM_CLUSTER_NAME") or "").lower()
    for system in SYSTEMS.values():
        if cluster and cluster in system.cluster_names:
            return system
    host = (hostname or socket.getfqdn() or "").lower()
    for system in SYSTEMS.values():
        if any(host == s or host.endswith("." + s) for s in system.host_suffixes):
            return system
    return None


def get_system(
    name: str | None = None, environ: dict | None = None, hostname: str | None = None
) -> System:
    """The named system, or the detected one; an error names the known systems."""
    if name:
        if name.lower() not in SYSTEMS:
            raise ValueError(f"unknown TACC system {name!r}: one of {sorted(SYSTEMS)}")
        return SYSTEMS[name.lower()]
    system = detect_system(environ, hostname)
    if system is None:
        raise ValueError(
            f"this host ({hostname or socket.getfqdn()}) is not a TACC system toolviper knows: pass "
            f"system= (one of {sorted(SYSTEMS)})"
        )
    return system
