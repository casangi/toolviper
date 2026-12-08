"""Where the Dask workers of one node run: each worker's GPU and CPU set.

``local_client(worker_gpus=..., worker_cpu_affinity=..., worker_env=...)`` and the TACC node workers
(``python -m toolviper.dask.hpc.node_worker``) use this module to

* list the GPUs this process may use (:func:`visible_gpus`: ``nvidia-smi``, filtered and ordered by
  ``CUDA_VISIBLE_DEVICES``);
* plan one :class:`Placement` per worker (:func:`plan`): its GPU, and its CPU set, which is a share of the cores
  near that GPU (the GPU's socket);
* start each worker with its placement: ``CUDA_VISIBLE_DEVICES=<GPU UUID>`` and ``CUDA_DEVICE_ORDER=PCI_BUS_ID`` in
  its Nanny's environment, and its CPU set applied to every thread by the worker preload (:func:`dask_setup`) before
  any task runs. The Nanny sets that environment in the worker process before the Worker and its tasks start, but
  after the interpreter's start-up imports (the spawned process imports distributed, numpy among it, and runs the
  script's top level as ``__mp_main__``). So CUDA must not be initialized at a script's top level (keep it under
  ``if __name__ == "__main__":``), and variables read when a library loads (:data:`LOAD_TIME_ENV`) must be the same
  for every worker: they are also set before the process starts (``distributed.nanny.pre-spawn-environ``);
* check every worker after start-up (:func:`worker_report`, :func:`problems`): CUDA sees exactly its GPU and every
  thread runs on its CPUs. A mismatch is an error.

The CPUs near a GPU come from, in order: an explicit list; the GPU's PCI device in sysfs (``local_cpulist``, else its
NUMA node's CPUs); the ``CPU Affinity`` column of ``nvidia-smi topo -m``; a cluster profile's map. A source counts
only when it names a proper subset of the node's CPUs. On a one-socket node none does, and the GPUs share the node's
CPUs. A fallback is logged at INFO.
"""

from __future__ import annotations

import contextlib
import contextvars
import copy
import ctypes
import dataclasses
import operator
import os
import re
import shutil
import socket
import subprocess
import sys
from collections.abc import Iterable
from typing import Any

import dask
import distributed

import toolviper.utils.logger as logger

#: Environment variables a placed worker starts with (set by its Nanny): its CPU set, and its GPU for the check.
WORKER_CPUS = "TOOLVIPER_WORKER_CPUS"
WORKER_GPU_UUID = "TOOLVIPER_WORKER_GPU_UUID"
WORKER_GPU_BUS = "TOOLVIPER_WORKER_GPU_BUS"
#: The worker preload that applies the CPU set (this module: :func:`dask_setup`).
PRELOAD = "toolviper.dask.placement"
#: Variables that place OpenMP threads themselves; refused with a CPU placement, which they would contradict.
OPENMP_PLACEMENT = ("OMP_PROC_BIND", "OMP_PLACES", "GOMP_CPU_AFFINITY", "KMP_AFFINITY")
#: Variables a library reads when it loads (thread pools, glibc's allocator), before the Nanny's per-worker
#: environment reaches the worker; they go into the environment before the worker process starts instead.
LOAD_TIME_ENV = (
    "OMP_NUM_THREADS",
    "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "GOTO_NUM_THREADS",
)
#: Variables that carry the placement; a user's worker_env must not set them when the placement does.
PLACEMENT_ENV = ("CUDA_VISIBLE_DEVICES", "CUDA_DEVICE_ORDER")
#: Variables reported by :func:`worker_report`, besides those of ``worker_env``.
REPORTED_ENV = (
    "CUDA_VISIBLE_DEVICES",
    "CUDA_DEVICE_ORDER",
    "OMP_NUM_THREADS",
    "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    WORKER_CPUS,
    "VIPER_LOCAL_DIR",
)


# ------------------------------------------------------------------ CPU lists


def parse_cpulist(text: str | Iterable[int]) -> list[int]:
    """CPU numbers from a Linux CPU list ("0-3,8,10-11") or an iterable of numbers."""
    if not isinstance(text, str):
        return sorted({int(cpu) for cpu in text})
    cpus = set()
    for part in text.replace(" ", "").split(","):
        if not part:
            continue
        if "-" in part:
            first, last = part.split("-", 1)
            cpus.update(range(int(first), int(last) + 1))
        else:
            cpus.add(int(part))
    return sorted(cpus)


def format_cpulist(cpus: Iterable[int]) -> str:
    """The Linux CPU list of ``cpus`` ("0-3,8,10-11")."""
    cpus = sorted(set(cpus))
    parts, start = [], None
    for i, cpu in enumerate(cpus):
        if start is None:
            start = cpu
        if i + 1 == len(cpus) or cpus[i + 1] != cpu + 1:
            parts.append(str(start) if start == cpu else f"{start}-{cpu}")
            start = None
    return ",".join(parts)


def _read(path: str) -> str | None:
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return None


def online_cpus(sysfs: str = "/sys") -> list[int]:
    """The node's online CPUs (all of them, not only this process's)."""
    text = _read(os.path.join(sysfs, "devices/system/cpu/online"))
    return parse_cpulist(text) if text else list(range(os.cpu_count() or 1))


def cpu_sockets(sysfs: str = "/sys") -> int:
    """How many NUMA nodes of this node have CPUs (1 when sysfs does not tell)."""
    base = os.path.join(sysfs, "devices/system/node")
    try:
        names = [n for n in os.listdir(base) if re.fullmatch(r"node\d+", n)]
    except OSError:
        return 1
    return max(1, sum(1 for n in names if _read(os.path.join(base, n, "cpulist"))))


def allowed_cpus() -> list[int]:
    """The CPUs this process may run on (the job step's cgroup cpuset). Linux only."""
    if not hasattr(os, "sched_getaffinity"):
        raise ValueError(
            "worker_cpu_affinity needs Linux (os.sched_getaffinity); this is "
            + sys.platform
        )
    return sorted(os.sched_getaffinity(0))


def start_environment(env: dict[str, str]) -> tuple[dict[str, str], list[str]]:
    """What a worker process must start with, not receive later from its Nanny: the variables libraries read when
    they load (set), and OpenMP placement variables given empty (removed), so an inherited value cannot win. A Nanny
    spawns its worker from this process's environment and takes its pre-spawn variables from it first."""
    set_now = {k: v for k, v in env.items() if is_load_time(k)}
    remove = [k for k in OPENMP_PLACEMENT if k in env and env[k] == ""]
    return set_now, remove


def is_load_time(name: str) -> bool:
    """Whether a library reads ``name`` when it loads (see :data:`LOAD_TIME_ENV`; also glibc's MALLOC_*)."""
    return name in LOAD_TIME_ENV or name.startswith("MALLOC_")


def check_worker_env(
    worker_env: dict | None,
    worker_gpus,
    worker_cpu_affinity,
    environ: dict | None = None,
) -> dict:
    """``worker_env`` as strings, after refusing what would undo or contradict the placement: placement variables
    (CUDA_VISIBLE_DEVICES and CUDA_DEVICE_ORDER with worker_gpus; TOOLVIPER_WORKER_* always) and, with a CPU
    placement, OpenMP's own placement variables (in worker_env or inherited from ``environ``)."""
    environ = os.environ if environ is None else environ
    env = {str(k): str(v) for k, v in (worker_env or {}).items()}
    internal = [k for k in env if k.startswith("TOOLVIPER_WORKER_")]
    if internal:
        raise ValueError(
            f"worker_env must not set {internal}: they carry the placement"
        )
    if worker_gpus is not None:
        cuda = [k for k in PLACEMENT_ENV if k in env]
        if cuda:
            raise ValueError(
                f"worker_env sets {cuda}, which worker_gpus sets for each worker"
            )
    if worker_cpu_affinity is not None:
        openmp = [
            k for k in OPENMP_PLACEMENT if binds_openmp(k, env.get(k, environ.get(k)))
        ]
        if openmp:
            raise ValueError(
                f"{openmp} place OpenMP threads themselves, which worker_cpu_affinity already does: "
                "unset them (or give worker_env empty values for them, which unsets them in the workers)"
            )
    return env


def binds_openmp(name: str, value: str | None) -> bool:
    """Whether OpenMP placement variable ``name`` set to ``value`` binds threads to CPUs (OMP_PROC_BIND=false and a
    KMP_AFFINITY of type none or disabled do not; an empty or missing value does not)."""
    if not value:
        return False
    if name == "OMP_PROC_BIND":
        return value.strip().lower() not in ("false",)
    if name == "KMP_AFFINITY":
        return not (
            {"none", "disabled"} & {part.strip().lower() for part in value.split(",")}
        )
    return True


def _positions(worker_gpus):
    """worker_gpus with any non-string sequence (tuple, numpy array) as a list of Python ints."""
    if worker_gpus is None or isinstance(worker_gpus, str):
        return worker_gpus
    try:
        items = list(worker_gpus)
    except TypeError:
        raise ValueError(
            f"worker_gpus={worker_gpus!r}: 'all' or a non-empty list of GPU positions"
        ) from None
    out = []
    for item in items:
        if isinstance(item, bool):
            raise ValueError(f"worker_gpus={worker_gpus!r}: GPU positions are integers")
        try:
            out.append(operator.index(item))
        except TypeError:
            raise ValueError(
                f"worker_gpus={worker_gpus!r}: GPU positions are integers"
            ) from None
    return out


def physical_cores(cpus: Iterable[int], sysfs: str = "/sys") -> list[list[int]]:
    """``cpus`` grouped by physical core (hardware threads together), ordered by their first CPU."""
    cpus = sorted(set(cpus))
    cores: dict[tuple[int, ...], list[int]] = {}
    for cpu in cpus:
        base = os.path.join(sysfs, f"devices/system/cpu/cpu{cpu}/topology")
        siblings = _read(os.path.join(base, "core_cpus_list")) or _read(
            os.path.join(base, "thread_siblings_list")
        )
        key = tuple(parse_cpulist(siblings)) if siblings else (cpu,)
        cores.setdefault(key, []).append(cpu)
    return sorted(cores.values(), key=lambda core: core[0])


def split_cores(
    cpus: Iterable[int], parts: int, sysfs: str = "/sys"
) -> list[list[int]]:
    """``cpus`` split into ``parts`` contiguous shares of whole physical cores, as equal as they can be (the first
    shares take the remainder)."""
    cores = physical_cores(cpus, sysfs)
    if parts > len(cores):
        raise ValueError(
            f"{parts} workers cannot share {len(cores)} cores ({format_cpulist(cpus)}) a core or more each"
        )
    size, extra = divmod(len(cores), parts)
    shares, start = [], 0
    for i in range(parts):
        n = size + (1 if i < extra else 0)
        shares.append(sorted(cpu for core in cores[start : start + n] for cpu in core))
        start += n
    return shares


# ------------------------------------------------------------------ GPUs


@dataclasses.dataclass(frozen=True)
class Gpu:
    """One NVIDIA GPU: its nvidia-smi index (PCI bus order), UUID and PCI bus id."""

    index: int
    uuid: str
    pci_bus_id: str


def pci_key(bus: str) -> tuple[int, int, int, int]:
    """(domain, bus, device, function) of a PCI bus id in any of the forms nvidia-smi ("00000009:01:00.0"), CUDA
    ("0009:01:00.0") and sysfs ("0009:01:00.0") write."""
    match = re.fullmatch(
        r"\s*(?:([0-9a-fA-F]+):)?([0-9a-fA-F]+):([0-9a-fA-F]+)\.([0-9a-fA-F])\s*",
        bus or "",
    )
    if not match:
        raise ValueError(f"not a PCI bus id: {bus!r}")
    domain, number, device, function = match.groups()
    return int(domain or "0", 16), int(number, 16), int(device, 16), int(function, 16)


def sysfs_bus_id(bus: str) -> str:
    """A PCI bus id as sysfs names its device folder ("0009:01:00.0")."""
    domain, number, device, function = pci_key(bus)
    return f"{domain:04x}:{number:02x}:{device:02x}.{function:x}"


def _nvidia_smi(nvidia_smi: str | None) -> str:
    exe = nvidia_smi or shutil.which("nvidia-smi")
    if not exe:
        raise RuntimeError(
            "worker_gpus needs nvidia-smi (the NVIDIA driver's tool) on the PATH"
        )
    return exe


def node_gpus(nvidia_smi: str | None = None) -> list[Gpu]:
    """Every GPU of the node, in nvidia-smi's order (PCI bus order)."""
    exe = _nvidia_smi(nvidia_smi)
    done = subprocess.run(
        [exe, "--query-gpu=index,uuid,pci.bus_id", "--format=csv,noheader"],
        capture_output=True,
        text=True,
        timeout=60,
    )
    if done.returncode != 0:
        raise RuntimeError(f"nvidia-smi failed: {(done.stderr or done.stdout).strip()}")
    gpus = []
    for line in done.stdout.strip().splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 3:
            gpus.append(Gpu(int(parts[0]), parts[1], parts[2]))
    return gpus


def visible_gpus(
    environ: dict | None = None,
    nvidia_smi: str | None = None,
    gpus: list[Gpu] | None = None,
) -> list[Gpu]:
    """The GPUs this process may use, in CUDA's order: the node's GPUs, filtered and ordered by
    ``CUDA_VISIBLE_DEVICES`` when it is set (GPU UUIDs, unique UUID prefixes, or nvidia-smi indices)."""
    environ = os.environ if environ is None else environ
    gpus = node_gpus(nvidia_smi) if gpus is None else gpus
    visible = environ.get("CUDA_VISIBLE_DEVICES")
    if visible is None:
        return list(gpus)
    chosen = []
    for item in (part.strip() for part in visible.split(",")):
        if not item:
            continue
        if item.startswith("MIG-"):
            raise ValueError(
                f"CUDA_VISIBLE_DEVICES={visible}: MIG devices are not supported"
            )
        if item.startswith("GPU-"):
            matches = [g for g in gpus if g.uuid.startswith(item)]
        elif item.lstrip("-").isdigit():
            if int(item) < 0:
                break  # CUDA stops at the first invalid entry
            matches = [g for g in gpus if g.index == int(item)]
            if environ.get("CUDA_DEVICE_ORDER") != "PCI_BUS_ID":
                logger.info(
                    f"CUDA_VISIBLE_DEVICES={visible} uses indices without CUDA_DEVICE_ORDER=PCI_BUS_ID: read as "
                    "nvidia-smi's (PCI bus) indices"
                )
        else:
            raise ValueError(f"CUDA_VISIBLE_DEVICES={visible}: cannot read {item!r}")
        if len(matches) != 1:
            break  # CUDA ignores the entry and every one after it
        if matches[0] not in chosen:
            chosen.append(matches[0])
    return chosen


def topo_cpu_affinity(nvidia_smi: str | None = None) -> dict[int, str]:
    """The ``CPU Affinity`` column of ``nvidia-smi topo -m`` per GPU index ({} when it cannot be read)."""
    try:
        done = subprocess.run(
            [_nvidia_smi(nvidia_smi), "topo", "-m"],
            capture_output=True,
            text=True,
            timeout=60,
        )
    except (OSError, RuntimeError, subprocess.SubprocessError):
        return {}
    return parse_topo(done.stdout) if done.returncode == 0 else {}


def parse_topo(text: str) -> dict[int, str]:
    lines = [re.sub(r"\x1b\[[0-9;]*m", "", line) for line in text.splitlines()]
    header = next((line.split("\t") for line in lines if "CPU Affinity" in line), None)
    if not header:
        return {}
    column = [cell.strip() for cell in header].index("CPU Affinity")
    out = {}
    for line in lines:
        cells = line.split("\t")
        match = re.fullmatch(r"GPU(\d+)", cells[0].strip()) if cells else None
        if (
            match
            and len(cells) > column
            and re.fullmatch(r"[\d,\-]+", cells[column].strip())
        ):
            out[int(match.group(1))] = cells[column].strip()
    return out


def gpu_cpus(
    gpu: Gpu,
    online: list[int],
    topo: dict[int, str] | None = None,
    cpu_map: dict | None = None,
    sysfs: str = "/sys",
) -> tuple[list[int], str]:
    """The CPUs near ``gpu`` and where that came from: the first of sysfs ``local_cpulist``, sysfs NUMA node, ``nvidia-smi
    topo -m`` and ``cpu_map`` (a cluster profile's {nvidia-smi index: CPU list}) that names a proper subset of the
    node's CPUs, else every online CPU ("node")."""
    whole = set(online)
    device = os.path.join(sysfs, "bus/pci/devices", sysfs_bus_id(gpu.pci_bus_id))
    candidates = [("sysfs local_cpulist", _read(os.path.join(device, "local_cpulist")))]
    numa = _read(os.path.join(device, "numa_node"))
    if numa and numa.lstrip("-").isdigit() and int(numa) >= 0:
        candidates.append(
            (
                f"sysfs NUMA node {numa}",
                _read(os.path.join(sysfs, f"devices/system/node/node{numa}/cpulist")),
            )
        )
    candidates.append(("nvidia-smi topo -m", (topo or {}).get(gpu.index)))
    candidates.append(("cluster profile", (cpu_map or {}).get(gpu.index)))
    for source, text in candidates:
        if not text:
            continue
        cpus = set(parse_cpulist(text)) & whole
        if cpus and cpus != whole:
            return sorted(cpus), source
    return sorted(whole), "node"


# ------------------------------------------------------------------ the plan

#: A cluster profile's {nvidia-smi index: CPU list}, the last source for "gpu_socket" when no map is passed to
#: :func:`plan`; set with :func:`profile_cpu_map` (toolviper.dask.hpc's one-node mode, through local_client).
PROFILE_CPU_MAP: contextvars.ContextVar[dict | None] = contextvars.ContextVar(
    "PROFILE_CPU_MAP", default=None
)


@contextlib.contextmanager
def profile_cpu_map(cpu_map: dict | None):
    token = PROFILE_CPU_MAP.set(cpu_map)
    try:
        yield
    finally:
        PROFILE_CPU_MAP.reset(token)


@dataclasses.dataclass
class Placement:
    """Worker ``worker``'s GPU (None: no GPU of its own) and CPU set (None: unchanged), and where the CPU set came
    from."""

    worker: int
    gpu: Gpu | None
    cpus: list[int] | None
    cpu_source: str = ""

    def env(self) -> dict[str, str]:
        """The worker's environment: its GPU, the CUDA device order, and its CPU set."""
        env = {}
        if self.gpu is not None:
            env |= {
                "CUDA_VISIBLE_DEVICES": self.gpu.uuid,
                "CUDA_DEVICE_ORDER": "PCI_BUS_ID",
                WORKER_GPU_UUID: self.gpu.uuid,
                WORKER_GPU_BUS: self.gpu.pci_bus_id,
            }
        if self.cpus is not None:
            env[WORKER_CPUS] = format_cpulist(self.cpus)
        return env

    def describe(self) -> dict[str, Any]:
        return {
            "worker": self.worker,
            "gpu_index": self.gpu.index if self.gpu else None,
            "gpu_uuid": self.gpu.uuid if self.gpu else None,
            "gpu_pci_bus_id": self.gpu.pci_bus_id if self.gpu else None,
            "cpus": format_cpulist(self.cpus) if self.cpus is not None else None,
            "cpu_source": self.cpu_source,
        }


def plan(
    n_workers: int | None = None,
    worker_gpus: str | list[int] | None = None,
    worker_cpu_affinity: str | list | None = None,
    *,
    environ: dict | None = None,
    allowed: list[int] | None = None,
    online: list[int] | None = None,
    gpus: list[Gpu] | None = None,
    topo: dict[int, str] | None = None,
    cpu_map: dict | None = None,
    nvidia_smi: str | None = None,
    sysfs: str = "/sys",
) -> list[Placement]:
    """One placement per worker.

    Parameters
    ----------
    n_workers : int, optional
        The number of workers. Default: one per GPU of ``worker_gpus``, or one per CPU list of ``worker_cpu_affinity``.
    worker_gpus : "all" or list of int, optional
        "all": one worker per GPU this process may use. A list gives each worker a GPU by its position among those
        GPUs (``[0, 1, 0, 1]``: two workers per GPU). None: no GPU of their own.
    worker_cpu_affinity : "gpu_socket" or list, optional
        "gpu_socket": each worker gets an equal share of whole cores near its GPU, shared with the other workers of
        that GPU's CPUs. A list gives each worker its CPUs (a CPU list such as "0-35", or a list of CPU numbers).
        Either way the CPUs are limited to those this process may use. None: unchanged.
    """
    environ = os.environ if environ is None else environ
    worker_gpus = _positions(worker_gpus)
    if worker_cpu_affinity is not None and not isinstance(worker_cpu_affinity, str):
        worker_cpu_affinity = list(worker_cpu_affinity)
    if worker_gpus is None and worker_cpu_affinity == "gpu_socket":
        raise ValueError("worker_cpu_affinity='gpu_socket' needs worker_gpus")
    if worker_cpu_affinity is not None:
        allowed = sorted(set(allowed_cpus() if allowed is None else allowed))
        online = online_cpus(sysfs) if online is None else online
    cpu_map = PROFILE_CPU_MAP.get() if cpu_map is None else cpu_map
    chosen: list[Gpu | None]
    if worker_gpus is None:
        if worker_cpu_affinity == "gpu_socket":
            raise ValueError("worker_cpu_affinity='gpu_socket' needs worker_gpus")
        explicit = (
            worker_cpu_affinity if isinstance(worker_cpu_affinity, list) else None
        )
        count = n_workers or (len(explicit) if explicit else None)
        if not count:
            raise ValueError(
                "give the number of workers (cores) or a CPU list per worker"
            )
        chosen = [None] * count
    else:
        visible = visible_gpus(environ, nvidia_smi, gpus)
        if not visible:
            raise ValueError(
                "worker_gpus: this process sees no GPU (nvidia-smi lists none, or CUDA_VISIBLE_DEVICES hides "
                "them all)"
            )
        if worker_gpus == "all":
            if n_workers not in (None, len(visible)):
                raise ValueError(
                    f"worker_gpus='all' gives one worker per GPU ({len(visible)}), not {n_workers}: pass a "
                    "list of GPU positions instead (repeats share a GPU)"
                )
            chosen = list(visible)
        elif isinstance(worker_gpus, list) and worker_gpus:
            bad = [i for i in worker_gpus if not 0 <= i < len(visible)]
            if bad:
                raise ValueError(
                    f"worker_gpus {bad}: this process sees {len(visible)} GPUs (positions 0-{len(visible) - 1})"
                )
            if n_workers not in (None, len(worker_gpus)):
                raise ValueError(
                    f"worker_gpus lists {len(worker_gpus)} workers, cores is {n_workers}"
                )
            chosen = [visible[i] for i in worker_gpus]
        else:
            raise ValueError(
                f"worker_gpus={worker_gpus!r}: 'all' or a non-empty list of GPU positions"
            )
    count = len(chosen)

    if worker_cpu_affinity is None:
        return [Placement(i, gpu, None) for i, gpu in enumerate(chosen)]
    if isinstance(worker_cpu_affinity, list):
        if len(worker_cpu_affinity) != count:
            raise ValueError(
                f"worker_cpu_affinity lists {len(worker_cpu_affinity)} CPU sets for {count} workers"
            )
        placements = []
        for i, (gpu, cpus) in enumerate(zip(chosen, worker_cpu_affinity, strict=True)):
            wanted = parse_cpulist(cpus)
            usable = sorted(set(wanted) & set(allowed))
            if not usable:
                raise ValueError(
                    f"worker {i}: none of its CPUs ({format_cpulist(wanted)}) is allowed here "
                    f"({format_cpulist(allowed)})"
                )
            if len(usable) < len(wanted):
                logger.info(
                    f"worker {i}: CPUs {format_cpulist(sorted(set(wanted) - set(allowed)))} are not allowed "
                    f"here; it runs on {format_cpulist(usable)}"
                )
            placements.append(Placement(i, gpu, usable, "explicit"))
        return placements
    if worker_cpu_affinity != "gpu_socket":
        raise ValueError(
            f"worker_cpu_affinity={worker_cpu_affinity!r}: 'gpu_socket' or a CPU list per worker"
        )

    topo = topo_cpu_affinity(nvidia_smi) if topo is None else topo
    near, sources = {}, {}
    for gpu in {g for g in chosen if g is not None}:
        cpus, source = gpu_cpus(gpu, online, topo, cpu_map, sysfs)
        near[gpu], sources[gpu] = cpus, source
        if source == "node" and cpu_sockets(sysfs) > 1:
            logger.info(
                f"GPU {gpu.index}: no CPU list narrower than the node's; its workers share the node's CPUs"
            )
        if source.startswith("sysfs") and topo.get(gpu.index):
            listed = set(parse_cpulist(topo[gpu.index])) & set(online)
            if listed != set(online) and listed != set(cpus):
                logger.info(
                    f"GPU {gpu.index}: {source} gives CPUs {format_cpulist(cpus)}, nvidia-smi topo -m "
                    f"{format_cpulist(listed)}; using {source}"
                )
    # Workers whose GPUs are near the same CPUs share those CPUs (limited to the allowed ones), core by core, in order.
    groups: dict[tuple[int, ...], list[int]] = {}
    for i, gpu in enumerate(chosen):
        groups.setdefault(tuple(near[gpu]), []).append(i)
    placements: list[Placement | None] = [None] * count
    for cpus, members in groups.items():
        usable = sorted(set(cpus) & set(allowed))
        if not usable:
            raise ValueError(
                f"none of the CPUs near GPU(s) {sorted({chosen[i].index for i in members})} "
                f"({format_cpulist(cpus)}) is allowed here ({format_cpulist(allowed)})"
            )
        for i, share in zip(
            members, split_cores(usable, len(members), sysfs), strict=True
        ):
            placements[i] = Placement(i, chosen[i], share, sources[chosen[i]])
    return placements  # type: ignore[return-value]


# ------------------------------------------------------------------ the cluster


class PlacedCluster(distributed.LocalCluster):
    """A LocalCluster whose i-th worker starts with the i-th environment (its GPU and CPU set) and the placement
    preload. It cannot scale beyond the planned workers."""

    def __init__(self, *args, worker_envs: list[dict[str, str]], **kwargs):
        self._worker_envs = [{k: str(v) for k, v in env.items()} for env in worker_envs]
        kwargs["n_workers"] = 0
        super().__init__(*args, **kwargs)
        options = self.new_spec["options"]
        preload = options.get("preload")
        argv = options.get("preload_argv")
        if (
            preload is None
        ):  # the Worker would read the Dask config only when no preload is given
            preload = dask.config.get("distributed.worker.preload") or []
            argv = dask.config.get("distributed.worker.preload-argv") or []
        preload = [preload] if isinstance(preload, str) else list(preload)
        if argv and isinstance(argv[0], str):  # one argv for every preload
            argv = [list(argv)] * len(preload)
        argv = list(argv or [[] for _ in preload])
        if PRELOAD not in preload:
            preload.append(PRELOAD)
            argv.append([])
        options["preload"], options["preload_argv"] = preload, argv

    def new_worker_spec(self):
        free = [i for i in range(len(self._worker_envs)) if i not in self.worker_spec]
        if not free:
            raise ValueError(
                f"this cluster places {len(self._worker_envs)} workers and cannot scale beyond them"
            )
        spec = copy.deepcopy(self.new_spec)
        spec["options"]["env"] = {
            **(spec["options"].get("env") or {}),
            **self._worker_envs[free[0]],
        }
        return {free[0]: spec}

    def start_planned(self) -> None:
        """Start every planned worker and wait for them, so that a worker that cannot start raises here (``scale``
        only queues the start, and its errors would stay in a background task)."""
        for _ in range(len(self._worker_envs) - len(self.worker_spec)):
            self.worker_spec.update(self.new_worker_spec())
        self.sync(self._correct_state)


# ------------------------------------------------------------------ in the worker


def apply_cpus(cpus: Iterable[int]) -> None:
    """Pin every thread of this process to ``cpus``; threads started later inherit it from their creator."""
    cpus = set(cpus)
    for tid in os.listdir("/proc/self/task"):
        try:
            os.sched_setaffinity(int(tid), cpus)
        except (ProcessLookupError, FileNotFoundError):
            pass  # the thread ended


def dask_setup(worker) -> None:
    """Worker preload: apply the worker's CPU set (``TOOLVIPER_WORKER_CPUS``) before it runs any task."""
    text = os.environ.get(WORKER_CPUS)
    if text:
        apply_cpus(parse_cpulist(text))


def thread_cpus() -> dict[int, str]:
    """The CPU list of every thread of this process."""
    out = {}
    for tid in os.listdir("/proc/self/task"):
        try:
            out[int(tid)] = format_cpulist(os.sched_getaffinity(int(tid)))
        except (ProcessLookupError, FileNotFoundError):
            pass
    return out


def cuda_pci_bus_ids() -> list[str] | None:
    """The PCI bus ids of the GPUs CUDA shows this process, through the driver API (no context is created); None
    without a usable NVIDIA driver."""
    try:
        cuda = ctypes.CDLL("libcuda.so.1")
    except OSError:
        return None
    if cuda.cuInit(0) != 0:
        return None
    count = ctypes.c_int()
    if cuda.cuDeviceGetCount(ctypes.byref(count)) != 0:
        return None
    buses = []
    for ordinal in range(count.value):
        device, text = ctypes.c_int(), ctypes.create_string_buffer(64)
        if (
            cuda.cuDeviceGet(ctypes.byref(device), ordinal) != 0
            or cuda.cuDeviceGetPCIBusId(text, 64, device) != 0
        ):
            return None
        buses.append(text.value.decode())
    return buses


def worker_report(env_names: Iterable[str] = (), dask_worker=None) -> dict[str, Any]:
    """What this worker runs with: pid, host, worker name, the GPUs CUDA shows it (only when it was given a GPU, so a
    CPU worker never initializes CUDA), the CPU list of every thread (only when it was given a CPU set, on Linux), and
    its placement variables. Run it with ``client.run``, which passes the worker as ``dask_worker``."""
    name = getattr(dask_worker, "name", None)
    names = list(REPORTED_ENV) + [n for n in env_names if n not in REPORTED_ENV]
    pinned = os.environ.get(WORKER_CPUS) and os.path.isdir("/proc/self/task")
    report = {
        "pid": os.getpid(),
        "host": socket.gethostname(),
        "name": name,
        "threads": thread_cpus() if pinned else {},
        "env": {n: os.environ[n] for n in names if n in os.environ},
        "planned_gpu_uuid": os.environ.get(WORKER_GPU_UUID),
        "planned_gpu_bus": os.environ.get(WORKER_GPU_BUS),
    }
    if os.environ.get(WORKER_GPU_BUS):
        report["cuda_pci_bus_ids"] = cuda_pci_bus_ids()
    return report


def problems(report: dict[str, Any]) -> list[str]:
    """How a worker's report differs from its placement: CUDA must show exactly its GPU, and every thread must run on
    its CPUs."""
    found = []
    who = (
        f"worker {report.get('name')} (pid {report.get('pid')} on {report.get('host')})"
    )
    bus = report.get("planned_gpu_bus")
    if bus:
        seen = report.get("cuda_pci_bus_ids")
        if seen is None:
            found.append(
                f"{who}: CUDA cannot be initialized (no NVIDIA driver?), so its GPU cannot be checked"
            )
        elif [pci_key(b) for b in seen] != [pci_key(bus)]:
            found.append(
                f"{who}: CUDA shows {seen or 'no GPU'}, not only its GPU {bus} (was CUDA initialized at "
                "import time, e.g. at a script's top level outside `if __name__ == '__main__':`?)"
            )
    planned = report.get("env", {}).get(WORKER_CPUS)
    if planned:
        cpus = set(parse_cpulist(planned))
        outside = {
            tid: mask
            for tid, mask in report.get("threads", {}).items()
            if not set(parse_cpulist(mask)) <= cpus
        }
        if outside:
            found.append(
                f"{who}: threads {sorted(outside)} run outside its CPUs {planned} "
                f"({', '.join(sorted(set(outside.values())))})"
            )
    return found


def check_workers(
    client: distributed.Client,
    placements: list[Placement],
    env_names: Iterable[str] = (),
) -> dict:
    """Every worker's report, checked against its placement; raises RuntimeError listing every mismatch. Returns
    {worker address: report with its planned placement}."""
    env_names = list(env_names)
    reports = client.run(worker_report, env_names, on_error="return")
    found, out = [], {}
    by_worker = {p.worker: p for p in placements}
    for address, report in reports.items():
        if isinstance(report, BaseException):
            found.append(
                f"worker {address}: the check failed: {type(report).__name__}: {report}"
            )
            continue
        planned = by_worker.get(report.get("name"))
        report["placement"] = planned.describe() if planned else None
        if planned is None:
            found.append(
                f"worker {address} ({report.get('name')!r}) is not one of the planned workers"
            )
        found += problems(report)
        out[address] = report
    missing = sorted(set(by_worker) - {r.get("name") for r in out.values()})
    if missing:
        found.append(f"planned workers {missing} did not report")
    if found:
        raise RuntimeError(
            "the workers do not run where they were placed:\n  " + "\n  ".join(found)
        )
    return out
