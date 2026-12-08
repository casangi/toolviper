"""Per-worker GPUs and CPU sets (toolviper.dask.placement and local_client's worker_gpus, worker_cpu_affinity and
worker_env). The planning tests use a fake sysfs tree and fake GPU lists; the cluster tests start small local
clusters. The GPU test runs only with TOOLVIPER_TEST_GPUS=1 on a node with NVIDIA GPUs."""

import os
import shutil

import distributed
import pytest

from toolviper.dask import placement
from toolviper.dask.client import local_client
from toolviper.dask.placement import Gpu

#: CPU placement and the thread checks need os.sched_getaffinity and /proc (Linux); macOS CI skips those tests
LINUX = hasattr(os, "sched_getaffinity") and os.path.isdir("/proc/self/task")
linux_only = pytest.mark.skipif(
    not LINUX, reason="CPU placement needs Linux (os.sched_getaffinity, /proc)"
)

# A TACC Horizon Grace-Blackwell node: 144 cores, GPUs 0-1 near cores 0-71, GPUs 2-3 near cores 72-143.
HORIZON_GPUS = [
    Gpu(i, f"GPU-{i}aaaaaaa-0000", f"0000000{9 if i < 2 else 1}:0{i + 1}:00.0")
    for i in range(4)
]
TOPO_DESKTOP = (
    "\t\x1b[4mGPU0\tCPU Affinity\tNUMA Affinity\tGPU NUMA ID\x1b[0m\n"
    "GPU0\t X \t0-23\t0\t\tN/A\n\nLegend:\n\n  X    = Self\n"
)
TOPO_HORIZON = (
    "\t\x1b[4mGPU0\tGPU1\tGPU2\tGPU3\tNIC0\tCPU Affinity\tNUMA Affinity\tGPU NUMA ID\x1b[0m\n"
    "GPU0\t X \tNV18\tNV18\tNV18\tSYS\t0-71\t0\t2\n"
    "GPU1\tNV18\t X \tNV18\tNV18\tSYS\t0-71\t0\t10\n"
    "GPU2\tNV18\tNV18\t X \tNV18\tSYS\t72-143\t1\t18\n"
    "GPU3\tNV18\tNV18\tNV18\t X \tSYS\t72-143\t1\t26\n"
    "NIC0\tSYS\tSYS\tSYS\tSYS\t X \n"
)


def fake_sysfs(root, n_cpus, smt=1, gpu_cpus=None, numa=None):
    """A sysfs tree: n_cpus online CPUs (``smt`` threads per core, siblings n_cpus/smt apart), each GPU's
    local_cpulist and numa_node, and the NUMA nodes' CPU lists."""
    cpu = root / "devices/system/cpu"
    cpu.mkdir(parents=True)
    (cpu / "online").write_text(f"0-{n_cpus - 1}\n")
    cores = n_cpus // smt
    for i in range(n_cpus):
        topo = cpu / f"cpu{i}/topology"
        topo.mkdir(parents=True)
        siblings = sorted({i % cores + k * cores for k in range(smt)})
        topo.joinpath("core_cpus_list").write_text(",".join(map(str, siblings)) + "\n")
    for bus, (cpus, node) in (gpu_cpus or {}).items():
        dev = root / "bus/pci/devices" / bus
        dev.mkdir(parents=True)
        if cpus is not None:
            (dev / "local_cpulist").write_text(cpus + "\n")
        (dev / "numa_node").write_text(f"{node}\n")
    for node, cpus in (numa or {}).items():
        d = root / f"devices/system/node/node{node}"
        d.mkdir(parents=True)
        (d / "cpulist").write_text(cpus + "\n")
    return str(root)


def horizon_sysfs(tmp_path, local=("0-71", "0-71", "72-143", "72-143")):
    return fake_sysfs(
        tmp_path,
        144,
        gpu_cpus={
            placement.sysfs_bus_id(g.pci_bus_id): (local[g.index], g.index // 2)
            for g in HORIZON_GPUS
        },
        numa={0: "0-71", 1: "72-143"},
    )


def test_cpu_lists_and_bus_ids():
    assert placement.parse_cpulist("0-3,8,10-11") == [0, 1, 2, 3, 8, 10, 11]
    assert placement.format_cpulist([11, 10, 8, 3, 2, 1, 0]) == "0-3,8,10-11"
    assert (
        placement.parse_cpulist([3, 1, 1]) == [1, 3]
        and placement.format_cpulist([]) == ""
    )
    assert (
        placement.pci_key("00000009:01:00.0")
        == placement.pci_key("0009:01:00.0")
        == (9, 1, 0, 0)
    )
    assert placement.sysfs_bus_id("00000000:06:00.0") == "0000:06:00.0"
    with pytest.raises(ValueError):
        placement.pci_key("GPU-1234")


def test_visible_gpus_follow_cuda_visible_devices():
    gpus = HORIZON_GPUS
    assert placement.visible_gpus({}, gpus=gpus) == gpus
    assert placement.visible_gpus({"CUDA_VISIBLE_DEVICES": "2,0"}, gpus=gpus) == [
        gpus[2],
        gpus[0],
    ]
    assert placement.visible_gpus(
        {"CUDA_VISIBLE_DEVICES": "GPU-3aaa,GPU-1aaaaaaa-0000"}, gpus=gpus
    ) == [gpus[3], gpus[1]]
    assert placement.visible_gpus({"CUDA_VISIBLE_DEVICES": "1,7,2"}, gpus=gpus) == [
        gpus[1]
    ]  # CUDA stops at 7
    assert placement.visible_gpus({"CUDA_VISIBLE_DEVICES": ""}, gpus=gpus) == []
    with pytest.raises(ValueError, match="MIG"):
        placement.visible_gpus({"CUDA_VISIBLE_DEVICES": "MIG-abc"}, gpus=gpus)


def test_topo_cpu_affinity_column():
    assert placement.parse_topo(TOPO_DESKTOP) == {0: "0-23"}
    assert placement.parse_topo(TOPO_HORIZON) == {
        0: "0-71",
        1: "0-71",
        2: "72-143",
        3: "72-143",
    }
    assert placement.parse_topo("no topology here") == {}


def test_the_cpus_near_a_gpu_come_from_the_first_narrower_source(tmp_path):
    online = list(range(144))
    gpu = HORIZON_GPUS[2]
    root = horizon_sysfs(tmp_path / "a")
    assert placement.gpu_cpus(gpu, online, sysfs=root) == (
        list(range(72, 144)),
        "sysfs local_cpulist",
    )
    # local_cpulist names the whole node (as on the desktop): the NUMA node, then nvidia-smi, then the profile
    root = horizon_sysfs(tmp_path / "b", local=("0-143",) * 4)
    assert placement.gpu_cpus(gpu, online, sysfs=root)[1] == "sysfs NUMA node 1"
    root = fake_sysfs(tmp_path / "c", 144)
    topo = placement.parse_topo(TOPO_HORIZON)
    assert placement.gpu_cpus(gpu, online, topo, sysfs=root) == (
        list(range(72, 144)),
        "nvidia-smi topo -m",
    )
    assert (
        placement.gpu_cpus(gpu, online, {}, {2: "72-143"}, sysfs=root)[1]
        == "cluster profile"
    )
    assert placement.gpu_cpus(gpu, online, {2: "0-143"}, sysfs=root) == (online, "node")


def test_gpu_socket_gives_each_worker_its_share_of_its_gpus_socket(tmp_path):
    root = horizon_sysfs(tmp_path)
    placements = placement.plan(
        None,
        "all",
        "gpu_socket",
        environ={},
        gpus=HORIZON_GPUS,
        topo={},
        sysfs=root,
        allowed=list(range(144)),
    )
    assert [placement.format_cpulist(p.cpus) for p in placements] == [
        "0-35",
        "36-71",
        "72-107",
        "108-143",
    ]
    assert [p.gpu.index for p in placements] == [0, 1, 2, 3]
    env = placements[2].env()
    assert (
        env["CUDA_VISIBLE_DEVICES"] == HORIZON_GPUS[2].uuid
        and env["CUDA_DEVICE_ORDER"] == "PCI_BUS_ID"
    )
    assert (
        env[placement.WORKER_CPUS] == "72-107"
        and env[placement.WORKER_GPU_BUS] == HORIZON_GPUS[2].pci_bus_id
    )
    # the job step's CPU set limits the shares; two workers per GPU split the GPU's share again
    allowed = [c for c in range(144) if c not in (0, 1, 2, 3)]
    placements = placement.plan(
        None,
        "all",
        "gpu_socket",
        environ={},
        gpus=HORIZON_GPUS,
        topo={},
        sysfs=root,
        allowed=allowed,
    )
    assert [placement.format_cpulist(p.cpus) for p in placements][:2] == [
        "4-37",
        "38-71",
    ]
    placements = placement.plan(
        None,
        [0, 0, 2, 2],
        "gpu_socket",
        environ={},
        gpus=HORIZON_GPUS,
        topo={},
        sysfs=root,
        allowed=list(range(144)),
    )
    assert [placement.format_cpulist(p.cpus) for p in placements] == [
        "0-35",
        "36-71",
        "72-107",
        "108-143",
    ]


def test_shares_keep_a_cores_hardware_threads_together(tmp_path):
    root = fake_sysfs(
        tmp_path, 24, smt=2
    )  # the desktop: 12 cores, CPU i and i+12 on one core
    gpus = [Gpu(0, "GPU-a0bb", "00000000:06:00.0")]
    placements = placement.plan(
        2,
        [0, 0],
        "gpu_socket",
        environ={},
        gpus=gpus,
        topo={0: "0-23"},
        sysfs=root,
        allowed=list(range(24)),
    )
    assert [placement.format_cpulist(p.cpus) for p in placements] == [
        "0-5,12-17",
        "6-11,18-23",
    ]
    assert {p.cpu_source for p in placements} == {"node"}


def test_plans_refuse_what_cannot_hold():
    gpus = HORIZON_GPUS
    with pytest.raises(ValueError, match="one worker per GPU"):
        placement.plan(2, "all", None, environ={}, gpus=gpus)
    with pytest.raises(ValueError, match="positions 0-3"):
        placement.plan(None, [0, 4], None, environ={}, gpus=gpus)
    with pytest.raises(ValueError, match="needs worker_gpus"):
        placement.plan(2, None, "gpu_socket", environ={})
    with pytest.raises(ValueError, match="sees no GPU"):
        placement.plan(
            None, "all", None, environ={"CUDA_VISIBLE_DEVICES": ""}, gpus=gpus
        )
    with pytest.raises(ValueError, match="2 CPU sets for 3 workers"):
        placement.plan(3, None, ["0", "1"], environ={}, allowed=[0, 1, 2])
    with pytest.raises(ValueError, match="none of its CPUs"):
        placement.plan(1, None, ["5"], environ={}, allowed=[0, 1])
    explicit = placement.plan(
        None, [1], ["0-3"], environ={}, gpus=gpus, allowed=[0, 1, 2]
    )
    assert (
        explicit[0].gpu == gpus[1]
        and explicit[0].cpus == [0, 1, 2]
        and explicit[0].cpu_source == "explicit"
    )


def test_problems_compare_a_report_with_its_placement():
    report = {
        "name": 0,
        "pid": 1,
        "host": "h",
        "planned_gpu_bus": "00000009:01:00.0",
        "cuda_pci_bus_ids": ["0009:01:00.0"],
        "env": {placement.WORKER_CPUS: "0-35"},
        "threads": {1: "0-35", 2: "0-3"},
    }
    assert placement.problems(report) == []
    assert (
        "CUDA shows"
        in placement.problems(
            {**report, "cuda_pci_bus_ids": ["0009:01:00.0", "0009:02:00.0"]}
        )[0]
    )
    assert (
        "cannot be initialized"
        in placement.problems({**report, "cuda_pci_bus_ids": None})[0]
    )
    assert (
        "initialized at import time"
        in placement.problems(
            {**report, "cuda_pci_bus_ids": ["0009:01:00.0", "0009:02:00.0"]}
        )[0]
    )
    assert (
        "threads [2]"
        in placement.problems({**report, "threads": {1: "0-35", 2: "0-71"}})[0]
    )


def _two_cpus():
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 2:
        pytest.skip("needs two CPUs")
    return cpus[:2]


@linux_only
def test_local_client_pins_every_worker_thread_and_sets_worker_env():
    first, second = _two_cpus()
    client = local_client(
        cores=2,
        memory_limit="1GB",
        dashboard_address=None,
        worker_cpu_affinity=[str(first), [second]],
        worker_env={"TOOLVIPER_TEST_VALUE": 7},
    )
    try:
        reports = client.worker_placement
        threads = client.run(placement.thread_cpus)
        values = client.run(lambda: os.environ.get("TOOLVIPER_TEST_VALUE"))
        # a task's thread (started after the preload) inherits the worker's CPU set
        task_cpus = client.gather(
            client.map(lambda i: sorted(os.sched_getaffinity(0)), range(4), pure=False)
        )
    finally:
        client.shutdown()
    assert sorted(r["placement"]["cpus"] for r in reports.values()) == sorted(
        [str(first), str(second)]
    )
    assert set(values.values()) == {"7"}
    for address, masks in threads.items():
        planned = reports[address]["placement"]["cpus"]
        assert set(masks.values()) == {planned}, (address, masks)
    assert all(len(cpus) == 1 and cpus[0] in (first, second) for cpus in task_cpus)


def test_local_client_refuses_placements_it_cannot_honour(monkeypatch):
    with pytest.raises(ValueError, match="OMP_PLACES"):
        local_client(
            cores=1,
            dashboard_address=None,
            worker_cpu_affinity=["0"],
            worker_env={"OMP_PLACES": "cores"},
        )
    monkeypatch.setenv("OMP_PROC_BIND", "true")
    with pytest.raises(ValueError, match="OMP_PROC_BIND"):
        local_client(cores=1, dashboard_address=None, worker_cpu_affinity=["0"])
    with pytest.raises(ValueError, match="TOOLVIPER_WORKER_CPUS"):
        local_client(
            cores=1, dashboard_address=None, worker_env={"TOOLVIPER_WORKER_CPUS": "0"}
        )
    with pytest.raises(ValueError, match="worker_gpus sets"):
        local_client(
            dashboard_address=None,
            worker_gpus="all",
            worker_env={"CUDA_VISIBLE_DEVICES": "0"},
        )
    with (
        distributed.LocalCluster(
            n_workers=1, threads_per_worker=1, dashboard_address=None
        ) as cluster,
        distributed.Client(cluster),
    ):
        with pytest.raises(ValueError, match="already running"):
            local_client(cores=1, dashboard_address=None, worker_env={"A": "1"})


@linux_only
def test_the_cluster_cannot_scale_beyond_its_placements():
    first, _ = _two_cpus()
    cluster = placement.PlacedCluster(
        worker_envs=[{placement.WORKER_CPUS: str(first)}],
        threads_per_worker=1,
        processes=True,
        memory_limit="1GB",
        dashboard_address=None,
    )
    try:
        cluster.scale(1)
        assert placement.PRELOAD in cluster.new_spec["options"]["preload"]
        with pytest.raises(ValueError, match="cannot scale beyond"):
            cluster.new_worker_spec()
    finally:
        cluster.close()


@linux_only
@pytest.mark.skipif(
    os.environ.get("TOOLVIPER_TEST_GPUS") != "1" or not shutil.which("nvidia-smi"),
    reason="set TOOLVIPER_TEST_GPUS=1 on a node with NVIDIA GPUs",
)
def test_each_worker_sees_only_its_gpu():
    client = local_client(
        memory_limit="2GB",
        dashboard_address=None,
        worker_gpus="all",
        worker_cpu_affinity="gpu_socket",
    )
    try:
        reports = client.worker_placement
    finally:
        client.shutdown()
    gpus = placement.visible_gpus()
    assert len(reports) == len(gpus)
    for report in reports.values():
        assert [placement.pci_key(b) for b in report["cuda_pci_bus_ids"]] == [
            placement.pci_key(report["planned_gpu_bus"])
        ]
        assert report["env"]["CUDA_VISIBLE_DEVICES"] == report["planned_gpu_uuid"]


def test_inputs_are_normalized_and_cpu_placement_is_linux_only(monkeypatch):
    np = pytest.importorskip("numpy")
    gpus = HORIZON_GPUS
    assert [
        p.gpu for p in placement.plan(None, (2, 0), None, environ={}, gpus=gpus)
    ] == [gpus[2], gpus[0]]
    assert (
        len(placement.plan(None, list(np.arange(2)), None, environ={}, gpus=gpus)) == 2
    )
    with pytest.raises(ValueError, match="integers"):
        placement.plan(None, [True], None, environ={}, gpus=gpus)
    explicit = placement.plan(None, None, ("0", "1"), environ={}, allowed=[0, 1])
    assert [p.cpus for p in explicit] == [[0], [1]]
    monkeypatch.delattr(placement.os, "sched_getaffinity", raising=False)
    with pytest.raises(ValueError, match="needs Linux"):
        placement.plan(None, None, ["0"], environ={})
    assert (
        len(placement.plan(None, "all", None, environ={}, gpus=gpus)) == 4
    )  # no CPU placement: fine anywhere


def test_worker_env_must_not_undo_the_placement():
    check = placement.check_worker_env
    assert check({"A": 1}, "all", "gpu_socket", environ={}) == {"A": "1"}
    with pytest.raises(ValueError, match="carry the placement"):
        check({"TOOLVIPER_WORKER_CPUS": "0"}, None, None, environ={})
    with pytest.raises(ValueError, match="worker_gpus sets"):
        check({"CUDA_DEVICE_ORDER": "FASTEST_FIRST"}, "all", None, environ={})
    for name in ("OMP_PLACES", "GOMP_CPU_AFFINITY", "KMP_AFFINITY"):
        with pytest.raises(ValueError, match=name):
            check({}, None, ["0"], environ={name: "1"})
        assert check({name: ""}, None, ["0"], environ={name: "1"}) == {
            name: ""
        }  # an empty value unsets it
    for name, value in (
        ("OMP_PROC_BIND", "false"),
        ("KMP_AFFINITY", "disabled"),
        ("KMP_AFFINITY", "verbose,none"),
    ):
        assert (
            check({}, None, ["0"], environ={name: value}) == {}
        )  # values that turn binding off are fine
    assert placement.start_environment(
        {"OMP_NUM_THREADS": "3", "GOMP_CPU_AFFINITY": "", "A": "1"}
    ) == ({"OMP_NUM_THREADS": "3"}, ["GOMP_CPU_AFFINITY"])


def test_a_report_without_a_cpu_placement_reads_no_threads(monkeypatch):
    monkeypatch.delenv(placement.WORKER_CPUS, raising=False)
    report = placement.worker_report()
    assert report["threads"] == {} and placement.problems(report) == []


def test_a_placed_worker_that_cannot_start_raises():
    """A worker whose Nanny cannot start (here: a memory limit Dask cannot read) raises at once; queued with
    scale(), the error stayed in a background task and local_client waited forever."""
    with pytest.raises(Exception, match="per worker|byte unit"):
        local_client(
            cores=1,
            memory_limit="8GB per worker",
            dashboard_address=None,
            worker_env={"A": "1"},
        )


@linux_only
def test_load_time_variables_reach_the_worker_before_it_starts(monkeypatch):
    """Thread counts and MALLOC_* are read when libraries load, before the Nanny's per-worker environment reaches
    the worker: they are in the environment the worker process started with (/proc/self/environ), over a value this
    process had (TACC presets OMP_NUM_THREADS=1), and this process gets its own values back; other worker_env
    variables arrive later (os.environ only). An OpenMP placement variable given empty is not inherited."""
    monkeypatch.setenv("OPENBLAS_NUM_THREADS", "24")
    monkeypatch.delenv("MALLOC_ARENA_MAX", raising=False)
    monkeypatch.setenv("GOMP_CPU_AFFINITY", "0-3")
    client = local_client(
        cores=1,
        memory_limit="1GB",
        dashboard_address=None,
        worker_env={
            "OPENBLAS_NUM_THREADS": "3",
            "MALLOC_ARENA_MAX": "2",
            "TOOLVIPER_TEST_LATE": "1",
            "GOMP_CPU_AFFINITY": "",
        },
    )
    assert (
        os.environ["OPENBLAS_NUM_THREADS"] == "24"
        and "MALLOC_ARENA_MAX" not in os.environ
    )
    assert os.environ["GOMP_CPU_AFFINITY"] == "0-3"

    def at_start():
        with open("/proc/self/environ", "rb") as f:
            start = dict(
                item.split(b"=", 1) for item in f.read().split(b"\0") if b"=" in item
            )
        return {
            k: start.get(k.encode(), b"").decode()
            for k in (
                "OPENBLAS_NUM_THREADS",
                "MALLOC_ARENA_MAX",
                "TOOLVIPER_TEST_LATE",
                "GOMP_CPU_AFFINITY",
            )
        }, os.environ["TOOLVIPER_TEST_LATE"]

    try:
        ((started, late),) = client.run(at_start).values()
    finally:
        client.shutdown()
    assert started["OPENBLAS_NUM_THREADS"] == "3" and started["MALLOC_ARENA_MAX"] == "2"
    assert started["TOOLVIPER_TEST_LATE"] == "" and late == "1"
    assert started["GOMP_CPU_AFFINITY"] == ""
