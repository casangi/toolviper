"""toolviper.dask.hpc without Slurm or GPUs: the parsers (with real TACC output), limit checks, job-script rules,
submission and waiting against a fake Slurm, interface choice, dry runs of every tacc_client mode, and a driver with
a real node_worker on this machine (scheduler file, TLS, worker names, CPU placement)."""

import ast
import json
import os
import pathlib
import signal
import stat
import subprocess
import sys

import dask.utils
import pytest

from toolviper.dask import placement
from toolviper.dask.hpc import limits, network, node_worker, profiles, slurm, tacc

# TACC Vista's qlimits (recorded in RADPS, tacc_vista_benchmarks_astroviper)
QLIMITS_VISTA = """\
Current queue/partition limits on TACC's vista system:

Name             MinNode  MaxNode     MaxWall  MaxNodePU  MaxJobsPU   MaxSubmit
gg                     1       32  2-00:00:00        128         20          40
gh                     1       64  2-00:00:00        192         20          40
gh-dev                 1        8    02:00:00          8          1           3

----------------------------------------Description----------------------------
Name:      Name of the queue/partition
MinNode:   Minimum number of nodes allowed for each job
"""
SCONTROL = ("PartitionName=gpu-dev AllowGroups=ALL AllowAccounts=ALL AllowQos=ALL QoS=gpu-dev DefaultTime=00:30:00 "
            "MaxNodes=8 MaxTime=02:00:00 MinNodes=1 Nodes=c[001-008] State=UP TotalNodes=8\n"
            "PartitionName=gpu QoS=N/A MaxNodes=64 MaxTime=2-00:00:00 MinNodes=1 State=UP\n")
SACCTMGR = "gpu-dev|1|3|node=8\nnormal|||\n"
BANNER = "-" * 60 + "\nWelcome to the Horizon Supercomputer\n" + "-" * 60 + "\nNo reservation for this job\n"


class FakeSlurm:
    """A stand-in for subprocess.run: command name -> list of (returncode, stdout, stderr), the last one repeating."""

    def __init__(self, replies):
        self.replies = {k: list(v) for k, v in replies.items()}
        self.calls = []

    def __call__(self, command, **kwargs):
        self.calls.append(list(command))
        queue = self.replies.get(command[0])
        if not queue:
            return subprocess.CompletedProcess(command, 127, "", f"{command[0]}: command not found")
        reply = queue.pop(0) if len(queue) > 1 else queue[0]
        return subprocess.CompletedProcess(command, *reply)


# ------------------------------------------------------------------ profiles and limits


def test_systems_are_detected_by_cluster_name_or_host():
    assert profiles.detect_system({"SLURM_CLUSTER_NAME": "horizon"}).name == "horizon"
    assert profiles.detect_system({}, "login1.vista.tacc.utexas.edu").name == "vista"
    assert profiles.detect_system({}, "c309-005.ls6.tacc.utexas.edu").name == "lonestar6"
    assert profiles.detect_system({}, "desktop.example.org") is None
    with pytest.raises(ValueError, match="pass system="):
        profiles.get_system(None, {}, "desktop.example.org")
    with pytest.raises(ValueError, match="no queue"):
        profiles.SYSTEMS["horizon"].queue("normal")
    gpu = profiles.SYSTEMS["horizon"].queue("gpu")
    assert (gpu.cores, gpu.gpus, gpu.gpu_cpu_map[2]) == (144, 4, "72-143")


def test_slurm_times():
    assert limits.slurm_seconds("2-00:00:00") == 172800
    assert limits.slurm_seconds("48:00:00") == 172800 and limits.slurm_seconds("02:00:00") == 7200
    assert limits.slurm_seconds("30:00") == 1800 and limits.slurm_seconds("45") == 2700
    assert limits.slurm_seconds("UNLIMITED") is None and limits.slurm_seconds("") is None
    assert limits.format_seconds(172800) == "2-00:00:00" and limits.format_seconds(5400) == "01:30:00"


def test_qlimits_scontrol_and_sacctmgr_are_parsed():
    q = limits.parse_qlimits(QLIMITS_VISTA)
    assert sorted(q) == ["gg", "gh", "gh-dev"]
    assert q["gh-dev"] == {"min_nodes": 1, "max_nodes": 8, "max_wall_s": 7200.0, "max_nodes_per_user": 8,
                           "max_jobs_per_user": 1, "max_submit": 3}
    assert limits.parse_qlimits("qlimits: command not found") == {}
    s = limits.parse_scontrol_partitions(SCONTROL)
    assert s["gpu-dev"] == {"min_nodes": 1, "max_nodes": 8, "max_wall_s": 7200.0, "qos": "gpu-dev"}
    assert s["gpu"]["max_wall_s"] == 172800.0
    a = limits.parse_sacctmgr_qos(SACCTMGR)
    assert a["gpu-dev"] == {"max_jobs_per_user": 1, "max_submit": 3, "max_nodes_per_user": 8}
    assert a["normal"] == {"max_jobs_per_user": None, "max_submit": None, "max_nodes_per_user": None}


def test_each_limit_comes_from_the_first_source_that_has_it():
    horizon = profiles.SYSTEMS["horizon"]
    # Horizon on 2026-12-07: no qlimits; Slurm gives the partition and its QoS
    run = FakeSlurm({"scontrol": [(0, SCONTROL, "")], "sacctmgr": [(0, SACCTMGR, "")]})
    found = limits.queue_limits("gpu-dev", horizon, run)
    assert (found.max_nodes, found.max_jobs_per_user, found.max_submit) == (8, 1, 3)
    assert found.sources["max_nodes"] == "scontrol" and found.sources["max_jobs_per_user"].startswith("sacctmgr")
    # nothing but the profile: its values, marked as possibly stale
    found = limits.queue_limits("gpu", horizon, FakeSlurm({}))
    assert found.max_nodes == 64 and "may be stale" in found.sources["max_nodes"] and found.max_jobs_per_user is None
    # qlimits wins where it answers
    run = FakeSlurm({"qlimits": [(0, QLIMITS_VISTA, "")], "scontrol": [(0, "PartitionName=gg MaxNodes=99\n", "")]})
    found = limits.queue_limits("gg", profiles.SYSTEMS["vista"], run)
    assert found.max_nodes == 32 and found.sources["max_nodes"] == "qlimits"


def test_the_checks_at_their_boundaries():
    q = limits.QueueLimits("gh", 1, 64, 172800.0, 192, 20, 40, sources={f: "qlimits" for f in limits.FIELDS})
    idle = limits.Usage()
    assert limits.check(q, idle, 64, 1, 172800.0) == []
    assert "at most 64 nodes" in limits.check(q, idle, 65, 1)[0]
    assert "wall time" in limits.check(q, idle, 2, 1, 172801.0)[0]
    busy = limits.Usage(running_jobs=19, pending_jobs=20, running_nodes=190)
    assert limits.check(q, busy, 1, 1) == []  # 20 running, 40 queued, 191 nodes: just within
    found = limits.check(q, busy, 2, 2)
    assert any("20 jobs run at once" in f for f in found) and any("40 jobs may be queued" in f for f in found)
    assert any("192 nodes" in f for f in found)
    # a chain of jobs: one runs at a time, all are queued
    assert limits.check(q, limits.Usage(), 1, 1, n_queued=41)[0].startswith("gh: at most 40 jobs may be queued")
    unknown = limits.QueueLimits("gpu", max_nodes=64, sources={"max_nodes": "profile"})
    assert "unknown" in limits.check(unknown, idle, 1, 5, max_jobs_if_unknown=4)[0]
    assert limits.check(unknown, idle, 1, 4, max_jobs_if_unknown=4) == []
    text = limits.report(q, limits.Usage(known=False), 2, 1, 7200.0)
    assert "max_jobs_per_user: 20  [qlimits]" in text and "unknown (no squeue)" in text


def test_queue_usage_counts_running_and_pending_jobs():
    run = FakeSlurm({"squeue": [(0, "RUNNING 4\nPENDING 2\nCOMPLETING 1\nPENDING 8\n", "")]})
    usage = limits.queue_usage("gpu", "me", run)
    assert (usage.running_jobs, usage.pending_jobs, usage.running_nodes) == (2, 2, 5)
    assert run.calls[0] == ["squeue", "-h", "-u", "me", "-p", "gpu", "-o", "%T %D"]
    assert not limits.queue_usage("gpu", "me", FakeSlurm({})).known


# ------------------------------------------------------------------ job scripts, submission, waiting


def test_headers_follow_taccs_rules(tmp_path, monkeypatch):
    out = str(tmp_path / "logs" / "job-%j.out")
    lines = slurm.header(job_name="dask", queue="gpu", nodes=3, walltime="02:00:00", output=out, cpus_per_task=144)
    assert lines[:3] == ["#SBATCH -J dask", "#SBATCH -N 3", "#SBATCH --ntasks-per-node=1"]
    assert "#SBATCH -p gpu" in lines and "#SBATCH -t 02:00:00" in lines and f"#SBATCH -o {out}" in lines
    assert not any("-A" in line or "--mem" in line for line in lines) and (tmp_path / "logs").is_dir()
    assert "#SBATCH -A proj" in slurm.header(job_name="d", queue="q", nodes=1, walltime="1:00", output=out, account="proj")
    for option, message in (("--mem=0", "reject"), ("--gres=gpu:4", "reject"), ("--export=NONE", "reject"),
                            ("--gpus-per-task=1", "reject"), ("--nodelist=c001", "approval"),
                            ("--exclude=c002", "approval"), ("--comment=$HOME", "environment variables")):
        with pytest.raises(ValueError, match=message):
            slurm.header(job_name="d", queue="q", nodes=1, walltime="1:00", output=out, extra=[option])
    slurm.header(job_name="d", queue="q", nodes=1, walltime="1:00", output=out, extra=["-x c002"],
                 allow_node_selection=True)
    monkeypatch.delenv("NOT_SET_HERE", raising=False)
    with pytest.raises(ValueError, match="not set"):
        slurm.expand_path("$NOT_SET_HERE/x")
    monkeypatch.setenv("SCRATCH", str(tmp_path))
    assert slurm.expand_path("$SCRATCH/a") == str(tmp_path / "a")


def test_launch_and_warmup_lines():
    line = slurm.srun_line(3, 144, "/w/node.sh", output="/logs/%x-%j-node%n.out")
    assert line.startswith("srun --nodes=3 --ntasks-per-node=1 --cpus-per-task=144 --cpu-bind=none --kill-on-bad-exit=1")
    assert "--output=/logs/%x-%j-node%n.out /w/node.sh" in line
    assert slurm.warmup_line("/py", [], 3) == ""
    assert "import astroviper" in slurm.warmup_line("/py", ["astroviper"], 3)


def test_job_ids_survive_taccs_banner():
    assert slurm.parse_job_id(BANNER + "1234567\n") == "1234567"
    assert slurm.parse_job_id("1234567;horizon\n") == "1234567"
    assert slurm.parse_job_id(BANNER) is None
    run = FakeSlurm({"sbatch": [(0, BANNER + "42\n", "")]})
    assert slurm.submit("/job.sbatch", ["--dependency=afterany:41"], run) == "42"
    assert run.calls[0] == ["sbatch", "--parsable", "--dependency=afterany:41", "/job.sbatch"]
    rejected = FakeSlurm({"sbatch": [(1, "", "sbatch: error: Memory specification can not be satisfied")]})
    with pytest.raises(RuntimeError, match="Memory specification"):
        slurm.submit("/job.sbatch", run=rejected)


def test_the_wait_survives_an_overloaded_controller():
    run = FakeSlurm({
        "squeue": [(1, "", "slurm_load_jobs error: Socket timed out"), (0, "RUNNING\n", ""), (0, "", ""), (0, "", ""),
                   (0, "", ""), (0, "", ""), (1, "", "slurm_load_jobs error: Invalid job id specified")],
        "sacct": [(0, "RUNNING\n", ""), (0, "COMPLETED\n", "")],
    })
    assert slurm.wait_for_job("7", poll_interval=0, run=run, sleep=lambda s: None) == "COMPLETED"
    squeue_calls = [c for c in run.calls if c[0] == "squeue"]
    assert len(squeue_calls) == 6  # an error, running, absent but alive in sacct, then three absent reads
    # a job id the controller has purged reads as absent
    purged = FakeSlurm({"squeue": [(1, "", "slurm_load_jobs error: Invalid job id specified")],
                        "sacct": [(0, "FAILED\n", "")]})
    assert slurm.wait_for_job("8", poll_interval=0, run=purged, sleep=lambda s: None) == "FAILED"
    assert len([c for c in purged.calls if c[0] == "squeue"]) == 3


def test_signals_cancel_a_login_hosted_job(monkeypatch):
    cancelled = []
    monkeypatch.setattr(slurm, "cancel", lambda job_id, run=None: cancelled.append(job_id))
    before = signal.getsignal(signal.SIGTERM)
    guard = slurm.CancelOnSignal("99", cleanup=lambda: cancelled.append("cleanup")).install()
    with pytest.raises(SystemExit):
        guard._handle(signal.SIGTERM, None)
    assert cancelled == ["99", "cleanup"] and signal.getsignal(signal.SIGTERM) is before


# ------------------------------------------------------------------ interfaces and node workers

INTERFACES = {
    "lo": {"type": "772", "ipv4": [("127.0.0.1", "255.0.0.0")]},
    "eno1": {"type": "1", "ipv4": [("129.114.1.5", "255.255.255.0")]},
    "ib0": {"type": "32", "ipv4": [("10.4.1.20", "255.255.0.0")]},
    "ib1": {"type": "32", "ipv4": [("10.5.1.20", "255.255.0.0")]},
}


def test_interfaces_follow_the_schedulers_subnet():
    assert network.scheduler_interface(INTERFACES) == "ib0"
    assert network.worker_interface("tls://10.5.7.7:8786", INTERFACES) == "ib1"
    assert network.worker_interface("tcp://129.114.1.9:8786", INTERFACES) == "eno1"
    with pytest.raises(RuntimeError, match="ib0 .InfiniBand: 10.4.1.20"):
        network.worker_interface("tcp://192.168.0.1:1", INTERFACES)
    with pytest.raises(RuntimeError, match="no InfiniBand"):
        network.scheduler_interface({"eno1": INTERFACES["eno1"]})


def test_node_worker_arguments_names_and_environment():
    args = node_worker.parse_args(["tcp://10.4.1.1:8786", "--name", "SLURMCluster-3", "--names", "jobqueue",
                                   "--nworkers", "4", "--memory-limit", "200GB", "--numeric-threads", "36",
                                   "--env", "A=1", "--viper-local-dir", "/tmp/viper", "--nanny"])
    assert node_worker.worker_names(args, 4, 1) == [f"SLURMCluster-3-{j}" for j in (4, 5, 6, 7)]
    args.names = "node"
    assert node_worker.worker_names(args, 2, 3) == ["SLURMCluster-3-3-0", "SLURMCluster-3-3-1"]
    env = node_worker.worker_envs(args, [placement.Placement(0, None, [0, 1])])[0]
    assert env["OMP_NUM_THREADS"] == "36" and env["A"] == "1" and env["VIPER_LOCAL_DIR"] == "/tmp/viper"
    assert env[placement.WORKER_CPUS] == "0-1"
    offset = node_worker.parse_args(["--scheduler-file", "/f", "--memory-limit", "1GB", "--node-offset", "1"])
    assert node_worker.node_index(offset, {"SLURM_NODEID": "3"}) == 2
    for bad in (["--memory-limit", "auto", "tcp://a:1"], ["--memory-limit", "1GB", "--no-nanny", "tcp://a:1"],
                ["--memory-limit", "1GB"]):
        with pytest.raises(SystemExit):
            node_worker.parse_args(bad)


# ------------------------------------------------------------------ tacc_client


@pytest.fixture
def login_node(monkeypatch, tmp_path):
    for name in ("SLURM_JOB_ID", tacc.ROLE, tacc.RUN_DIR):
        monkeypatch.delenv(name, raising=False)
    return str(tmp_path / "runs")


def _mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


def test_dedicated_dry_run(login_node):
    out = tacc.tacc_client(2, "gpu", "02:00:00", system="horizon", log_dir=login_node, dry_run=True,
                           check_queue_limits="warn")
    (path, text), = out["scripts"].items()
    assert "#SBATCH -N 3" in text and "#SBATCH --ntasks-per-node=1" in text and "--mem" not in text
    assert "srun --nodes=3 --ntasks-per-node=1 --cpus-per-task=144" in text and "unset PYTHONPATH" in text
    wrapper = pathlib.Path(out["run_dir"], "node-0.sh").read_text()
    assert f"export {tacc.ROLE}=driver" in wrapper and "toolviper.dask.hpc.node_worker" in wrapper
    per_worker = dask.utils.format_bytes(dask.utils.parse_bytes("860GB") // 4).replace(" ", "")  # 90 % of 956 GB
    for option in ("--gpus all", "--cpu-affinity gpu_socket", "--nworkers 4", "--numeric-threads 36",
                   "--node-offset 1", "--tls-ca-file", f"--memory-limit {per_worker}"):
        assert option in wrapper, option
    assert _mode(out["run_dir"]) == 0o700 and _mode(os.path.join(out["run_dir"], "tls", "key.pem")) == 0o600
    assert "max_nodes: 64" in out["limits"]


def test_login_and_per_node_dry_runs(login_node):
    out = tacc.tacc_client(2, "gpu", "01:00:00", system="horizon", scheduler="login", log_dir=login_node, dry_run=True,
                           check_queue_limits="off", security=False)
    (path, text), = out["scripts"].items()
    assert "#SBATCH -N 2" in text and "--scheduler-file" in text and "--tls-ca-file" not in text
    out = tacc.tacc_client(4, "gpu", "01:00:00", system="horizon", jobs="per_node", nodes_per_job=2, log_dir=login_node,
                           dry_run=True, check_queue_limits="off")
    text = out["scripts"]["per job"]
    assert "#SBATCH -N 2" in text and "--ntasks-per-node=1" in text
    assert "#SBATCH --mem" not in text and "#SBATCH -n 1" not in text
    assert "srun --nodes=2" in text and "-m toolviper.dask.hpc.node_worker" in text and "--names jobqueue" in text
    assert "--tls-ca-file" in text and "--protocol tls://" in text


def test_cpu_queues_drop_the_gpu_placement(login_node):
    out = tacc.tacc_client(1, "skx", "01:00:00", system="stampede3", log_dir=login_node, dry_run=True,
                           check_queue_limits="off", security=False)
    wrapper = pathlib.Path(out["run_dir"], "node-0.sh").read_text()
    assert "--gpus none" in wrapper and "--cpu-affinity none" in wrapper and "--nworkers 1" in wrapper


def test_modes_that_cannot_work_here_are_refused(login_node, monkeypatch):
    with pytest.raises(ValueError, match="allow_login_node"):
        tacc.tacc_client(2, "gpu", "01:00:00", system="horizon", scheduler="login", log_dir=login_node)
    with pytest.raises(ValueError, match="nodes_per_job applies"):
        tacc.tacc_client(2, "gpu", "01:00:00", system="horizon", nodes_per_job=2, log_dir=login_node)
    with pytest.raises(Exception):
        tacc.tacc_client(2, "gpu", "01:00:00", system="horizon", jobs="many", log_dir=login_node)
    monkeypatch.setenv("SLURM_JOB_ID", "123")
    with pytest.raises(RuntimeError, match="inside a job"):
        tacc.tacc_client(2, "gpu", "01:00:00", system="horizon", log_dir=login_node)


def test_inside_a_one_node_job_it_is_a_local_cluster(login_node, monkeypatch):
    monkeypatch.setenv("SLURM_JOB_ID", "123")
    client = tacc.tacc_client(1, "skx", "01:00:00", system="stampede3", memory_per_node="2GB", log_dir=login_node,
                              workers_per_node=2)
    try:
        assert len(client.scheduler_info()["workers"]) == 2
    finally:
        client.shutdown()


def test_a_driver_and_a_node_worker_over_tls(login_node, monkeypatch, tmp_path):
    """Node 0's driver and one worker node, both on this machine: the worker waits for the scheduler file, connects
    over TLS with the run's certificate, names its workers <name>-<node>-<i> and pins them to their CPUs."""
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 2:
        pytest.skip("needs two CPUs")
    settings = tacc.resolve({**{name: None for name in tacc._ARGUMENTS}, "number_of_nodes": 1, "queue": "skx",
                             "walltime": "00:30:00", "system": "stampede3", "jobs": "single",
                             "scheduler": "dedicated_node", "nodes_per_job": 1, "workers_per_node": 2,
                             "memory_per_node": "2GB", "worker_cpu_affinity": [str(cpus[0]), str(cpus[1])],
                             "worker_gpus": None, "dask_local_dir": str(tmp_path / "dask"), "log_dir": login_node,
                             "security": True, "death_timeout": 60, "worker_start_timeout": 60, "poll_interval": 1,
                             "check_queue_limits": "off", "dry_run": False, "xalt_libcrypto_fix": False,
                             "worker_interface": "lo"})
    run_dir = tacc.new_run_dir(settings, "test")
    tls = tacc.write_tls(run_dir)
    command = tacc.node_worker_command(settings, scheduler_file=os.path.join(run_dir, "scheduler-0.json"), name="tacc0",
                                       node_offset=1, tls=tls)
    worker = subprocess.Popen(command, env={**os.environ, "SLURM_NODEID": "1"}, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True)
    monkeypatch.setenv(tacc.ROLE, "driver")
    monkeypatch.setenv(tacc.RUN_DIR, run_dir)
    try:
        client = tacc.tacc_client(1, "skx", "00:30:00", system="stampede3", workers_per_node=2, memory_per_node="2GB",
                                  worker_gpus=None, worker_cpu_affinity=[str(cpus[0]), str(cpus[1])],
                                  scheduler_interface="lo", worker_interface="lo", log_dir=login_node,
                                  worker_start_timeout=60, dask_local_dir=str(tmp_path / "dask"))
        try:
            assert client.scheduler.address.startswith("tls://")
            names = sorted(r["name"] for r in client.worker_placement.values())
            assert names == ["tacc0-0-0", "tacc0-0-1"]
            assert sorted(r["env"][placement.WORKER_CPUS] for r in client.worker_placement.values()) == [
                str(cpus[0]), str(cpus[1])]
            assert client.submit(lambda x: x + 1, 1).result() == 2
        finally:
            client.shutdown()
        assert worker.wait(timeout=60) == 0
    finally:
        if worker.poll() is None:
            worker.kill()
        output = worker.communicate()[0]
    assert "node 0" in output and "tacc0-0-1" in output


# ------------------------------------------------------------------ every validated function has its schema


def test_every_validated_function_has_a_schema():
    root = pathlib.Path(tacc.__file__).resolve().parents[2]  # .../toolviper
    checked = 0
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, ast.FunctionDef):
                continue
            if not any(isinstance(d, ast.Call) and getattr(d.func, "attr", None) == "validate" for d in node.decorator_list):
                continue
            schema_file = root / "config" / f"{path.stem}.param.json"
            assert schema_file.exists(), f"{path.name}: no {schema_file.name}"
            schema = json.loads(schema_file.read_text())
            assert node.name in schema, f"{schema_file.name} has no schema for {node.name}"
            params = [a.arg for a in node.args.args + node.args.kwonlyargs if a.arg != "self"]
            missing = [p for p in params if p not in schema[node.name]]
            assert not missing, f"{node.name}: {missing} not in {schema_file.name}"
            checked += 1
    assert checked >= 5


def test_importing_dask_jobqueue_keeps_the_sigint_handler():
    code = ("import signal; before = signal.getsignal(signal.SIGINT); import toolviper.dask.client as c; "
            "c.load_libraries('slurm', 'dask_jobqueue'); c._dask_jobqueue(); "
            "import toolviper.dask.hpc.tacc as t; t.tacc_slurm_cluster_class(); "
            "assert signal.getsignal(signal.SIGINT) is before, signal.getsignal(signal.SIGINT)")
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr[-800:]
