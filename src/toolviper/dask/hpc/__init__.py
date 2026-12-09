"""Dask clusters on HPC systems: TACC's Horizon, Vista, Stampede3 and Lonestar6 (``tacc_client``).

See ``toolviper.dask.hpc.tacc`` for the modes, ``profiles`` for what toolviper knows about each system, ``limits``
for the queue-limit checks, ``slurm`` for job scripts and submission, and ``node_worker`` for the per-node worker
launcher. Importing this package imports neither dask-jobqueue nor anything that needs Slurm.
"""

from toolviper.dask.hpc.profiles import SYSTEMS, detect_system, get_system
from toolviper.dask.hpc.tacc import current_point, submit_dedicated, tacc_client

__all__ = [
    "SYSTEMS",
    "current_point",
    "detect_system",
    "get_system",
    "submit_dedicated",
    "tacc_client",
]
