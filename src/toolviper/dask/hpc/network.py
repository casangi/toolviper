"""Which network interface a scheduler or worker uses.

Given no interface, a scheduler takes an IP-over-InfiniBand interface (``/sys/class/net/<name>/type`` is 32) with an
IPv4 address, and a worker takes the interface on the scheduler's subnet, so that every worker uses the same rail as
the scheduler (a Horizon GB node has two InfiniBand rails, one per socket). No match is an error that lists the node's
interfaces.
"""

from __future__ import annotations

import ipaddress
import os
import re
import socket
from urllib.parse import urlparse

import psutil

INFINIBAND_TYPE = "32"  # ARPHRD_INFINIBAND


def interfaces(sysfs: str = "/sys") -> dict[str, dict]:
    """{name: {"type": sysfs link type, "ipv4": [(address, netmask)]}} of the interfaces that are up."""
    out = {}
    stats = psutil.net_if_stats()
    for name, addresses in psutil.net_if_addrs().items():
        if name in stats and not stats[name].isup:
            continue
        ipv4 = [
            (a.address, a.netmask)
            for a in addresses
            if a.family == socket.AF_INET and a.address
        ]
        try:
            with open(os.path.join(sysfs, "class/net", name, "type")) as f:
                kind = f.read().strip()
        except OSError:
            kind = ""
        out[name] = {"type": kind, "ipv4": ipv4}
    return out


def describe(found: dict[str, dict]) -> str:
    return ", ".join(
        f"{name} ({'InfiniBand' if info['type'] == INFINIBAND_TYPE else 'type ' + (info['type'] or '?')}: "
        f"{', '.join(a for a, _ in info['ipv4']) or 'no IPv4'})"
        for name, info in sorted(found.items())
    )


def scheduler_interface(found: dict[str, dict] | None = None) -> str:
    """The interface a scheduler listens on: the first InfiniBand interface (by name) with an IPv4 address."""
    found = interfaces() if found is None else found
    candidates = sorted(
        name
        for name, info in found.items()
        if info["type"] == INFINIBAND_TYPE and info["ipv4"]
    )
    if not candidates:
        raise RuntimeError(
            "no InfiniBand interface with an IPv4 address here: pass scheduler_interface "
            f"(interfaces: {describe(found)})"
        )
    return candidates[0]


def scheduler_host(address: str) -> str:
    """The host of a Dask address ("tcp://10.1.2.3:8786" -> "10.1.2.3")."""
    return urlparse(address if "://" in address else "tcp://" + address).hostname or ""


def worker_interface(
    scheduler_address: str, found: dict[str, dict] | None = None
) -> str:
    """The interface on the scheduler's subnet; InfiniBand first when several are."""
    found = interfaces() if found is None else found
    host = scheduler_host(scheduler_address)
    try:
        target = ipaddress.IPv4Address(
            host if re.fullmatch(r"[\d.]+", host) else socket.gethostbyname(host)
        )
    except (OSError, ValueError) as e:
        raise RuntimeError(f"cannot resolve the scheduler's host {host!r}: {e}") from e
    matches = []
    for name, info in found.items():
        for address, netmask in info["ipv4"]:
            if netmask and target in ipaddress.IPv4Network(
                f"{address}/{netmask}", strict=False
            ):
                matches.append((info["type"] != INFINIBAND_TYPE, name))
    if not matches:
        raise RuntimeError(
            f"no interface here is on the scheduler's subnet ({target}): pass worker_interface "
            f"(interfaces: {describe(found)})"
        )
    return sorted(matches)[0][1]
