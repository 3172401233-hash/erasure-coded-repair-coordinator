"""In-memory fault-domain and disk topology."""

from __future__ import annotations

from .models import Disk, DiskState, FaultDomain, NotFoundError


class ClusterTopology:
    """Lookup and mutation for simulated fault domains and disks."""

    def __init__(self) -> None:
        self.domains: dict[str, FaultDomain] = {}
        self.disks: dict[str, Disk] = {}

    def add_domain(
        self,
        domain_id: str | FaultDomain,
        name: str = "",
        kind: str = "failure-domain",
    ) -> FaultDomain:
        if isinstance(domain_id, FaultDomain):
            domain = domain_id
        else:
            domain = FaultDomain(domain_id, name, kind)
        if domain.domain_id in self.domains:
            raise ValueError(f"fault domain already exists: {domain.domain_id}")
        self.domains[domain.domain_id] = domain
        return domain

    def add_disk(self, disk: Disk) -> Disk:
        if disk.disk_id in self.disks:
            raise ValueError(f"disk already exists: {disk.disk_id}")
        if disk.domain_id not in self.domains:
            raise NotFoundError(f"unknown fault domain: {disk.domain_id}")
        self.disks[disk.disk_id] = disk
        return disk

    def get_disk(self, disk_id: str) -> Disk:
        try:
            return self.disks[disk_id]
        except KeyError as exc:
            raise NotFoundError(f"unknown disk: {disk_id}") from exc

    def get_domain(self, domain_id: str) -> FaultDomain:
        try:
            return self.domains[domain_id]
        except KeyError as exc:
            raise NotFoundError(f"unknown fault domain: {domain_id}") from exc

    def fail_disk(self, disk_id: str) -> Disk:
        disk = self.get_disk(disk_id)
        disk.state = DiskState.FAILED
        return disk

    def online_disk_count(self) -> int:
        return sum(
            1 for disk in self.disks.values() if disk.state == DiskState.ONLINE
        )
