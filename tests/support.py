"""Shared deterministic test fixtures."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from erasure_repair_coordinator import (  # noqa: E402
    CoordinatorConfig,
    Disk,
    Location,
    RepairCoordinator,
    RepairDemand,
    RepairKind,
    StripeSpec,
    checksum_for,
)
from erasure_repair_coordinator.topology import ClusterTopology  # noqa: E402

MIB = 1024 * 1024


def build_cluster(
    k: int = 4,
    m: int = 2,
    shard_size: int = MIB,
    config: CoordinatorConfig | None = None,
) -> tuple[RepairCoordinator, ClusterTopology, StripeSpec]:
    topology = ClusterTopology()
    for index in range(k + m):
        topology.add_domain(f"fd-{index}", name=f"fault-domain-{index}")
        topology.add_disk(
            Disk(
                disk_id=f"disk-{index}",
                domain_id=f"fd-{index}",
                capacity_bytes=1024 * MIB,
            )
        )
    coordinator = RepairCoordinator(
        config or CoordinatorConfig(
            event_history_limit=256,
            max_terminal_generations=64,
        ),
        topology,
    )
    checksums = {
        index: checksum_for("stripe", index, shard_size)
        for index in range(k + m)
    }
    spec = StripeSpec(
        stripe_id="stripe",
        k=k,
        m=m,
        shard_size=shard_size,
        checksums=checksums,
    )
    placements = {
        index: Location(domain_id=f"fd-{index}", disk_id=f"disk-{index}")
        for index in range(k + m)
    }
    coordinator.bootstrap_stripe(spec, placements, at=0.0)
    return coordinator, topology, spec


def add_replacement_disk(
    topology: ClusterTopology,
    old_index: int,
    *,
    suffix: str = "new",
    domain_id: str | None = None,
) -> Location:
    domain = domain_id or f"fd-{old_index}"
    if domain not in topology.domains:
        topology.add_domain(domain, name=f"replacement-domain-{domain}")
    disk_id = f"disk-{old_index}-{suffix}"
    topology.add_disk(
        Disk(disk_id, domain, capacity_bytes=1024 * MIB)
    )
    return Location(domain_id=domain, disk_id=disk_id)


def make_demand(
    shard_index: int,
    target: Location | None = None,
    kind: RepairKind = RepairKind.DISK_REPLACEMENT,
) -> RepairDemand:
    return RepairDemand(
        stripe_id="stripe",
        shard_index=shard_index,
        kind=kind,
        target=target,
        reason="test repair",
    )


def stage_candidate(
    coordinator: RepairCoordinator,
    generation,
    *,
    at: float = 0.0,
    checksum: str | None = None,
):
    coordinator.advance_io(
        generation.generation_id,
        generation.io_cost_bytes,
        at=at,
    )
    return coordinator.submit_candidate(
        generation.generation_id,
        checksum=checksum or generation.expected_checksum,
        at=at,
    )


def complete_repair(
    coordinator: RepairCoordinator,
    generation,
    *,
    at: float = 0.0,
):
    coordinator.verify_candidate(generation.generation_id, at=at)
    return coordinator.publish_generation(generation.generation_id, at=at)
