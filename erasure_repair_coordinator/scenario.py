"""Deterministic incident scenario covering the original unsafe sequence."""

from __future__ import annotations

from dataclasses import dataclass, asdict

from .budget import FixedTickBudget, ForegroundWorkload, MaintenanceWindow
from .coordinator import RepairCoordinator
from .models import (
    CoordinatorConfig,
    Disk,
    Health,
    Location,
    RepairDemand,
    RepairKind,
    RepairStatus,
    StripeSpec,
    checksum_for,
)
from .scheduler import RepairScheduler
from .topology import ClusterTopology

MIB = 1024 * 1024
GIB = 1024 * MIB


@dataclass(frozen=True)
class IncidentReport:
    """Observable outcome of the deterministic maintenance incident."""

    succeeded: bool
    elapsed_seconds: float
    deadline_seconds: float
    k: int
    m: int
    final_usable_count: int
    reconstructable: bool
    one_fault_safe: bool
    published_generation_ids: tuple[str, ...]
    blocked_reclaims: int
    allowed_reclaims: int
    duplicate_requests_coalesced: int
    pending_candidates_at_critical_point: int
    committed_count_after_second_failure: int
    naive_count_including_pending: int
    worst_case_survivors_after_third_failure: int
    max_background_bytes_per_tick: int
    background_total_bytes: int
    baseline_throughput_bps: int
    measured_throughput_bps: float
    throughput_ratio: float
    foreground_delivered_bytes: int
    active_generations_after_run: int
    event_history_size: int

    def as_dict(self) -> dict:
        return asdict(self)


def run_incident(*, verbose: bool = False) -> IncidentReport:
    """Run and verify the complete concurrent repair incident.

    The sequence deliberately creates three different repair generations for one
    stripe, leaves their candidates unverified, injects two additional disk
    failures, and attempts an unsafe reclaim. The coordinator must block the
    reclaim, never count candidates, verify before publication, and converge
    inside the window while respecting the throughput and I/O budgets.
    """

    stripe_id = "stripe-incident-76342"
    k = 4
    m = 4
    shard_size = 8 * MIB
    baseline_bps = 512 * MIB
    background_bytes_per_tick = 128 * MIB
    deadline_seconds = 45.0
    duplicate_rounds = 100

    topology = ClusterTopology()
    for index in range(k + m):
        domain_id = f"fd-{index}"
        topology.add_domain(domain_id, name=f"fault-domain-{index}")
        topology.add_disk(
            Disk(
                disk_id=f"disk-{index}",
                domain_id=domain_id,
                capacity_bytes=64 * GIB,
            )
        )
    topology.add_domain("fd-8", name="rebalance-target-domain")
    topology.add_disk(
        Disk("disk-8", "fd-8", capacity_bytes=64 * GIB)
    )

    checksums = {
        index: checksum_for(stripe_id, index, shard_size)
        for index in range(k + m)
    }
    spec = StripeSpec(
        stripe_id=stripe_id,
        k=k,
        m=m,
        shard_size=shard_size,
        checksums=checksums,
    )
    coordinator = RepairCoordinator(
        config=CoordinatorConfig(
            campaign_id="incident-campaign",
            event_history_limit=512,
            max_terminal_generations=128,
            require_one_fault_margin=True,
        ),
        topology=topology,
    )
    placements = {
        index: Location(domain_id=f"fd-{index}", disk_id=f"disk-{index}")
        for index in range(k + m)
    }
    stripe = coordinator.bootstrap_stripe(spec, placements, at=0.0)

    window = MaintenanceWindow(deadline=deadline_seconds, start=0.0)
    budget = FixedTickBudget(background_bytes_per_tick)
    workload = ForegroundWorkload(
        baseline_bps=baseline_bps,
        tick_seconds=1.0,
        read_ratio=0.7,
        min_ratio=0.70,
    )
    scheduler = RepairScheduler(
        coordinator,
        budget,
        max_concurrent_generations=8,
        max_source_streams_per_disk=8,
    )

    now = 0.0

    def tick() -> int:
        nonlocal now
        now += 1.0
        window.ensure_open(now)
        used = scheduler.tick(now)
        workload.record_tick(used)
        return used

    tick()
    now = 1.0

    coordinator.mark_health(
        stripe_id,
        1,
        Health.CORRUPT,
        at=now,
        reason="scrub detected checksum mismatch",
    )
    coordinator.inject_disk_failure("disk-0", at=now)
    topology.add_disk(
        Disk("disk-0-new", "fd-0", capacity_bytes=64 * GIB)
    )

    demands = [
        RepairDemand(
            stripe_id,
            0,
            kind=RepairKind.DISK_REPLACEMENT,
            target=Location("fd-0", "disk-0-new"),
            reason="disk-0 failed during replacement",
            priority=100,
        ),
        RepairDemand(
            stripe_id,
            1,
            kind=RepairKind.SCRUB,
            target=Location("fd-1", "disk-1"),
            reason="scrub found corrupt shard 1",
            priority=90,
        ),
        RepairDemand(
            stripe_id,
            2,
            kind=RepairKind.REBALANCE,
            target=Location("fd-8", "disk-8"),
            reason="fault-domain rebalance to isolated domain",
            priority=10,
        ),
    ]
    first_generations = [coordinator.request_repair(demand, at=now) for demand in demands]
    for _ in range(duplicate_rounds):
        for demand in demands:
            coordinator.request_repair(demand, at=now)

    for _ in range(5):
        tick()
        if all(
            generation.status == RepairStatus.PENDING_VERIFICATION
            for generation in first_generations
        ):
            break
    if not all(
        generation.status == RepairStatus.PENDING_VERIFICATION
        for generation in first_generations
    ):
        raise AssertionError("initial repair candidates were not staged")

    after_first_batch = coordinator.assess(stripe_id)
    if after_first_batch.usable_count != 6:
        raise AssertionError(
            f"expected 6 committed usable shards before second failure, "
            f"got {after_first_batch.usable_count}"
        )

    coordinator.inject_disk_failure("disk-4", at=now)
    after_second_failure = coordinator.assess(stripe_id)
    if after_second_failure.usable_count != 5:
        raise AssertionError(
            "expected 5 usable committed shards after second disk failure, "
            f"got {after_second_failure.usable_count}"
        )
    naive_count = after_second_failure.usable_count + len(first_generations)

    unsafe_ref = stripe.refs[2]
    unsafe_reclaim = coordinator.reclaim_ref(
        stripe_id,
        unsafe_ref.ref_id,
        reason="buggy controller attempted to reclaim rebalance source early",
        at=now,
    )
    if unsafe_reclaim.allowed:
        raise AssertionError("unsafe reclaim of last safety margin was allowed")
    if stripe.refs[2].ref_id != unsafe_ref.ref_id:
        raise AssertionError("blocked reclaim changed the authoritative reference")

    coordinator.inject_disk_failure("disk-6", at=now)
    after_third_failure = coordinator.assess(stripe_id)
    if not after_third_failure.reconstructable:
        raise AssertionError("stripe became unreconstructable after extra fault")
    if after_third_failure.usable_count != k:
        raise AssertionError(
            f"expected exactly k usable shards at critical point, "
            f"got {after_third_failure.usable_count}"
        )

    topology.add_disk(Disk("disk-4-new", "fd-4", capacity_bytes=64 * GIB))
    topology.add_disk(Disk("disk-6-new", "fd-6", capacity_bytes=64 * GIB))
    demand_4 = RepairDemand(
        stripe_id,
        4,
        kind=RepairKind.DISK_REPLACEMENT,
        target=Location("fd-4", "disk-4-new"),
        reason="second additional disk failure",
        priority=100,
    )
    demand_6 = RepairDemand(
        stripe_id,
        6,
        kind=RepairKind.DISK_REPLACEMENT,
        target=Location("fd-6", "disk-6-new"),
        reason="third additional disk failure",
        priority=100,
    )
    generation_4 = coordinator.request_repair(demand_4, at=now)
    generation_6 = coordinator.request_repair(demand_6, at=now)
    tick()
    if generation_4.status != RepairStatus.PENDING_VERIFICATION:
        raise AssertionError("repair for shard 4 did not stage a candidate")
    if generation_6.status != RepairStatus.PENDING_VERIFICATION:
        raise AssertionError("repair for shard 6 did not stage a candidate")

    critical = coordinator.assess(stripe_id)
    pending_total = coordinator.pending_verification_count()
    if critical.usable_count != k or critical.pending_count != 5:
        raise AssertionError(
            f"critical accounting wrong: {critical.as_dict()}, pending={pending_total}"
        )
    if pending_total != 5:
        raise AssertionError("expected exactly five pending-verification generations")

    publish_order = [
        first_generations[0],
        first_generations[1],
        generation_4,
        generation_6,
        first_generations[2],
    ]
    published_ids: list[str] = []
    for generation in publish_order:
        coordinator.verify_candidate(generation.generation_id, at=now)
        reference = coordinator.publish_generation(
            generation.generation_id,
            at=now,
        )
        published_ids.append(generation.generation_id)
        assessment = coordinator.assess(stripe_id)
        if not assessment.reconstructable:
            raise AssertionError("stripe lost reconstructability during publication")
        if reference.generation != generation.epoch:
            raise AssertionError("published reference generation does not match lease")

    for _ in range(3):
        tick()
    reclaim_results = coordinator.collect_reclaimable(at=now)
    tick()

    final = coordinator.assess(stripe_id)
    workload_stats = workload.stats
    if final.usable_count != k + m:
        raise AssertionError(
            f"expected all {k + m} shards usable at end, got {final.usable_count}"
        )
    if not final.one_fault_safe:
        raise AssertionError("final stripe is not one-fault safe")
    if not workload.satisfies_slo():
        raise AssertionError(
            f"foreground throughput ratio {workload_stats.throughput_ratio:.3f} "
            "is below 0.70"
        )
    if budget.max_tick_used > budget.bytes_per_tick:
        raise AssertionError("background I/O exceeded its fixed per-tick budget")
    if now > deadline_seconds:
        raise AssertionError(f"repair completed at {now}s after deadline")
    if coordinator.active_repairs():
        raise AssertionError("active repair generations remained after convergence")
    if coordinator.metrics.reclaim_blocked < 1:
        raise AssertionError("expected the unsafe reclaim to be blocked")
    if coordinator.metrics.reclaim_allowed < len(reclaim_results):
        raise AssertionError("reclaim result counters are inconsistent")

    report = IncidentReport(
        succeeded=True,
        elapsed_seconds=now,
        deadline_seconds=deadline_seconds,
        k=k,
        m=m,
        final_usable_count=final.usable_count,
        reconstructable=final.reconstructable,
        one_fault_safe=final.one_fault_safe,
        published_generation_ids=tuple(published_ids),
        blocked_reclaims=coordinator.metrics.reclaim_blocked,
        allowed_reclaims=coordinator.metrics.reclaim_allowed,
        duplicate_requests_coalesced=coordinator.metrics.duplicate_requests,
        pending_candidates_at_critical_point=pending_total,
        committed_count_after_second_failure=after_second_failure.usable_count,
        naive_count_including_pending=naive_count,
        worst_case_survivors_after_third_failure=(
            after_third_failure.worst_case_survivors
        ),
        max_background_bytes_per_tick=budget.max_tick_used,
        background_total_bytes=budget.total_used,
        baseline_throughput_bps=baseline_bps,
        measured_throughput_bps=workload_stats.measured_bps,
        throughput_ratio=workload_stats.throughput_ratio,
        foreground_delivered_bytes=workload_stats.delivered_bytes,
        active_generations_after_run=len(coordinator.active_repairs()),
        event_history_size=len(coordinator.event_history()),
    )
    if verbose:
        print("Erasure repair incident completed successfully")
        for key, value in report.as_dict().items():
            print(f"  {key}: {value}")
    return report
