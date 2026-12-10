"""Fault-domain-aware reconstruction safety accounting and reclaim gates."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from .models import Health, ShardRef, Stripe
from .topology import ClusterTopology


@dataclass(frozen=True)
class SafetyAssessment:
    """Committed, verified shard availability after applying an optional proposal."""

    stripe_id: str
    k: int
    shard_count: int
    usable_indices: tuple[int, ...]
    usable_ref_ids: tuple[str, ...]
    committed_count: int
    usable_count: int
    pending_count: int
    missing_indices: tuple[int, ...]
    corrupt_indices: tuple[int, ...]
    reconstructable: bool
    worst_case_survivors: int
    one_fault_safe: bool
    limiting_failure: str

    def as_dict(self) -> dict[str, object]:
        return {
            "stripe_id": self.stripe_id,
            "k": self.k,
            "shard_count": self.shard_count,
            "usable_indices": list(self.usable_indices),
            "committed_count": self.committed_count,
            "usable_count": self.usable_count,
            "pending_count": self.pending_count,
            "missing_indices": list(self.missing_indices),
            "corrupt_indices": list(self.corrupt_indices),
            "reconstructable": self.reconstructable,
            "worst_case_survivors": self.worst_case_survivors,
            "one_fault_safe": self.one_fault_safe,
            "limiting_failure": self.limiting_failure,
        }


def assess_stripe(
    stripe: Stripe,
    topology: ClusterTopology,
    *,
    proposed: ShardRef | None = None,
    excluded_ref_ids: set[str] | None = None,
    pending_count: int = 0,
) -> SafetyAssessment:
    """Count only committed, verified, online shards.

    Candidate generations and pending-verification shards are intentionally not
    counted. The worst-case check evaluates one subsequent disk or fault-domain
    failure against the currently usable set.
    """

    spec = stripe.spec
    effective_refs: dict[int, ShardRef] = dict(stripe.refs)
    if proposed is not None:
        effective_refs[proposed.shard_index] = proposed

    health: dict[int, Health] = dict(stripe.health)
    if proposed is not None:
        health[proposed.shard_index] = Health.HEALTHY

    excluded = excluded_ref_ids or set()
    missing: list[int] = []
    corrupt: list[int] = []
    for index in range(spec.shard_count):
        observed = health.get(index, Health.HEALTHY)
        if observed == Health.MISSING:
            missing.append(index)
        elif observed == Health.CORRUPT:
            corrupt.append(index)

    usable: dict[int, ShardRef] = {}
    for index, ref in effective_refs.items():
        if ref.ref_id in excluded:
            continue
        if health.get(index, Health.HEALTHY) != Health.HEALTHY:
            continue
        disk = topology.disks.get(ref.location.disk_id)
        domain = topology.domains.get(ref.location.domain_id)
        if disk is None or domain is None or disk.state.value != "online":
            continue
        usable[index] = ref

    usable_indices = tuple(sorted(usable))
    usable_ref_ids = tuple(usable[index].ref_id for index in usable_indices)
    count = len(usable)

    disk_loss: dict[str, int] = {}
    domain_loss: dict[str, int] = {}
    for ref in usable.values():
        disk_loss[ref.location.disk_id] = disk_loss.get(ref.location.disk_id, 0) + 1
        domain_loss[ref.location.domain_id] = (
            domain_loss.get(ref.location.domain_id, 0) + 1
        )

    worst_case_survivors = count
    limiting_failure = "none"
    for failure_id, loss in disk_loss.items():
        survivors = count - loss
        if survivors < worst_case_survivors:
            worst_case_survivors = survivors
            limiting_failure = f"disk:{failure_id}"
    for failure_id, loss in domain_loss.items():
        survivors = count - loss
        if survivors < worst_case_survivors:
            worst_case_survivors = survivors
            limiting_failure = f"domain:{failure_id}"

    reconstructable = count >= spec.k
    one_fault_safe = worst_case_survivors >= spec.k

    return SafetyAssessment(
        stripe_id=spec.stripe_id,
        k=spec.k,
        shard_count=spec.shard_count,
        usable_indices=usable_indices,
        usable_ref_ids=usable_ref_ids,
        committed_count=len(effective_refs),
        usable_count=count,
        pending_count=pending_count,
        missing_indices=tuple(missing),
        corrupt_indices=tuple(corrupt),
        reconstructable=reconstructable,
        worst_case_survivors=worst_case_survivors,
        one_fault_safe=one_fault_safe,
        limiting_failure=limiting_failure,
    )


@dataclass(frozen=True)
class ReclaimGateDecision:
    allowed: bool
    reason: str
    assessment: SafetyAssessment


def evaluate_reclaim(
    stripe: Stripe,
    topology: ClusterTopology,
    ref: ShardRef,
    *,
    require_one_fault_margin: bool = True,
    leased_ref_ids: set[str] | None = None,
) -> ReclaimGateDecision:
    """Check whether deleting ``ref`` preserves reconstruction safety.

    A stale reference that is not the current stripe reference does not remove a
    logical shard from the accounting. A current reference is hypothetically
    excluded before the gate is evaluated.
    """

    is_current = stripe.refs.get(ref.shard_index) is ref
    excluded = {ref.ref_id} if is_current else set()
    assessment = assess_stripe(
        stripe,
        topology,
        excluded_ref_ids=excluded,
    )

    if leased_ref_ids is not None and ref.ref_id in leased_ref_ids:
        return ReclaimGateDecision(
            False,
            (
                f"reference {ref.ref_id} is still a source for an active "
                "repair generation"
            ),
            assessment,
        )

    if not assessment.reconstructable:
        return ReclaimGateDecision(
            False,
            (
                f"reclaiming {ref.ref_id} leaves {assessment.usable_count} "
                f"verified shards; k={stripe.spec.k}"
            ),
            assessment,
        )

    if require_one_fault_margin and not assessment.one_fault_safe:
        return ReclaimGateDecision(
            False,
            (
                "reclaiming "
                f"{ref.ref_id} leaves worst-case {assessment.worst_case_survivors} "
                f"survivors after one {assessment.limiting_failure}; k={stripe.spec.k}"
            ),
            assessment,
        )

    return ReclaimGateDecision(
        True,
        "reclaim preserves k verified shards and one-fault margin",
        assessment,
    )
