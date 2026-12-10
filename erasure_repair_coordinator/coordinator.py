"""Thread-safe repair coordinator with generation fencing and safe publication."""

from __future__ import annotations

import threading
from collections import deque
from typing import Iterable

from .models import (
    CandidateShard,
    CoordinatorConfig,
    CoordinatorEvent,
    CoordinatorMetrics,
    Disk,
    FencingError,
    Health,
    IdFactory,
    InsufficientSourcesError,
    InvalidStateError,
    Location,
    NotFoundError,
    ReclaimResult,
    RepairDemand,
    RepairGeneration,
    RepairStatus,
    SafetyBlockedError,
    ShardRef,
    Stripe,
    StripeSpec,
    ValidationError,
    VerificationError,
)
from .safety import SafetyAssessment, assess_stripe, evaluate_reclaim
from .topology import ClusterTopology


class RepairCoordinator:
    """Coordinate repair generations without counting unverified candidates.

    The coordinator is intentionally simulation-oriented: it does not perform
    disk I/O or RPCs. Workers report deterministic rebuild and verification
    results, while this class owns the authoritative reference transitions.
    """

    def __init__(
        self,
        config: CoordinatorConfig | None = None,
        topology: ClusterTopology | None = None,
    ) -> None:
        self.config = config or CoordinatorConfig()
        self.topology = topology or ClusterTopology()
        self._lock = threading.RLock()
        self.stripes: dict[str, Stripe] = {}
        self.active: dict[tuple[str, int], RepairGeneration] = {}
        self.target_reservations: dict[tuple[str, str], set[int]] = {}
        self.generations: dict[str, RepairGeneration] = {}
        self.terminal_ids: deque[str] = deque()
        self.events: deque[CoordinatorEvent] = deque(
            maxlen=self.config.event_history_limit
        )
        self.metrics = CoordinatorMetrics()
        self._generation_ids = IdFactory("generation")
        self._reference_ids = IdFactory("shard-ref")

    def add_domain(self, domain_id: str, name: str = "", kind: str = "failure-domain"):
        from .models import FaultDomain

        return self.topology.add_domain(FaultDomain(domain_id, name, kind))

    def add_disk(self, disk: Disk) -> Disk:
        return self.topology.add_disk(disk)

    def record_event(
        self,
        event_type: str,
        message: str,
        *,
        at: float = 0.0,
        stripe_id: str | None = None,
        shard_index: int | None = None,
        generation_id: str | None = None,
        details: dict | None = None,
    ) -> CoordinatorEvent:
        with self._lock:
            return self._emit(
                at,
                event_type,
                message,
                stripe_id=stripe_id,
                shard_index=shard_index,
                generation_id=generation_id,
                details=details or {},
            )

    def _emit(
        self,
        at: float,
        event_type: str,
        message: str,
        *,
        stripe_id: str | None = None,
        shard_index: int | None = None,
        generation_id: str | None = None,
        details: dict | None = None,
    ) -> CoordinatorEvent:
        event = CoordinatorEvent(
            at=at,
            event_type=event_type,
            stripe_id=stripe_id,
            shard_index=shard_index,
            generation_id=generation_id,
            message=message,
            details=details or {},
        )
        self.events.append(event)
        self.metrics.events_emitted += 1
        return event

    def get_stripe(self, stripe_id: str) -> Stripe:
        try:
            return self.stripes[stripe_id]
        except KeyError as exc:
            raise NotFoundError(f"unknown stripe: {stripe_id}") from exc

    def bootstrap_stripe(
        self,
        spec: StripeSpec,
        placements: MappingLike[int, Location],
        *,
        at: float = 0.0,
    ) -> Stripe:
        with self._lock:
            if spec.stripe_id in self.stripes:
                raise ValidationError(f"stripe already exists: {spec.stripe_id}")
            normalized = self._normalize_placements(spec, placements)
            for index, location in normalized.items():
                disk = self.topology.get_disk(location.disk_id)
                if location.domain_id != disk.domain_id:
                    raise ValidationError(
                        f"location domain {location.domain_id} does not match disk "
                        f"domain {disk.domain_id}"
                    )
                if disk.state.value != "online":
                    raise ValidationError(
                        f"bootstrap disk {disk.disk_id} is {disk.state.value}"
                    )
            disk_ids = [location.disk_id for location in normalized.values()]
            if len(set(disk_ids)) != len(disk_ids):
                raise ValidationError("each shard must start on a distinct disk")

            stripe = Stripe(spec=spec)
            for index in range(spec.shard_count):
                location = normalized[index]
                ref = ShardRef(
                    ref_id=self._reference_ids.next(),
                    stripe_id=spec.stripe_id,
                    shard_index=index,
                    revision=1,
                    generation=0,
                    location=location,
                    checksum=spec.expected_checksum(index),
                    size=spec.shard_size,
                    created_at=at,
                )
                stripe.refs[index] = ref
                stripe.health[index] = Health.HEALTHY
                disk = self.topology.get_disk(location.disk_id)
                disk.used_bytes += spec.shard_size

            self.stripes[spec.stripe_id] = stripe
            self._emit(
                at,
                "stripe_bootstrapped",
                f"bootstrapped {spec.shard_count} shards for {spec.stripe_id}",
                stripe_id=spec.stripe_id,
                details={"k": spec.k, "m": spec.m},
            )
            return stripe

    @staticmethod
    def _normalize_placements(
        spec: StripeSpec,
        placements: MappingLike[int, Location],
    ) -> dict[int, Location]:
        if isinstance(placements, dict):
            normalized = dict(placements)
        else:
            normalized = {index: location for index, location in enumerate(placements)}
        expected = set(range(spec.shard_count))
        if set(normalized) != expected:
            raise ValidationError(
                f"placements must cover {sorted(expected)}, got {sorted(normalized)}"
            )
        return normalized

    def mark_health(
        self,
        stripe_id: str,
        shard_index: int,
        health: Health | str,
        *,
        at: float = 0.0,
        reason: str = "",
    ) -> Health:
        with self._lock:
            stripe = self.get_stripe(stripe_id)
            self._validate_index(stripe.spec, shard_index)
            try:
                new_health = Health(health)
            except ValueError as exc:
                raise ValidationError(f"unknown health state: {health}") from exc
            old_health = stripe.health.get(shard_index, Health.HEALTHY)
            stripe.health[shard_index] = new_health
            self._emit(
                at,
                "shard_health_changed",
                f"{stripe_id}:{shard_index} {old_health.value} -> {new_health.value}",
                stripe_id=stripe_id,
                shard_index=shard_index,
                details={"reason": reason, "old": old_health.value},
            )
            return new_health

    def inject_disk_failure(
        self, disk_id: str, *, at: float = 0.0
    ) -> list[tuple[str, int, str]]:
        with self._lock:
            disk = self.topology.fail_disk(disk_id)
            affected: list[tuple[str, int, str]] = []
            for stripe in self.stripes.values():
                for index, ref in list(stripe.refs.items()):
                    if ref.location.disk_id == disk_id:
                        stripe.health[index] = Health.MISSING
                        affected.append((stripe.spec.stripe_id, index, ref.ref_id))
            self._emit(
                at,
                "disk_failed",
                f"disk {disk_id} in domain {disk.domain_id} failed",
                details={"disk_id": disk_id, "domain_id": disk.domain_id,
                         "affected": affected},
            )
            return affected

    def assess(
        self,
        stripe_id: str,
        proposed: ShardRef | None = None,
    ) -> SafetyAssessment:
        with self._lock:
            stripe = self.get_stripe(stripe_id)
            pending_count = sum(
                1
                for generation in self.active.values()
                if generation.stripe_id == stripe_id
            )
            return assess_stripe(
                stripe,
                self.topology,
                proposed=proposed,
                pending_count=pending_count,
            )

    def request_repair(
        self, demand: RepairDemand, *, at: float = 0.0
    ) -> RepairGeneration:
        with self._lock:
            stripe = self.get_stripe(demand.stripe_id)
            spec = stripe.spec
            index = demand.shard_index
            self._validate_index(spec, index)
            self.metrics.repair_requests += 1

            key = (demand.stripe_id, index)
            existing = self.active.get(key)
            if existing is not None:
                existing.coalesced_requests += 1
                self.metrics.duplicate_requests += 1
                self._emit(
                    at,
                    "repair_request_coalesced",
                    f"duplicate repair for {demand.stripe_id}:{index} coalesced",
                    stripe_id=demand.stripe_id,
                    shard_index=index,
                    generation_id=existing.generation_id,
                    details={"coalesced_requests": existing.coalesced_requests},
                )
                return existing

            target = demand.target
            if target is None:
                current = stripe.refs.get(index)
                if current is None:
                    raise ValidationError(
                        "a target location is required when no current reference exists"
                    )
                target = current.location
            self._validate_target(stripe, index, target)

            assessment = assess_stripe(stripe, self.topology)
            source_indices = [
                source_index
                for source_index in assessment.usable_indices
                if source_index != index
            ][: spec.k]
            if len(source_indices) < spec.k:
                raise InsufficientSourcesError(
                    f"stripe {spec.stripe_id} has {len(source_indices)} usable source "
                    f"shards excluding {index}; k={spec.k}"
                )
            source_refs = tuple(stripe.refs[source_index].ref_id
                                for source_index in source_indices)
            source_index_tuple = tuple(source_indices)

            reservation_key = (demand.stripe_id, target.disk_id)
            reserved_shards = self.target_reservations.setdefault(
                reservation_key,
                set(),
            )
            if any(reserved_index != index for reserved_index in reserved_shards):
                raise ValidationError(
                    f"target disk {target.disk_id} is already reserved by another "
                    f"active repair for stripe {demand.stripe_id}"
                )
            reserved_shards.add(index)

            epoch = stripe.epochs.get(index, 0) + 1
            stripe.epochs[index] = epoch
            generation_id = self._generation_ids.next()
            io_cost = (spec.k + 1) * spec.shard_size
            generation = RepairGeneration(
                generation_id=generation_id,
                campaign_id=self.config.campaign_id,
                stripe_id=spec.stripe_id,
                shard_index=index,
                epoch=epoch,
                kind=demand.kind,
                target=target,
                expected_checksum=spec.expected_checksum(index),
                shard_size=spec.shard_size,
                io_cost_bytes=io_cost,
                source_ref_ids=source_refs,
                source_indices=source_index_tuple,
                created_at=at,
                priority=demand.priority,
                updated_at=at,
            )
            self.active[key] = generation
            self.generations[generation_id] = generation
            self.metrics.generations_started += 1
            self._emit(
                at,
                "repair_generation_started",
                f"generation {generation_id} epoch {epoch} owns "
                f"{spec.stripe_id}:{index}",
                stripe_id=spec.stripe_id,
                shard_index=index,
                generation_id=generation_id,
                details={
                    "epoch": epoch,
                    "kind": demand.kind.value,
                    "target": target.key,
                    "source_refs": list(source_refs),
                    "io_cost_bytes": io_cost,
                    "reason": demand.reason,
                },
            )
            return generation

    def advance_io(
        self, generation_id: str, bytes_processed: int, *, at: float = 0.0
    ) -> int:
        with self._lock:
            generation = self._require_active_generation(generation_id)
            if generation.status not in {
                RepairStatus.QUEUED,
                RepairStatus.REBUILDING,
            }:
                raise InvalidStateError(
                    f"cannot advance I/O for generation in {generation.status.value}"
                )
            if bytes_processed < 0:
                raise ValidationError("bytes_processed must be non-negative")
            generation.status = RepairStatus.REBUILDING
            generation.updated_at = at
            generation.io_progress_bytes = min(
                generation.io_cost_bytes,
                generation.io_progress_bytes + bytes_processed,
            )
            return generation.io_progress_bytes

    def submit_candidate(
        self,
        generation_id: str,
        candidate: CandidateShard | None = None,
        *,
        checksum: str | None = None,
        at: float = 0.0,
    ) -> CandidateShard:
        with self._lock:
            generation = self._require_active_generation(generation_id)
            if generation.candidate is not None:
                if candidate is not None and candidate.generation_id == generation_id:
                    return generation.candidate
                raise InvalidStateError("a candidate is already staged for generation")
            if generation.io_progress_bytes < generation.io_cost_bytes:
                raise InvalidStateError("rebuild I/O has not completed")
            stripe = self.get_stripe(generation.stripe_id)

            if candidate is None:
                candidate = CandidateShard(
                    generation_id=generation.generation_id,
                    epoch=generation.epoch,
                    stripe_id=generation.stripe_id,
                    shard_index=generation.shard_index,
                    location=generation.target,
                    checksum=checksum or generation.expected_checksum,
                    size=generation.shard_size,
                    created_at=at,
                )
            if candidate.generation_id != generation.generation_id:
                self._reject_fencing(generation_id, "candidate generation mismatch")
            if candidate.epoch != generation.epoch:
                self._reject_fencing(generation_id, "candidate epoch mismatch")
            if candidate.stripe_id != generation.stripe_id:
                raise ValidationError("candidate stripe does not match generation")
            if candidate.shard_index != generation.shard_index:
                raise ValidationError("candidate shard does not match generation")
            if candidate.location != generation.target:
                raise ValidationError("candidate location does not match generation target")
            target_disk = self.topology.get_disk(candidate.location.disk_id)
            if target_disk.state.value != "online":
                raise ValidationError("candidate target disk is not online")

            generation.candidate = candidate
            generation.status = RepairStatus.PENDING_VERIFICATION
            generation.updated_at = at
            self.metrics.candidates_submitted += 1
            self._emit(
                at,
                "candidate_staged_pending_verification",
                f"candidate for {generation.stripe_id}:{generation.shard_index} "
                "is not visible",
                stripe_id=generation.stripe_id,
                shard_index=generation.shard_index,
                generation_id=generation_id,
                details={"checksum": candidate.checksum, "size": candidate.size},
            )
            return candidate

    def verify_candidate(
        self,
        generation_id: str,
        *,
        valid: bool = True,
        actual_checksum: str | None = None,
        at: float = 0.0,
    ) -> RepairGeneration:
        with self._lock:
            generation = self._require_active_generation(generation_id)
            if generation.status != RepairStatus.PENDING_VERIFICATION:
                raise InvalidStateError(
                    "candidate verification requires pending_verification status"
                )
            candidate = generation.candidate
            if candidate is None:
                raise InvalidStateError("generation has no candidate")
            generation.verification_attempts += 1
            stripe = self.get_stripe(generation.stripe_id)
            expected = stripe.spec.expected_checksum(generation.shard_index)
            observed = actual_checksum or candidate.checksum
            checksum_ok = observed == expected and candidate.checksum == expected
            size_ok = candidate.size == stripe.spec.shard_size

            if not valid or not checksum_ok or not size_ok:
                generation.status = RepairStatus.FAILED
                generation.failure_reason = (
                    "candidate verification failed: checksum or length mismatch"
                )
                generation.candidate = None
                generation.updated_at = at
                self._finish_terminal(generation)
                self.metrics.verifications_failed += 1
                self._emit(
                    at,
                    "candidate_verification_failed",
                    generation.failure_reason,
                    stripe_id=generation.stripe_id,
                    shard_index=generation.shard_index,
                    generation_id=generation_id,
                )
                raise VerificationError(generation.failure_reason)

            generation.status = RepairStatus.VERIFIED
            generation.updated_at = at
            self.metrics.verifications_passed += 1
            self._emit(
                at,
                "candidate_verified_not_published",
                "candidate passed verification; old reference remains authoritative",
                stripe_id=generation.stripe_id,
                shard_index=generation.shard_index,
                generation_id=generation_id,
            )
            return generation

    def publish_generation(
        self,
        generation_id: str,
        *,
        expected_revision: int | None = None,
        at: float = 0.0,
    ) -> ShardRef:
        with self._lock:
            generation = self._require_active_generation(generation_id)
            if generation.status != RepairStatus.VERIFIED:
                raise InvalidStateError(
                    "only a verified generation can publish its shard"
                )
            candidate = generation.candidate
            if candidate is None:
                raise InvalidStateError("verified generation has no candidate")
            stripe = self.get_stripe(generation.stripe_id)
            index = generation.shard_index
            expected_checksum = stripe.spec.expected_checksum(index)
            if candidate.checksum != expected_checksum:
                raise VerificationError("published candidate checksum is invalid")
            if candidate.size != stripe.spec.shard_size:
                raise VerificationError("published candidate size is invalid")
            target_disk = self.topology.get_disk(candidate.location.disk_id)
            if target_disk.state.value != "online":
                raise ValidationError("publish target disk is not online")
            self._validate_target(stripe, index, candidate.location)

            current = stripe.refs.get(index)
            if (
                expected_revision is not None
                and current is not None
                and current.revision != expected_revision
            ):
                self._reject_fencing(
                    generation_id,
                    f"expected revision {expected_revision}, "
                    f"current revision {current.revision}",
                )

            next_revision = current.revision + 1 if current is not None else 1
            proposed = ShardRef(
                ref_id=self._reference_ids.next(),
                stripe_id=stripe.spec.stripe_id,
                shard_index=index,
                revision=next_revision,
                generation=generation.epoch,
                location=candidate.location,
                checksum=candidate.checksum,
                size=candidate.size,
                created_at=at,
            )
            assessment = assess_stripe(
                stripe,
                self.topology,
                proposed=proposed,
            )
            if not assessment.reconstructable:
                self.metrics.publish_rejected += 1
                self._emit(
                    at,
                    "publish_rejected_safety",
                    "proposed publication would make stripe unreconstructable",
                    stripe_id=stripe.spec.stripe_id,
                    shard_index=index,
                    generation_id=generation_id,
                    details=assessment.as_dict(),
                )
                raise SafetyBlockedError(
                    "publication rejected: stripe would have fewer than k usable shards"
                )
            if (
                self.config.require_one_fault_margin
                and not assessment.one_fault_safe
            ):
                self.metrics.publish_rejected += 1
                self._emit(
                    at,
                    "publish_rejected_one_fault_margin",
                    "proposed publication leaves no margin for one additional fault",
                    stripe_id=stripe.spec.stripe_id,
                    shard_index=index,
                    generation_id=generation_id,
                    details=assessment.as_dict(),
                )
                raise SafetyBlockedError(
                    "publication rejected: one-fault safety margin is insufficient"
                )

            if current is not None:
                stripe.previous[index] = current
            stripe.refs[index] = proposed
            stripe.health[index] = Health.HEALTHY
            target_disk.used_bytes += proposed.size

            generation.status = RepairStatus.PUBLISHED
            generation.published_ref_id = proposed.ref_id
            generation.candidate = None
            generation.updated_at = at
            self._finish_terminal(generation)
            self.metrics.generations_published += 1
            self._emit(
                at,
                "shard_reference_published",
                f"generation {generation_id} published {proposed.ref_id}",
                stripe_id=stripe.spec.stripe_id,
                shard_index=index,
                generation_id=generation_id,
                details={
                    "ref_id": proposed.ref_id,
                    "revision": proposed.revision,
                    "epoch": proposed.generation,
                    "old_ref_id": current.ref_id if current else None,
                    "location": proposed.location.key,
                    "assessment": assessment.as_dict(),
                },
            )
            return proposed

    def cancel_generation(
        self, generation_id: str, *, reason: str = "cancelled", at: float = 0.0
    ) -> RepairGeneration:
        with self._lock:
            generation = self.generations.get(generation_id)
            if generation is None:
                raise NotFoundError(f"unknown generation: {generation_id}")
            if generation.status.terminal:
                return generation
            key = (generation.stripe_id, generation.shard_index)
            if self.active.get(key) is not generation:
                self._reject_fencing(generation_id, "generation is no longer active")
            generation.status = RepairStatus.CANCELLED
            generation.failure_reason = reason
            generation.candidate = None
            generation.updated_at = at
            self._finish_terminal(generation)
            self._emit(
                at,
                "repair_generation_cancelled",
                reason,
                stripe_id=generation.stripe_id,
                shard_index=generation.shard_index,
                generation_id=generation_id,
            )
            return generation

    def reclaim_ref(
        self,
        stripe_id: str,
        ref_id: str,
        *,
        reason: str = "maintenance garbage collection",
        at: float = 0.0,
        dry_run: bool = False,
    ) -> ReclaimResult:
        with self._lock:
            stripe = self.get_stripe(stripe_id)
            current = next(
                (ref for ref in stripe.refs.values() if ref.ref_id == ref_id),
                None,
            )
            previous = next(
                (ref for ref in stripe.previous.values() if ref.ref_id == ref_id),
                None,
            )
            ref = current or previous
            if ref is None:
                raise NotFoundError(f"unknown shard reference: {ref_id}")

            leased_ref_ids = {
                source_ref_id
                for active_generation in self.active.values()
                for source_ref_id in active_generation.source_ref_ids
            }
            decision = evaluate_reclaim(
                stripe,
                self.topology,
                ref,
                require_one_fault_margin=self.config.require_one_fault_margin,
                leased_ref_ids=leased_ref_ids,
            )
            assessment = decision.assessment
            self.metrics.reclaim_attempts += 1
            if not decision.allowed:
                self.metrics.reclaim_blocked += 1
                self._emit(
                    at,
                    "reclaim_blocked",
                    decision.reason,
                    stripe_id=stripe_id,
                    shard_index=ref.shard_index,
                    details={"ref_id": ref_id, "reason": reason,
                             "assessment": assessment.as_dict()},
                )
                return ReclaimResult(
                    allowed=False,
                    ref_id=ref_id,
                    stripe_id=stripe_id,
                    shard_index=ref.shard_index,
                    reason=reason,
                    message=decision.reason,
                    usable_count=assessment.usable_count,
                    worst_case_survivors=assessment.worst_case_survivors,
                    reconstructable=assessment.reconstructable,
                    one_fault_safe=assessment.one_fault_safe,
                )

            if dry_run:
                return ReclaimResult(
                    allowed=True,
                    ref_id=ref_id,
                    stripe_id=stripe_id,
                    shard_index=ref.shard_index,
                    reason=reason,
                    message=decision.reason,
                    usable_count=assessment.usable_count,
                    worst_case_survivors=assessment.worst_case_survivors,
                    reconstructable=assessment.reconstructable,
                    one_fault_safe=assessment.one_fault_safe,
                )

            if current is not None:
                del stripe.refs[ref.shard_index]
                stripe.health[ref.shard_index] = Health.MISSING
            else:
                stripe.previous.pop(ref.shard_index, None)

            disk = self.topology.disks.get(ref.location.disk_id)
            if disk is not None:
                disk.used_bytes = max(0, disk.used_bytes - ref.size)

            self.metrics.reclaim_allowed += 1
            self.metrics.bytes_reclaimed += ref.size
            self._emit(
                at,
                "reference_reclaimed",
                f"reclaimed {ref_id}: {decision.reason}",
                stripe_id=stripe_id,
                shard_index=ref.shard_index,
                details={"ref_id": ref_id, "reason": reason,
                         "bytes": ref.size},
            )
            return ReclaimResult(
                allowed=True,
                ref_id=ref_id,
                stripe_id=stripe_id,
                shard_index=ref.shard_index,
                reason=reason,
                message=decision.reason,
                usable_count=assessment.usable_count,
                worst_case_survivors=assessment.worst_case_survivors,
                reconstructable=assessment.reconstructable,
                one_fault_safe=assessment.one_fault_safe,
                bytes_reclaimed=ref.size,
            )

    def collect_reclaimable(self, *, at: float = 0.0) -> list[ReclaimResult]:
        results: list[ReclaimResult] = []
        for stripe in list(self.stripes.values()):
            for ref in list(stripe.previous.values()):
                results.append(
                    self.reclaim_ref(
                        stripe.spec.stripe_id,
                        ref.ref_id,
                        reason="superseded reference garbage collection",
                        at=at,
                    )
                )
        return results

    def active_repairs(self) -> tuple[RepairGeneration, ...]:
        with self._lock:
            return tuple(self.active.values())

    def pending_verification_count(self) -> int:
        with self._lock:
            return sum(
                1
                for generation in self.active.values()
                if generation.status == RepairStatus.PENDING_VERIFICATION
            )

    def get_generation(self, generation_id: str) -> RepairGeneration:
        with self._lock:
            generation = self.generations.get(generation_id)
            if generation is None:
                raise NotFoundError(f"unknown generation: {generation_id}")
            return generation

    def find_ref(self, ref_id: str) -> ShardRef:
        with self._lock:
            for stripe in self.stripes.values():
                for ref in stripe.refs.values():
                    if ref.ref_id == ref_id:
                        return ref
                for ref in stripe.previous.values():
                    if ref.ref_id == ref_id:
                        return ref
            raise NotFoundError(f"unknown shard reference: {ref_id}")

    def current_source_refs(
        self,
        generation: RepairGeneration,
    ) -> tuple[ShardRef, ...]:
        """Return the current committed refs for a generation's source shards."""
        with self._lock:
            stripe = self.get_stripe(generation.stripe_id)
            source_refs: list[ShardRef] = []
            for source_index in generation.source_indices:
                ref = stripe.refs.get(source_index)
                if ref is not None:
                    source_refs.append(ref)
            return tuple(source_refs)

    def event_history(self) -> tuple[CoordinatorEvent, ...]:
        with self._lock:
            return tuple(self.events)

    @staticmethod
    def _validate_index(spec: StripeSpec, index: int) -> None:
        if not isinstance(index, int) or index < 0 or index >= spec.shard_count:
            raise ValidationError(
                f"shard index must be in [0, {spec.shard_count - 1}], got {index}"
            )

    def _validate_target(
        self,
        stripe: Stripe,
        index: int,
        target: Location,
    ) -> None:
        disk = self.topology.get_disk(target.disk_id)
        if target.domain_id != disk.domain_id:
            raise ValidationError("target location domain does not match disk domain")
        if disk.state.value != "online":
            raise ValidationError(f"target disk {disk.disk_id} is not online")
        for other_index, ref in stripe.refs.items():
            if other_index == index:
                continue
            if ref.location.disk_id == target.disk_id:
                raise ValidationError(
                    f"target disk {target.disk_id} already hosts shard {other_index}"
                )
            if (
                self.config.enforce_domain_anti_affinity
                and ref.location.domain_id == target.domain_id
            ):
                raise ValidationError(
                    f"target domain {target.domain_id} already hosts shard {other_index}"
                )

    def _require_active_generation(
        self, generation_id: str
    ) -> RepairGeneration:
        generation = self.generations.get(generation_id)
        if generation is None:
            raise FencingError(f"unknown repair generation: {generation_id}")
        key = (generation.stripe_id, generation.shard_index)
        current = self.active.get(key)
        if current is None or current.generation_id != generation_id:
            self.metrics.fencing_rejected += 1
            raise FencingError(
                f"generation {generation_id} is fenced by the current owner "
                f"of {generation.stripe_id}:{generation.shard_index}"
            )
        return generation

    def _reject_fencing(self, generation_id: str, reason: str) -> None:
        self.metrics.fencing_rejected += 1
        raise FencingError(f"fencing rejection for {generation_id}: {reason}")

    def _finish_terminal(self, generation: RepairGeneration) -> None:
        key = (generation.stripe_id, generation.shard_index)
        if self.active.get(key) is generation:
            del self.active[key]
        reservation_key = (generation.stripe_id, generation.target.disk_id)
        reserved_shards = self.target_reservations.get(reservation_key)
        if reserved_shards is not None:
            reserved_shards.discard(generation.shard_index)
            if not reserved_shards:
                self.target_reservations.pop(reservation_key, None)
        self.terminal_ids.append(generation.generation_id)
        limit = self.config.max_terminal_generations
        while len(self.terminal_ids) > limit:
            expired_id = self.terminal_ids.popleft()
            if expired_id != generation.generation_id:
                self.generations.pop(expired_id, None)


MappingLike = dict[int, Location] | Iterable[Location]
