"""Budget-aware scheduling and deterministic campaign execution."""

from __future__ import annotations

from dataclasses import dataclass, field

from .budget import FixedTickBudget, ForegroundWorkload, MaintenanceWindow
from .coordinator import RepairCoordinator
from .models import (
    CandidateShard,
    Health,
    MaintenanceWindowExceeded,
    RepairGeneration,
    RepairStatus,
    SafetyBlockedError,
)


@dataclass
class SchedulerStats:
    ticks: int = 0
    allocated_bytes: int = 0
    candidates_built: int = 0
    source_stream_deferred: int = 0


class RepairScheduler:
    """Allocate one fixed background-I/O budget per tick.

    Repair generations for different shards may run concurrently. The scheduler
    never creates duplicate owners because the coordinator coalesces requests by
    ``(stripe_id, shard_index)``.
    """

    def __init__(
        self,
        coordinator: RepairCoordinator,
        budget: FixedTickBudget,
        *,
        max_concurrent_generations: int = 8,
        max_source_streams_per_disk: int = 16,
    ) -> None:
        self.coordinator = coordinator
        self.budget = budget
        self.max_concurrent_generations = max_concurrent_generations
        self.max_source_streams_per_disk = max_source_streams_per_disk
        self.stats = SchedulerStats()

    def priority_key(self, generation: RepairGeneration) -> tuple:
        assessment = self.coordinator.assess(generation.stripe_id)
        stripe = self.coordinator.get_stripe(generation.stripe_id)
        current = stripe.refs.get(generation.shard_index)
        observed = stripe.health.get(generation.shard_index, Health.HEALTHY)
        replaces_unavailable = (
            current is None or observed != Health.HEALTHY
        )
        return (
            0 if replaces_unavailable else 1,
            assessment.usable_count,
            -generation.priority,
            generation.created_at,
            generation.stripe_id,
            generation.shard_index,
            generation.epoch,
        )

    def tick(self, now: float = 0.0) -> int:
        self.budget.begin_tick()
        self.stats.ticks += 1
        active = [
            generation
            for generation in self.coordinator.active_repairs()
            if generation.status
            in {RepairStatus.QUEUED, RepairStatus.REBUILDING}
        ]
        active.sort(key=self.priority_key)
        stream_load = self._source_stream_load(active)
        running_count = len(
            [
                generation
                for generation in self.coordinator.active_repairs()
                if generation.status
                in {RepairStatus.QUEUED, RepairStatus.REBUILDING}
            ]
        )

        allocated = 0
        admitted = 0
        for generation in active:
            if admitted >= self.max_concurrent_generations:
                self.stats.source_stream_deferred += 1
                continue
            if not self._has_source_stream_capacity(generation, stream_load):
                self.stats.source_stream_deferred += 1
                continue
            grant = self.budget.consume(generation.io_remaining_bytes)
            if grant <= 0:
                continue
            self.coordinator.advance_io(generation.generation_id, grant, at=now)
            allocated += grant
            admitted += 1
            if generation.io_progress_bytes >= generation.io_cost_bytes:
                candidate = self.build_candidate(generation, now)
                self.coordinator.submit_candidate(
                    generation.generation_id,
                    candidate,
                    at=now,
                )
                self.stats.candidates_built += 1

        self.stats.allocated_bytes += allocated
        return allocated

    def build_candidate(
        self, generation: RepairGeneration, now: float
    ) -> CandidateShard:
        stripe = self.coordinator.get_stripe(generation.stripe_id)
        return CandidateShard(
            generation_id=generation.generation_id,
            epoch=generation.epoch,
            stripe_id=generation.stripe_id,
            shard_index=generation.shard_index,
            location=generation.target,
            checksum=stripe.spec.expected_checksum(generation.shard_index),
            size=stripe.spec.shard_size,
            created_at=now,
        )

    def _source_stream_load(
        self, generations: list[RepairGeneration]
    ) -> dict[str, int]:
        load: dict[str, int] = {}
        for generation in generations:
            for ref in self.coordinator.current_source_refs(generation):
                load[ref.location.disk_id] = load.get(ref.location.disk_id, 0) + 1
        return load

    def _has_source_stream_capacity(
        self,
        generation: RepairGeneration,
        stream_load: dict[str, int],
    ) -> bool:
        source_disks = {
            ref.location.disk_id
            for ref in self.coordinator.current_source_refs(generation)
        }
        for disk_id in source_disks:
            other_streams = stream_load.get(disk_id, 0) - 1
            if other_streams >= self.max_source_streams_per_disk:
                return False
        return True


@dataclass
class CampaignRun:
    ticks: int
    elapsed_seconds: float
    background_bytes: int
    published: int
    verification_passed: int
    blocked_publications: int
    reclaim_results: int


class CampaignRunner:
    """Drive a pre-populated coordinator campaign to convergence."""

    def __init__(
        self,
        coordinator: RepairCoordinator,
        scheduler: RepairScheduler,
        *,
        workload: ForegroundWorkload | None = None,
        window: MaintenanceWindow | None = None,
        tick_seconds: float = 1.0,
    ) -> None:
        self.coordinator = coordinator
        self.scheduler = scheduler
        self.workload = workload
        self.window = window
        self.tick_seconds = tick_seconds

    def run(self, max_ticks: int = 1000) -> CampaignRun:
        now = self.window.start if self.window is not None else 0.0
        published_before = self.coordinator.metrics.generations_published
        verified_before = self.coordinator.metrics.verifications_passed
        blocked = 0
        reclaim_count = 0
        total_background = 0

        for tick_number in range(1, max_ticks + 1):
            if (
                self.window is not None
                and now + self.tick_seconds > self.window.deadline + 1e-12
            ):
                raise MaintenanceWindowExceeded(
                    f"maintenance deadline {self.window.deadline}s cannot fit "
                    f"the next {self.tick_seconds}s tick at {now}s"
                )
            if self.window is not None:
                self.window.ensure_open(now)
            used = self.scheduler.tick(now)
            total_background += used
            if self.workload is not None:
                self.workload.record_tick(used)

            self._verify_pending(now)
            blocked += self._publish_verified(now)
            reclaim_count += len(self.coordinator.collect_reclaimable(at=now))

            if not self.coordinator.active_repairs():
                return CampaignRun(
                    ticks=tick_number,
                    elapsed_seconds=tick_number * self.tick_seconds,
                    background_bytes=total_background,
                    published=(
                        self.coordinator.metrics.generations_published
                        - published_before
                    ),
                    verification_passed=(
                        self.coordinator.metrics.verifications_passed
                        - verified_before
                    ),
                    blocked_publications=blocked,
                    reclaim_results=reclaim_count,
                )
            now += self.tick_seconds

        raise RuntimeError("campaign did not converge within max_ticks")

    def _verify_pending(self, now: float) -> None:
        pending = [
            generation
            for generation in self.coordinator.active_repairs()
            if generation.status == RepairStatus.PENDING_VERIFICATION
        ]
        pending.sort(key=self.scheduler.priority_key)
        for generation in pending:
            self.coordinator.verify_candidate(generation.generation_id, at=now)

    def _publish_verified(self, now: float) -> int:
        verified = [
            generation
            for generation in self.coordinator.active_repairs()
            if generation.status == RepairStatus.VERIFIED
        ]
        verified.sort(key=self.scheduler.priority_key)
        blocked = 0
        for generation in verified:
            try:
                self.coordinator.publish_generation(generation.generation_id, at=now)
            except SafetyBlockedError:
                blocked += 1
        return blocked
