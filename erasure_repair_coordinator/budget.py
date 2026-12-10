"""Fixed I/O budgets, maintenance windows, and foreground throughput model."""

from __future__ import annotations

from dataclasses import dataclass

from .models import MaintenanceWindowExceeded


@dataclass(frozen=True)
class MaintenanceWindow:
    """A half-open maintenance interval with a hard completion deadline."""

    deadline: float
    start: float = 0.0

    def remaining(self, now: float) -> float:
        return max(0.0, self.deadline - now)

    def is_open(self, now: float) -> bool:
        return self.start <= now <= self.deadline

    def ensure_open(self, now: float) -> None:
        if now > self.deadline:
            raise MaintenanceWindowExceeded(
                f"maintenance deadline {self.deadline}s passed at {now}s"
            )


class FixedTickBudget:
    """A fixed background-I/O byte budget for each scheduler tick."""

    def __init__(self, bytes_per_tick: int) -> None:
        if bytes_per_tick <= 0:
            raise ValueError("bytes_per_tick must be positive")
        self.bytes_per_tick = bytes_per_tick
        self.remaining = bytes_per_tick
        self.used_this_tick = 0
        self.total_used = 0
        self.max_tick_used = 0
        self.ticks = 0

    def begin_tick(self) -> None:
        self.remaining = self.bytes_per_tick
        self.used_this_tick = 0
        self.ticks += 1

    def consume(self, requested_bytes: int) -> int:
        if requested_bytes < 0:
            raise ValueError("requested_bytes must be non-negative")
        granted = min(requested_bytes, max(0, self.remaining))
        self.remaining -= granted
        self.used_this_tick += granted
        self.total_used += granted
        self.max_tick_used = max(self.max_tick_used, self.used_this_tick)
        return granted


@dataclass
class WorkloadStats:
    """Aggregate normal read/write throughput observations."""

    baseline_bps: int
    elapsed_seconds: float = 0.0
    demanded_bytes: int = 0
    delivered_bytes: int = 0
    read_bytes: int = 0
    write_bytes: int = 0

    @property
    def measured_bps(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return self.delivered_bytes / self.elapsed_seconds

    @property
    def throughput_ratio(self) -> float:
        if self.baseline_bps <= 0:
            return 1.0
        return self.measured_bps / self.baseline_bps


class ForegroundWorkload:
    """Deterministic foreground workload with a shared storage capacity model.

    The baseline is the throughput observed without background repair traffic.
    A tick has ``baseline_bps * tick_seconds`` of aggregate service capacity.
    Background bytes are charged first in the simulation, and the foreground
    receives the remaining capacity. Admission policy keeps the background
    budget at or below ``(1 - min_ratio) * baseline`` so the SLO is explicit.
    """

    def __init__(
        self,
        baseline_bps: int,
        tick_seconds: float = 1.0,
        read_ratio: float = 0.7,
        min_ratio: float = 0.70,
    ) -> None:
        if baseline_bps <= 0:
            raise ValueError("baseline_bps must be positive")
        if not 0.0 <= read_ratio <= 1.0:
            raise ValueError("read_ratio must be in [0, 1]")
        if not 0.0 < min_ratio <= 1.0:
            raise ValueError("min_ratio must be in (0, 1]")
        self.baseline_bps = baseline_bps
        self.tick_seconds = tick_seconds
        self.read_ratio = read_ratio
        self.min_ratio = min_ratio
        self.stats = WorkloadStats(baseline_bps=baseline_bps)

    def record_tick(self, background_bytes: int) -> int:
        if background_bytes < 0:
            raise ValueError("background_bytes must be non-negative")
        demand = int(self.baseline_bps * self.tick_seconds)
        capacity = demand
        delivered = min(demand, max(0, capacity - background_bytes))
        read_bytes = int(delivered * self.read_ratio)
        write_bytes = delivered - read_bytes
        self.stats.elapsed_seconds += self.tick_seconds
        self.stats.demanded_bytes += demand
        self.stats.delivered_bytes += delivered
        self.stats.read_bytes += read_bytes
        self.stats.write_bytes += write_bytes
        return delivered

    def satisfies_slo(self) -> bool:
        return self.stats.throughput_ratio >= self.min_ratio - 1e-12
