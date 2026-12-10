"""Core domain models and deterministic identifiers."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from hashlib import sha256
from typing import Any, Mapping


class CoordinatorError(Exception):
    """Base class for coordinator errors."""


class ValidationError(CoordinatorError):
    """A request violates the current topology or stripe specification."""


class FencingError(CoordinatorError):
    """A stale or superseded repair generation attempted a state transition."""


class VerificationError(CoordinatorError):
    """A rebuilt candidate failed checksum or length verification."""


class SafetyBlockedError(CoordinatorError):
    """A mutation was rejected because it could reduce reconstruction safety."""


class InsufficientSourcesError(CoordinatorError):
    """Fewer than ``k`` verified source shards are available."""


class MaintenanceWindowExceeded(CoordinatorError):
    """Repair work did not fit inside the configured maintenance window."""


class NotFoundError(CoordinatorError):
    """A referenced stripe, generation, or shard reference does not exist."""


class InvalidStateError(CoordinatorError):
    """A transition is invalid for the generation's current state."""


class Health(str, Enum):
    """Observed logical shard health."""

    HEALTHY = "healthy"
    MISSING = "missing"
    CORRUPT = "corrupt"


class DiskState(str, Enum):
    """Lifecycle state of a simulated disk."""

    ONLINE = "online"
    FAILED = "failed"
    REPLACING = "replacing"
    OFFLINE = "offline"
    DECOMMISSIONED = "decommissioned"


class RepairStatus(str, Enum):
    """Lifecycle of one repair generation."""

    QUEUED = "queued"
    REBUILDING = "rebuilding"
    PENDING_VERIFICATION = "pending_verification"
    VERIFIED = "verified"
    PUBLISHED = "published"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self in {
            RepairStatus.PUBLISHED,
            RepairStatus.FAILED,
            RepairStatus.CANCELLED,
        }


class RepairKind(str, Enum):
    """Origin of a repair demand."""

    MISSING_REPAIR = "missing_repair"
    SCRUB = "scrub"
    DISK_REPLACEMENT = "disk_replacement"
    REBALANCE = "rebalance"


class IdFactory:
    """Monotonic, deterministic identifier generator."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix
        self._value = 0

    def next(self) -> str:
        self._value += 1
        return f"{self.prefix}-{self._value:06d}"


def checksum_for(stripe_id: str, shard_index: int, shard_size: int) -> str:
    """Return a deterministic simulated SHA-256 checksum."""

    digest = sha256(
        f"{stripe_id}\0{shard_index}\0{shard_size}".encode("utf-8")
    ).hexdigest()
    return f"sha256:{digest}"


@dataclass(frozen=True)
class Location:
    """A shard location in a fault domain and on a disk."""

    domain_id: str
    disk_id: str
    mount: str = ""

    @property
    def key(self) -> tuple[str, str]:
        return self.domain_id, self.disk_id


@dataclass
class FaultDomain:
    """A failure domain such as a rack, host, or disk enclosure."""

    domain_id: str
    name: str = ""
    kind: str = "failure-domain"


@dataclass
class Disk:
    """A simulated disk and its fault-domain membership."""

    disk_id: str
    domain_id: str
    capacity_bytes: int
    state: DiskState = DiskState.ONLINE
    used_bytes: int = 0
    io_capacity_bps: int = 0

    def fail(self) -> None:
        self.state = DiskState.FAILED


@dataclass(frozen=True)
class ShardRef:
    """An authoritative, verified reference to one logical shard."""

    ref_id: str
    stripe_id: str
    shard_index: int
    revision: int
    generation: int
    location: Location
    checksum: str
    size: int
    created_at: float = 0.0


@dataclass(frozen=True)
class StripeSpec:
    """Erasure-code parameters and expected checksums for one stripe."""

    stripe_id: str
    k: int
    m: int
    shard_size: int
    checksums: Mapping[int, str]

    def __post_init__(self) -> None:
        if self.k <= 0:
            raise ValidationError("k must be positive")
        if self.m < 1:
            raise ValidationError("m must be at least one for repair safety")
        if self.shard_size <= 0:
            raise ValidationError("shard_size must be positive")
        expected = set(range(self.k + self.m))
        actual = set(self.checksums)
        if actual != expected:
            raise ValidationError(
                f"checksums must contain indices {sorted(expected)}, got {sorted(actual)}"
            )

    @property
    def shard_count(self) -> int:
        return self.k + self.m

    def expected_checksum(self, shard_index: int) -> str:
        return self.checksums[shard_index]


@dataclass
class Stripe:
    """Mutable coordinator state for one stripe."""

    spec: StripeSpec
    refs: dict[int, ShardRef] = field(default_factory=dict)
    health: dict[int, Health] = field(default_factory=dict)
    epochs: dict[int, int] = field(default_factory=dict)
    previous: dict[int, ShardRef] = field(default_factory=dict)


@dataclass(frozen=True)
class RepairDemand:
    """A request to repair, verify, replace, or move one shard."""

    stripe_id: str
    shard_index: int
    kind: RepairKind = RepairKind.MISSING_REPAIR
    target: Location | None = None
    reason: str = ""
    priority: int = 0


@dataclass(frozen=True)
class CandidateShard:
    """A rebuilt shard in staging; it is not visible until publication."""

    generation_id: str
    epoch: int
    stripe_id: str
    shard_index: int
    location: Location
    checksum: str
    size: int
    created_at: float = 0.0


@dataclass
class RepairGeneration:
    """One fenced repair attempt for exactly one ``(stripe, shard)``."""

    generation_id: str
    campaign_id: str
    stripe_id: str
    shard_index: int
    epoch: int
    kind: RepairKind
    target: Location
    expected_checksum: str
    shard_size: int
    io_cost_bytes: int
    source_ref_ids: tuple[str, ...]
    source_indices: tuple[int, ...]
    created_at: float
    priority: int = 0
    status: RepairStatus = RepairStatus.QUEUED
    updated_at: float = 0.0
    io_progress_bytes: int = 0
    candidate: CandidateShard | None = None
    published_ref_id: str | None = None
    coalesced_requests: int = 0
    verification_attempts: int = 0
    failure_reason: str | None = None

    @property
    def io_remaining_bytes(self) -> int:
        return max(0, self.io_cost_bytes - self.io_progress_bytes)


@dataclass(frozen=True)
class CoordinatorConfig:
    """Bounds and safety policy for a coordinator campaign."""

    campaign_id: str = "maintenance-campaign"
    event_history_limit: int = 2048
    max_terminal_generations: int = 256
    require_one_fault_margin: bool = True
    enforce_domain_anti_affinity: bool = False


@dataclass
class CoordinatorMetrics:
    """Scalar counters; duplicate requests are counted, not retained."""

    repair_requests: int = 0
    duplicate_requests: int = 0
    generations_started: int = 0
    candidates_submitted: int = 0
    verifications_passed: int = 0
    verifications_failed: int = 0
    generations_published: int = 0
    publish_rejected: int = 0
    reclaim_attempts: int = 0
    reclaim_allowed: int = 0
    reclaim_blocked: int = 0
    fencing_rejected: int = 0
    events_emitted: int = 0
    bytes_reclaimed: int = 0

    def as_dict(self) -> dict[str, int]:
        return dict(self.__dict__)


@dataclass(frozen=True)
class CoordinatorEvent:
    """A bounded audit event."""

    at: float
    event_type: str
    stripe_id: str | None
    shard_index: int | None
    generation_id: str | None
    message: str
    details: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ReclaimResult:
    """Result of a safety-checked reclamation attempt."""

    allowed: bool
    ref_id: str
    stripe_id: str
    shard_index: int
    reason: str
    message: str
    usable_count: int
    worst_case_survivors: int
    reconstructable: bool
    one_fault_safe: bool
    bytes_reclaimed: int = 0
