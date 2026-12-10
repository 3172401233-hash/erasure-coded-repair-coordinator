import json
import subprocess
import sys
import unittest
from pathlib import Path

from erasure_repair_coordinator import (
    CoordinatorConfig,
    Disk,
    Health,
    Location,
    RepairCoordinator,
    StripeSpec,
    run_incident,
)
from erasure_repair_coordinator.safety import evaluate_reclaim
from erasure_repair_coordinator.topology import ClusterTopology
from tests.support import (
    MIB,
    add_replacement_disk,
    build_cluster,
    complete_repair,
    make_demand,
    stage_candidate,
)

ROOT = Path(__file__).resolve().parents[1]


class SafetyGateTests(unittest.TestCase):
    def test_pending_candidates_are_not_counted_as_available(self):
        coordinator, topology, _ = build_cluster(k=4, m=2)
        coordinator.inject_disk_failure("disk-0")
        target = add_replacement_disk(topology, 0)
        generation = coordinator.request_repair(make_demand(0, target))

        before_candidate = coordinator.assess("stripe")
        self.assertEqual(before_candidate.usable_count, 5)
        self.assertEqual(before_candidate.pending_count, 1)

        stage_candidate(coordinator, generation)
        after_candidate = coordinator.assess("stripe")
        self.assertEqual(after_candidate.usable_count, 5)
        self.assertEqual(after_candidate.pending_count, 1)
        self.assertEqual(
            coordinator.get_stripe("stripe").refs[0].location.disk_id,
            "disk-0",
        )

        complete_repair(coordinator, generation)
        after_publish = coordinator.assess("stripe")
        self.assertEqual(after_publish.usable_count, 6)
        self.assertEqual(after_publish.pending_count, 0)
        self.assertEqual(
            coordinator.get_stripe("stripe").refs[0].location.disk_id,
            "disk-0-new",
        )

    def test_reclaim_is_blocked_when_it_removes_last_reconstruction_margin(self):
        coordinator, _, _ = build_cluster(k=4, m=2)
        coordinator.inject_disk_failure("disk-0")
        coordinator.mark_health("stripe", 1, Health.CORRUPT)
        report = coordinator.assess("stripe")
        self.assertEqual(report.usable_count, 4)
        self.assertTrue(report.reconstructable)
        self.assertFalse(report.one_fault_safe)

        target_ref = coordinator.get_stripe("stripe").refs[2]
        result = coordinator.reclaim_ref(
            "stripe",
            target_ref.ref_id,
            reason="premature garbage collection",
        )
        self.assertFalse(result.allowed)
        self.assertEqual(result.usable_count, 3)
        self.assertIn(target_ref.ref_id, {
            ref.ref_id for ref in coordinator.get_stripe("stripe").refs.values()
        })
        self.assertEqual(coordinator.metrics.reclaim_blocked, 1)

    def test_reclaim_allows_stale_reference_after_redundancy_restored(self):
        coordinator, topology, _ = build_cluster(k=4, m=2)
        coordinator.inject_disk_failure("disk-0")
        coordinator.inject_disk_failure("disk-1")
        target0 = add_replacement_disk(topology, 0)
        target1 = add_replacement_disk(topology, 1)
        first = coordinator.request_repair(make_demand(0, target0))
        second = coordinator.request_repair(make_demand(1, target1))
        stage_candidate(coordinator, first)
        stage_candidate(coordinator, second)
        complete_repair(coordinator, first)
        complete_repair(coordinator, second)

        stripe = coordinator.get_stripe("stripe")
        self.assertEqual(coordinator.assess("stripe").usable_count, 6)
        stale_ref = stripe.previous[0]
        result = coordinator.reclaim_ref(
            "stripe",
            stale_ref.ref_id,
            reason="old failed disk reference",
        )
        self.assertTrue(result.allowed, result.message)
        self.assertEqual(coordinator.metrics.reclaim_allowed, 1)
        self.assertNotIn(0, stripe.previous)

    def test_domain_failure_aware_worst_case_accounting(self):
        topology = ClusterTopology()
        topology.add_domain("fd-a", name="rack-a")
        topology.add_domain("fd-b", name="rack-b")
        for disk_id, domain in [
            ("disk-a0", "fd-a"),
            ("disk-a1", "fd-a"),
            ("disk-b0", "fd-b"),
            ("disk-b1", "fd-b"),
        ]:
            topology.add_disk(Disk(disk_id, domain, capacity_bytes=64 * MIB))
        coordinator = RepairCoordinator(
            CoordinatorConfig(require_one_fault_margin=True),
            topology,
        )
        checksums = {index: f"sha256:{index}" for index in range(4)}
        spec = StripeSpec("domain-stripe", k=2, m=2, shard_size=MIB, checksums=checksums)
        placements = {
            0: Location("fd-a", "disk-a0"),
            1: Location("fd-a", "disk-a1"),
            2: Location("fd-b", "disk-b0"),
            3: Location("fd-b", "disk-b1"),
        }
        coordinator.bootstrap_stripe(spec, placements)

        healthy = coordinator.assess("domain-stripe")
        self.assertEqual(healthy.worst_case_survivors, 2)
        self.assertTrue(healthy.one_fault_safe)

        coordinator.inject_disk_failure("disk-a0")
        after_one = coordinator.assess("domain-stripe")
        self.assertEqual(after_one.usable_count, 3)
        self.assertTrue(after_one.reconstructable)
        self.assertFalse(after_one.one_fault_safe)
        self.assertEqual(after_one.worst_case_survivors, 1)
        self.assertEqual(after_one.limiting_failure, "domain:fd-b")

        coordinator.inject_disk_failure("disk-a1")
        after_two = coordinator.assess("domain-stripe")
        self.assertEqual(after_two.usable_count, 2)
        self.assertTrue(after_two.reconstructable)
        self.assertFalse(after_two.one_fault_safe)
        self.assertEqual(after_two.worst_case_survivors, 0)
        self.assertEqual(after_two.limiting_failure, "domain:fd-b")

        ref = coordinator.get_stripe("domain-stripe").refs[2]
        decision = evaluate_reclaim(
            coordinator.get_stripe("domain-stripe"),
            topology,
            ref,
            require_one_fault_margin=True,
        )
        self.assertFalse(decision.allowed)


class IncidentScenarioTests(unittest.TestCase):
    def test_full_incident_meets_safety_window_slo_and_bounds(self):
        report = run_incident()
        self.assertTrue(report.succeeded)
        self.assertEqual(report.final_usable_count, report.k + report.m)
        self.assertTrue(report.reconstructable)
        self.assertTrue(report.one_fault_safe)
        self.assertEqual(len(report.published_generation_ids), 5)
        self.assertGreaterEqual(report.blocked_reclaims, 1)
        self.assertEqual(report.allowed_reclaims, 5)
        self.assertEqual(report.duplicate_requests_coalesced, 300)
        self.assertEqual(report.pending_candidates_at_critical_point, 5)
        self.assertEqual(report.committed_count_after_second_failure, 5)
        self.assertEqual(report.naive_count_including_pending, 8)
        self.assertLessEqual(report.elapsed_seconds, report.deadline_seconds)
        self.assertGreaterEqual(report.throughput_ratio, 0.70 - 1e-12)
        self.assertLessEqual(
            report.max_background_bytes_per_tick,
            128 * MIB,
        )
        self.assertEqual(report.active_generations_after_run, 0)
        self.assertLessEqual(report.event_history_size, 512)

    def test_cli_json_reports_incident(self):
        result = subprocess.run(
            [sys.executable, "-m", "erasure_repair_coordinator", "json"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertTrue(payload["succeeded"])
        self.assertGreaterEqual(payload["throughput_ratio"], 0.70)


if __name__ == "__main__":
    unittest.main()
