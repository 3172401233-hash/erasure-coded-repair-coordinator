import unittest
from concurrent.futures import ThreadPoolExecutor

from erasure_repair_coordinator import (
    FencingError,
    InvalidStateError,
    RepairKind,
    RepairStatus,
    VerificationError,
)
from tests.support import (
    add_replacement_disk,
    build_cluster,
    complete_repair,
    make_demand,
    stage_candidate,
)


class ProtocolTests(unittest.TestCase):
    def test_concurrent_duplicate_requests_have_one_owner(self):
        coordinator, _, _ = build_cluster(k=4, m=2)
        demand = make_demand(0, kind=RepairKind.SCRUB)
        with ThreadPoolExecutor(max_workers=16) as pool:
            generations = list(pool.map(lambda _: coordinator.request_repair(demand), range(16)))
        self.assertEqual(len({generation.generation_id for generation in generations}), 1)
        self.assertEqual(len(coordinator.active_repairs()), 1)
        self.assertEqual(coordinator.metrics.duplicate_requests, 15)

        generation = generations[0]
        stage_candidate(coordinator, generation)
        reference = complete_repair(coordinator, generation)
        self.assertEqual(reference.generation, generation.epoch)
        self.assertEqual(coordinator.metrics.generations_published, 1)
        self.assertFalse(coordinator.active_repairs())

    def test_unverified_candidate_cannot_replace_reference(self):
        coordinator, _, spec = build_cluster(k=4, m=2)
        old_ref = coordinator.get_stripe("stripe").refs[0]
        generation = coordinator.request_repair(make_demand(0))
        stage_candidate(coordinator, generation)

        self.assertEqual(generation.status, RepairStatus.PENDING_VERIFICATION)
        with self.assertRaises(InvalidStateError):
            coordinator.publish_generation(generation.generation_id)
        self.assertIs(coordinator.get_stripe("stripe").refs[0], old_ref)

        coordinator.verify_candidate(generation.generation_id)
        published = coordinator.publish_generation(generation.generation_id)
        stripe = coordinator.get_stripe("stripe")
        self.assertIs(stripe.refs[0], published)
        self.assertIs(stripe.previous[0], old_ref)
        self.assertEqual(stripe.refs[0].revision, old_ref.revision + 1)

    def test_failed_verification_fences_stale_generation(self):
        coordinator, _, _ = build_cluster(k=4, m=2)
        first = coordinator.request_repair(make_demand(0))
        stage_candidate(coordinator, first, checksum="sha256:broken")
        with self.assertRaises(VerificationError):
            coordinator.verify_candidate(first.generation_id)
        self.assertEqual(first.status, RepairStatus.FAILED)
        self.assertIsNone(first.candidate)

        with self.assertRaises(FencingError):
            coordinator.publish_generation(first.generation_id)

        second = coordinator.request_repair(make_demand(0))
        self.assertGreater(second.epoch, first.epoch)
        stage_candidate(coordinator, second)
        published = complete_repair(coordinator, second)
        self.assertEqual(published.generation, second.epoch)
        self.assertEqual(coordinator.metrics.verifications_failed, 1)

    def test_cancelled_generation_cannot_publish(self):
        coordinator, _, _ = build_cluster(k=4, m=2)
        generation = coordinator.request_repair(make_demand(1))
        coordinator.cancel_generation(generation.generation_id, reason="operator abort")
        with self.assertRaises(FencingError):
            coordinator.verify_candidate(generation.generation_id)
        with self.assertRaises(FencingError):
            coordinator.publish_generation(generation.generation_id)

    def test_cas_revision_rejects_stale_commit(self):
        coordinator, _, _ = build_cluster(k=4, m=2)
        generation = coordinator.request_repair(make_demand(0))
        stage_candidate(coordinator, generation)
        coordinator.verify_candidate(generation.generation_id)
        with self.assertRaises(FencingError):
            coordinator.publish_generation(
                generation.generation_id,
                expected_revision=999,
            )
        published = coordinator.publish_generation(generation.generation_id)
        self.assertEqual(published.revision, 2)

    def test_different_shards_have_independent_generations(self):
        coordinator, topology, _ = build_cluster(k=4, m=4)
        target0 = add_replacement_disk(topology, 0)
        target1 = add_replacement_disk(topology, 1)
        coordinator.inject_disk_failure("disk-0")
        coordinator.inject_disk_failure("disk-1")
        first = coordinator.request_repair(make_demand(0, target0))
        second = coordinator.request_repair(make_demand(1, target1))
        self.assertNotEqual(first.generation_id, second.generation_id)
        self.assertEqual(len(coordinator.active_repairs()), 2)

        stage_candidate(coordinator, first)
        stage_candidate(coordinator, second)
        complete_repair(coordinator, first)
        complete_repair(coordinator, second)
        report = coordinator.assess("stripe")
        self.assertEqual(report.usable_count, 8)
        self.assertTrue(report.one_fault_safe)


if __name__ == "__main__":
    unittest.main()
