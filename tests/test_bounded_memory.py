import unittest

from erasure_repair_coordinator import CoordinatorConfig, RepairStatus
from tests.support import build_cluster, make_demand, stage_candidate


class BoundedMemoryTests(unittest.TestCase):
    def test_ten_thousand_duplicate_requests_create_no_extra_state(self):
        config = CoordinatorConfig(
            event_history_limit=1024,
            max_terminal_generations=64,
        )
        coordinator, _, _ = build_cluster(k=4, m=2, config=config)
        demand = make_demand(0)
        for _ in range(10_000):
            coordinator.request_repair(demand)

        self.assertEqual(len(coordinator.active), 1)
        self.assertEqual(len(coordinator.generations), 1)
        self.assertEqual(coordinator.metrics.duplicate_requests, 9_999)
        self.assertEqual(len(coordinator.events), config.event_history_limit)
        generation = next(iter(coordinator.active.values()))
        self.assertEqual(generation.coalesced_requests, 9_999)

    def test_terminal_generation_registry_is_bounded(self):
        config = CoordinatorConfig(
            event_history_limit=512,
            max_terminal_generations=16,
        )
        coordinator, _, _ = build_cluster(k=1, m=1, shard_size=1024, config=config)

        for epoch_cycle in range(50):
            generation = coordinator.request_repair(make_demand(0))
            stage_candidate(coordinator, generation, at=float(epoch_cycle))
            coordinator.verify_candidate(generation.generation_id, at=float(epoch_cycle))
            coordinator.publish_generation(
                generation.generation_id,
                at=float(epoch_cycle),
            )

        self.assertEqual(len(coordinator.terminal_ids), config.max_terminal_generations)
        self.assertLessEqual(len(coordinator.generations), config.max_terminal_generations)
        self.assertFalse(coordinator.active_repairs())
        stripe = coordinator.get_stripe("stripe")
        self.assertEqual(stripe.epochs[0], 50)

    def test_pending_verification_state_is_one_record_per_shard(self):
        config = CoordinatorConfig(event_history_limit=512, max_terminal_generations=64)
        coordinator, _, _ = build_cluster(k=4, m=4, config=config)
        generations = [
            coordinator.request_repair(make_demand(index))
            for index in range(8)
        ]
        for generation in generations:
            stage_candidate(coordinator, generation)

        self.assertEqual(coordinator.pending_verification_count(), 8)
        self.assertEqual(len(coordinator.active), 8)
        for index, generation in enumerate(generations):
            self.assertEqual(generation.status, RepairStatus.PENDING_VERIFICATION)
            self.assertIsNotNone(generation.candidate)
            for _ in range(100):
                coordinator.request_repair(make_demand(index))

        self.assertEqual(coordinator.pending_verification_count(), 8)
        self.assertEqual(len(coordinator.active), 8)
        self.assertEqual(coordinator.metrics.duplicate_requests, 800)
        for generation in generations:
            coordinator.verify_candidate(generation.generation_id)
            coordinator.publish_generation(generation.generation_id)
            self.assertIsNone(generation.candidate)


if __name__ == "__main__":
    unittest.main()
