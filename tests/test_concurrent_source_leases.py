import unittest

from erasure_repair_coordinator import FixedTickBudget, RepairScheduler
from erasure_repair_coordinator import RepairKind
from tests.support import (
    MIB,
    add_replacement_disk,
    build_cluster,
    complete_repair,
    make_demand,
    stage_candidate,
)


class ConcurrentSourceLeaseTests(unittest.TestCase):
    def test_superseded_source_reference_is_leased_until_repair_finishes(self):
        coordinator, topology, _ = build_cluster(k=4, m=2, shard_size=MIB)
        target_zero = add_replacement_disk(topology, 0)
        target_one = add_replacement_disk(topology, 1)
        coordinator.inject_disk_failure("disk-0")

        repair_zero = coordinator.request_repair(
            make_demand(0, target_zero),
            at=1.0,
        )
        old_source_one = coordinator.get_stripe("stripe").refs[1]
        self.assertIn(old_source_one.ref_id, repair_zero.source_ref_ids)
        self.assertEqual(repair_zero.source_indices, (1, 2, 3, 4))

        repair_one = coordinator.request_repair(
            make_demand(1, target_one, kind=RepairKind.REBALANCE),
            at=2.0,
        )
        stage_candidate(coordinator, repair_one, at=3.0)
        complete_repair(coordinator, repair_one, at=3.0)

        stripe = coordinator.get_stripe("stripe")
        self.assertIs(stripe.previous[1], old_source_one)

        blocked = coordinator.collect_reclaimable(at=4.0)
        self.assertEqual(len(blocked), 1)
        self.assertFalse(blocked[0].allowed)
        self.assertIn("active repair", blocked[0].message)
        self.assertIs(stripe.previous[1], old_source_one)

        scheduler = RepairScheduler(coordinator, FixedTickBudget(10 * MIB))
        used = scheduler.tick(now=5.0)
        self.assertEqual(used, repair_zero.io_cost_bytes)
        self.assertEqual(
            repair_zero.status.value,
            "pending_verification",
        )

        complete_repair(coordinator, repair_zero, at=6.0)
        reclaimed = coordinator.collect_reclaimable(at=7.0)
        self.assertEqual(len(reclaimed), 2)
        self.assertTrue(all(result.allowed for result in reclaimed))
        self.assertEqual(dict(stripe.previous), {})


if __name__ == "__main__":
    unittest.main()
