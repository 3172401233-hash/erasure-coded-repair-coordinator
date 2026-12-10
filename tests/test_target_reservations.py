import unittest

from erasure_repair_coordinator import (
    RepairKind,
    ValidationError,
    VerificationError,
)
from tests.support import (
    add_replacement_disk,
    build_cluster,
    complete_repair,
    make_demand,
    stage_candidate,
)


class TargetReservationTests(unittest.TestCase):
    def test_active_repairs_cannot_reserve_same_target_disk(self):
        coordinator, topology, _ = build_cluster(k=4, m=2)
        target = add_replacement_disk(topology, 0, suffix="shared")
        coordinator.inject_disk_failure("disk-0")

        first = coordinator.request_repair(make_demand(0, target))
        reservation_key = ("stripe", target.disk_id)
        self.assertEqual(
            coordinator.target_reservations[reservation_key],
            {0},
        )

        with self.assertRaises(ValidationError):
            coordinator.request_repair(
                make_demand(1, target, kind=RepairKind.REBALANCE)
            )
        self.assertEqual(
            coordinator.target_reservations[reservation_key],
            {0},
        )

        stage_candidate(coordinator, first, checksum="sha256:broken")
        with self.assertRaises(VerificationError):
            coordinator.verify_candidate(first.generation_id)
        self.assertNotIn(reservation_key, coordinator.target_reservations)

        second = coordinator.request_repair(
            make_demand(1, target, kind=RepairKind.REBALANCE)
        )
        self.assertEqual(
            coordinator.target_reservations[reservation_key],
            {1},
        )
        stage_candidate(coordinator, second)
        complete_repair(coordinator, second)
        self.assertNotIn(reservation_key, coordinator.target_reservations)
        self.assertEqual(
            coordinator.get_stripe("stripe").refs[1].location.disk_id,
            target.disk_id,
        )

    def test_successful_publication_transfers_reservation_to_committed_ref(self):
        coordinator, topology, _ = build_cluster(k=4, m=4)
        target = add_replacement_disk(topology, 0)
        coordinator.inject_disk_failure("disk-0")

        generation = coordinator.request_repair(make_demand(0, target))
        stage_candidate(coordinator, generation)
        reference = complete_repair(coordinator, generation)

        reservation_key = ("stripe", target.disk_id)
        self.assertNotIn(reservation_key, coordinator.target_reservations)
        self.assertIs(
            coordinator.get_stripe("stripe").refs[0],
            reference,
        )

        with self.assertRaises(ValidationError):
            coordinator.request_repair(make_demand(1, target))


if __name__ == "__main__":
    unittest.main()
