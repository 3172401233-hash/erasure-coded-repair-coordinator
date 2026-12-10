import unittest

from erasure_repair_coordinator import (
    FixedTickBudget,
    ForegroundWorkload,
    MaintenanceWindow,
    MaintenanceWindowExceeded,
    RepairScheduler,
)
from tests.support import (
    MIB,
    add_replacement_disk,
    build_cluster,
    make_demand,
)


class BudgetAndPerformanceTests(unittest.TestCase):
    def test_fixed_budget_cannot_be_exceeded_within_tick(self):
        budget = FixedTickBudget(100)
        self.assertEqual(budget.consume(60), 60)
        self.assertEqual(budget.consume(100), 40)
        self.assertEqual(budget.used_this_tick, 100)
        budget.begin_tick()
        self.assertEqual(budget.remaining, 100)
        self.assertEqual(budget.consume(250), 100)
        self.assertEqual(budget.max_tick_used, 100)
        self.assertEqual(budget.total_used, 200)

    def test_scheduler_chunks_repair_across_budget_ticks(self):
        coordinator, topology, _ = build_cluster(k=2, m=1, shard_size=1024)
        target = add_replacement_disk(topology, 0)
        coordinator.inject_disk_failure("disk-0")
        generation = coordinator.request_repair(make_demand(0, target))
        budget = FixedTickBudget(1024)
        scheduler = RepairScheduler(coordinator, budget)

        self.assertEqual(scheduler.tick(now=1.0), 1024)
        self.assertEqual(generation.io_progress_bytes, 1024)
        self.assertEqual(generation.status.value, "rebuilding")
        self.assertIsNone(generation.candidate)

        self.assertEqual(scheduler.tick(now=2.0), 1024)
        self.assertEqual(generation.io_progress_bytes, 2048)

        self.assertEqual(scheduler.tick(now=3.0), 1024)
        self.assertEqual(generation.io_progress_bytes, generation.io_cost_bytes)
        self.assertEqual(generation.status.value, "pending_verification")
        self.assertIsNotNone(generation.candidate)
        self.assertEqual(budget.max_tick_used, 1024)
        self.assertEqual(budget.total_used, generation.io_cost_bytes)

        coordinator.verify_candidate(generation.generation_id, at=3.0)
        reference = coordinator.publish_generation(generation.generation_id, at=3.0)
        self.assertEqual(reference.location.disk_id, "disk-0-new")

    def test_foreground_slo_is_guaranteed_at_full_background_budget(self):
        workload = ForegroundWorkload(
            baseline_bps=1_000,
            tick_seconds=1.0,
            min_ratio=0.70,
        )
        delivered = workload.record_tick(background_bytes=300)
        self.assertEqual(delivered, 700)
        self.assertAlmostEqual(workload.stats.throughput_ratio, 0.70)
        self.assertTrue(workload.satisfies_slo())

        workload.record_tick(background_bytes=0)
        self.assertGreater(workload.stats.throughput_ratio, 0.70)

    def test_campaign_runner_completes_inside_window_and_slo(self):
        coordinator, topology, _ = build_cluster(k=4, m=2, shard_size=1 * MIB)
        target = add_replacement_disk(topology, 0)
        coordinator.inject_disk_failure("disk-0")
        coordinator.request_repair(make_demand(0, target))
        budget = FixedTickBudget(10 * MIB)
        scheduler = RepairScheduler(coordinator, budget)
        workload = ForegroundWorkload(baseline_bps=100 * MIB, tick_seconds=1.0)
        window = MaintenanceWindow(deadline=10.0, start=0.0)
        from erasure_repair_coordinator.scheduler import CampaignRunner

        runner = CampaignRunner(
            coordinator,
            scheduler,
            workload=workload,
            window=window,
            tick_seconds=1.0,
        )
        run = runner.run(max_ticks=20)
        self.assertEqual(run.published, 1)
        self.assertFalse(coordinator.active_repairs())
        self.assertLessEqual(run.elapsed_seconds, window.deadline)
        self.assertTrue(workload.satisfies_slo())
        self.assertLessEqual(budget.max_tick_used, 10 * MIB)

    def test_campaign_runner_raises_when_window_too_tight(self):
        coordinator, topology, _ = build_cluster(k=4, m=2, shard_size=16 * MIB)
        target = add_replacement_disk(topology, 0)
        coordinator.inject_disk_failure("disk-0")
        coordinator.request_repair(make_demand(0, target))
        budget = FixedTickBudget(1 * MIB)
        scheduler = RepairScheduler(coordinator, budget)
        window = MaintenanceWindow(deadline=0.0, start=0.0)
        from erasure_repair_coordinator.scheduler import CampaignRunner

        runner = CampaignRunner(coordinator, scheduler, window=window)
        with self.assertRaises(MaintenanceWindowExceeded):
            runner.run(max_ticks=10)
        self.assertTrue(coordinator.active_repairs())


if __name__ == "__main__":
    unittest.main()
