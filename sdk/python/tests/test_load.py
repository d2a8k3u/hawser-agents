import asyncio
import os
import subprocess

from conformance.driver import Approval, Drive, Scenario, drive_scenario, golden_path

CONCURRENT_RUNS = 1_000
LATENCY_S = 0.005
RSS_BUDGET_KIB_PER_RUN = 64
TEST_TIMEOUT_S = 120
PS_TIMEOUT_S = 10


def rss_kib() -> int:
    ps = subprocess.run(
        ["ps", "-o", "rss=", "-p", str(os.getpid())],
        capture_output=True,
        text=True,
        check=True,
        timeout=PS_TIMEOUT_S,
    )
    return int(ps.stdout.strip())


async def suspend_all_at_approval(scenario: Scenario) -> tuple[float, list[Drive]]:
    await drive_scenario(scenario, latency_s=LATENCY_S)
    baseline_kib = rss_kib()
    waiting = 0
    all_waiting = asyncio.Event()
    release = asyncio.Event()

    async def approve_after_release(call_id: str, approval: Approval) -> Approval:
        nonlocal waiting
        waiting += 1
        if waiting == CONCURRENT_RUNS:
            all_waiting.set()
        await release.wait()
        return approval

    runs = asyncio.ensure_future(
        asyncio.gather(
            *(
                drive_scenario(
                    scenario, approver=approve_after_release, latency_s=LATENCY_S
                )
                for _ in range(CONCURRENT_RUNS)
            )
        )
    )
    runs.add_done_callback(lambda _: all_waiting.set())
    await all_waiting.wait()
    if runs.done():
        await runs
        raise AssertionError("runs finished before all of them awaited approval")
    suspended_kib = rss_kib()
    release.set()
    drives = await runs
    return (suspended_kib - baseline_kib) / CONCURRENT_RUNS, drives


def test_thousand_concurrent_runs_match_golden_within_rss_budget() -> None:
    scenario = Scenario.load("approve")
    golden = golden_path("approve").read_bytes()

    kib_per_run, drives = asyncio.run(
        asyncio.wait_for(suspend_all_at_approval(scenario), TEST_TIMEOUT_S)
    )

    assert kib_per_run <= RSS_BUDGET_KIB_PER_RUN, f"{kib_per_run:.1f} KiB per run"
    assert len(drives) == CONCURRENT_RUNS
    assert all(drive.golden().encode() == golden for drive in drives)
