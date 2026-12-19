import asyncio
import json
import sys
from dataclasses import asdict, dataclass

from crash_child import StoreLocation, open_store
from store_harness import ENTRIES, JOURNAL_VERSION

from hawser_agents import TenantRunCap
from hawser_agents.stores import Store

READY = "ready"
ACCEPTED = "accepted"
REJECTED = "rejected"


@dataclass(frozen=True)
class Race:
    store: StoreLocation
    tenant: str
    tenant_run_cap: int
    run_ids: tuple[str, ...]

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @staticmethod
    def from_json(text: str) -> "Race":
        fields = json.loads(text)
        return Race(
            store=StoreLocation(**fields["store"]),
            tenant=fields["tenant"],
            tenant_run_cap=fields["tenant_run_cap"],
            run_ids=tuple(fields["run_ids"]),
        )


async def create_outcome(store: Store, tenant: str, run_id: str) -> str:
    try:
        await store.create(
            tenant, run_id, ENTRIES, JOURNAL_VERSION, closes=False, parent=None
        )
    except TenantRunCap:
        return REJECTED
    return ACCEPTED


async def wait_for_start_signal() -> None:
    print(READY, flush=True)
    await asyncio.to_thread(sys.stdin.readline)


async def outcomes_of(race: Race) -> list[str]:
    async with open_store(race.store, tenant_run_cap=race.tenant_run_cap) as store:
        await store.load(race.tenant, race.run_ids[0])
        await wait_for_start_signal()
        creates = (
            create_outcome(store, race.tenant, run_id) for run_id in race.run_ids
        )
        return await asyncio.gather(*creates)


if __name__ == "__main__":
    print(json.dumps(asyncio.run(outcomes_of(Race.from_json(sys.argv[1])))))
