from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime

from hawser_agents.core import check_tenant
from hawser_agents.providers import Providers
from hawser_agents.result import RunResult
from hawser_agents.run.inputs import ApprovalDecision
from hawser_agents.run.operations import (
    close_run,
    decide_approval,
    delete_tree,
    list_runs,
    purge_runs,
    read_run,
    resume_run,
    tree_run_ids,
)
from hawser_agents.run.tree import Tree, Wiring
from hawser_agents.stores.contract import (
    DEFAULT_PURGE_BATCH,
    DEFAULT_RUN_PAGE,
    DEFAULT_TENANT,
    RunPage,
    RunState,
    checked_purge_batch,
    purge_cutoff_ms,
    run_query,
)
from hawser_agents.tracing import RUN_FAILURES, AgentTracing, RunTracing


class TreeRuns(ABC):
    _wiring: Wiring
    _tracing: AgentTracing
    _owned_providers: tuple[Providers, ...]

    @abstractmethod
    def _run_tree(self) -> Tree: ...

    @abstractmethod
    def _tree_wirings(self) -> Sequence[Wiring]: ...

    async def resume(self, run_id: str, *, tenant: str = DEFAULT_TENANT) -> RunResult:
        return await self._traced(
            run_id,
            tenant,
            lambda tracing: resume_run(self._run_tree(), tracing, run_id, tenant),
        )

    async def approve(
        self,
        run_id: str,
        call_id: str,
        *,
        tenant: str = DEFAULT_TENANT,
        actor: str | None = None,
    ) -> RunResult:
        decision = ApprovalDecision(call_id, approved=True, actor=actor)
        return await self._decide(run_id, tenant, decision)

    async def deny(
        self,
        run_id: str,
        call_id: str,
        reason: str | None = None,
        *,
        tenant: str = DEFAULT_TENANT,
        actor: str | None = None,
    ) -> RunResult:
        decision = ApprovalDecision(call_id, approved=False, reason=reason, actor=actor)
        return await self._decide(run_id, tenant, decision)

    async def get(self, run_id: str, *, tenant: str = DEFAULT_TENANT) -> RunResult:
        return await self._traced(
            run_id,
            tenant,
            lambda tracing: read_run(self._run_tree(), tracing, run_id, tenant),
        )

    async def tree_run_ids(
        self, run_id: str, *, tenant: str = DEFAULT_TENANT
    ) -> tuple[str, ...]:
        check_tenant(tenant)
        return await tree_run_ids(self._wiring, run_id, tenant)

    async def list_runs(
        self,
        *,
        tenant: str = DEFAULT_TENANT,
        state: RunState = "all",
        root_only: bool = True,
        after: str | None = None,
        limit: int = DEFAULT_RUN_PAGE,
    ) -> RunPage:
        check_tenant(tenant)
        query = run_query(state, root_only, after, limit)
        return await list_runs(self._wiring, tenant, query)

    async def delete_tree(self, run_id: str, *, tenant: str = DEFAULT_TENANT) -> None:
        check_tenant(tenant)
        await delete_tree(self._wiring, run_id, tenant)

    async def purge_runs(
        self,
        closed_before: datetime,
        *,
        tenant: str = DEFAULT_TENANT,
        batch_size: int = DEFAULT_PURGE_BATCH,
    ) -> int:
        check_tenant(tenant)
        closed_before_ms = purge_cutoff_ms(closed_before)
        checked_batch_size = checked_purge_batch(batch_size)
        return await purge_runs(
            self._wiring, tenant, closed_before_ms, checked_batch_size
        )

    async def close_run(
        self, run_id: str, *, tenant: str = DEFAULT_TENANT, actor: str | None = None
    ) -> RunResult:
        return await self._traced(
            run_id,
            tenant,
            lambda tracing: close_run(self._run_tree(), tracing, run_id, tenant, actor),
        )

    async def aclose(self) -> None:
        for wiring in self._tree_wirings():
            await wiring.mcp.aclose()
            wiring.tool_pool.shutdown(wait=False)
        for providers in self._owned_providers:
            await providers.aclose()

    async def _decide(
        self, run_id: str, tenant: str, decision: ApprovalDecision
    ) -> RunResult:
        return await self._traced(
            run_id,
            tenant,
            lambda tracing: decide_approval(
                self._run_tree(), tracing, run_id, tenant, decision
            ),
        )

    async def _traced(
        self,
        run_id: str,
        tenant: str,
        call: Callable[[RunTracing], Awaitable[RunResult]],
    ) -> RunResult:
        check_tenant(tenant)
        tracing = self._tracing.start(run_id, tenant)
        try:
            return await call(tracing)
        except RUN_FAILURES as error:
            tracing.failed(error)
            raise
        finally:
            tracing.end()
