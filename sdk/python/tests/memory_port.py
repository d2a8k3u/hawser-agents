import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from hawser_agents.memory import (
    MEMORY_SCHEMA_VERSION,
    MemoryFilter,
    MemoryHit,
    MemoryIdExists,
    MemoryRow,
    checked_vector,
    delete_targets,
    require_unique_ids,
)
from hawser_agents.stores.contract import MigrationReport


@dataclass(frozen=True)
class StoredItem:
    row: MemoryRow
    run_id: str | None


@dataclass
class Namespace:
    dims: int
    items: dict[str, StoredItem] = field(default_factory=dict)


def cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    dot = sum(a * b for a, b in zip(left, right, strict=True))
    return dot / (math.hypot(*left) * math.hypot(*right))


def same_json_scalar(stored: object, wanted: object) -> bool:
    return isinstance(stored, bool) == isinstance(wanted, bool) and stored == wanted


def metadata_contains(metadata: Mapping[str, object], wanted: MemoryFilter) -> bool:
    return all(
        key in metadata and same_json_scalar(metadata[key], value)
        for key, value in wanted.items()
    )


class ExactMemoryPort:
    def __init__(self) -> None:
        self._namespaces: dict[tuple[str, str], Namespace] = {}

    async def write(
        self,
        tenant: str,
        namespace: str,
        items: Sequence[MemoryRow],
        *,
        run_id: str | None,
    ) -> list[str]:
        ids = [item.id for item in items]
        if not ids:
            return ids
        require_unique_ids(ids)
        stored = self._namespaces.get((tenant, namespace))
        dims = stored.dims if stored is not None else len(items[0].vector)
        for item in items:
            checked_vector(namespace, item.vector, dims)
        held = stored.items if stored is not None else {}
        taken = [
            item.id
            for item in items
            if run_id is not None and item.id in held and held[item.id].run_id != run_id
        ]
        if taken:
            raise MemoryIdExists(taken)
        target = self._namespaces.setdefault((tenant, namespace), Namespace(dims))
        for item in items:
            target.items[item.id] = StoredItem(item, run_id)
        return ids

    async def search(
        self,
        tenant: str,
        namespace: str,
        vector: Sequence[float],
        k: int,
        filter: MemoryFilter | None,
    ) -> list[MemoryHit]:
        stored = self._namespaces.get((tenant, namespace))
        if stored is None:
            return []
        checked_vector(namespace, vector, stored.dims)
        hits = [
            MemoryHit(
                item.row.id,
                item.row.text,
                item.row.metadata,
                cosine_similarity(item.row.vector, vector),
            )
            for item in stored.items.values()
            if metadata_contains(item.row.metadata, filter or {})
        ]
        return sorted(hits, key=lambda hit: (-hit.score, hit.id))[:k]

    async def delete(
        self,
        tenant: str,
        namespace: str,
        *,
        ids: Sequence[str] | None,
        run_ids: Sequence[str] | None,
    ) -> int:
        targets = delete_targets(ids, run_ids)
        stored = self._namespaces.get((tenant, namespace))
        if stored is None:
            return 0
        wanted = set(targets.values)
        doomed = [
            item.row.id
            for item in stored.items.values()
            if (item.run_id if targets.by_run else item.row.id) in wanted
        ]
        for item_id in doomed:
            del stored.items[item_id]
        return len(doomed)

    async def migrate(self, *, dry_run: bool = False) -> MigrationReport:
        return MigrationReport(
            found=MEMORY_SCHEMA_VERSION,
            target=MEMORY_SCHEMA_VERSION,
            steps=(),
            applied=False,
        )
