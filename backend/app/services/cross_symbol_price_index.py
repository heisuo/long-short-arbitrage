"""In-memory routing from changed contracts to affected aggregate groups."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
import re
from typing import Any


_CONTRACT_RE = re.compile(r"[A-Z0-9]{2,20}_[A-Z0-9]{2,20}\Z")


class CrossSymbolPriceIndex:
    def __init__(self) -> None:
        self._by_contract: dict[str, tuple[Any, ...]] = {}

    def replace(self, groups: Iterable[Any]) -> None:
        by_contract: dict[str, list[Any]] = defaultdict(list)
        seen: set[int] = set()
        for group in groups:
            group_id = getattr(group, "id", None)
            source = getattr(group, "source_contract", None)
            target = getattr(group, "target_contract", None)
            if type(group_id) is not int or group_id < 1:
                raise ValueError("aggregate group identity is invalid")
            if group_id in seen:
                raise ValueError("aggregate group is duplicated")
            if (
                not isinstance(source, str)
                or _CONTRACT_RE.fullmatch(source) is None
                or not isinstance(target, str)
                or _CONTRACT_RE.fullmatch(target) is None
            ):
                raise ValueError("aggregate group contract is invalid")
            seen.add(group_id)
            by_contract[source].append(group)
            if target != source:
                by_contract[target].append(group)
        self._by_contract = {
            contract: tuple(sorted(rows, key=lambda item: item.id))
            for contract, rows in by_contract.items()
        }

    def affected(self, contract: str) -> tuple[Any, ...]:
        if not isinstance(contract, str) or _CONTRACT_RE.fullmatch(contract) is None:
            raise ValueError("aggregate quote contract is invalid")
        return self._by_contract.get(contract, ())
