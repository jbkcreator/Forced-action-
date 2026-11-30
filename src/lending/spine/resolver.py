"""R1 1.1 identity resolution (pure): union-find over records, merge-key identifiers and existing contact ids.

Phones, emails and GHL/BatchDialer ids join records outright. An LLC name (the spec's "registered LLC entity name")
joins them only when nothing contradicts it: two groups that each carry their own phone (or each their own email) are
different people who share an LLC (partners, spouses), so they stay apart and the LLC is a link on both
(PR #487 review, option C). An LLC that ends up on one contact is a merge key; on several, a link on each.

Owners are strings: ``"id:<n>"`` for an existing contact, ``"seed:<seed_key>"`` for one the sync will create.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Hashable, Iterable, Mapping

from config.lending_contact_spine import EMAIL, ENTITY, NAME_RANK, NAMELESS_SOURCES, PHONE, PHONE_KEYED_KINDS
from src.lending.spine.identity import Identifier, SourceRecord


@dataclass(frozen=True)
class ResolvePlan:
    new_seeds: tuple[str, ...]
    identifier_owner: Mapping[Identifier, str]
    landline_links: tuple[tuple[Identifier, str], ...]
    source_owner: Mapping[str, str]
    merges: tuple[tuple[int, int], ...]
    display_name: Mapping[str, str]


class _UnionFind:
    def __init__(self) -> None:
        self.parent: dict[Hashable, Hashable] = {}

    def find(self, node: Hashable) -> Hashable:
        self.parent.setdefault(node, node)
        root = node
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[node] != root:
            self.parent[node], node = root, self.parent[node]
        return root

    def union(self, a: Hashable, b: Hashable) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[ra] = rb


def _merge_keys(record: SourceRecord, landlines: frozenset[str]) -> frozenset[Identifier]:
    """A known landline never merges; on a record with one, a GHL or BatchDialer id may stand for that line."""
    on_landline = any(i.kind == PHONE and i.value in landlines for i in record.identifiers)
    return frozenset(i for i in record.identifiers
                     if not (i.kind == PHONE and i.value in landlines)
                     and not (on_landline and i.kind in PHONE_KEYED_KINDS))


_CONFLICT_KINDS = (PHONE, EMAIL)


def _join_by_entity(uf: _UnionFind, records: list[SourceRecord], merge_keys: Mapping[str, frozenset[Identifier]]) -> None:
    """Join the groups that share an LLC unless two of them each have their own phone, or each their own email."""
    has: dict[Hashable, set[str]] = defaultdict(set)
    first_key: dict[Hashable, str] = {}
    by_entity: dict[Identifier, set[str]] = defaultdict(set)
    for record in records:
        root = uf.find(("r", record.key))
        has[root].update(i.kind for i in merge_keys[record.key] if i.kind in _CONFLICT_KINDS)
        first_key[root] = min(first_key.get(root, record.key), record.key)
        for identifier in merge_keys[record.key]:
            if identifier.kind == ENTITY:
                by_entity[identifier].add(record.key)
    for entity in sorted(by_entity):
        roots = sorted({uf.find(("r", key)) for key in by_entity[entity]}, key=lambda r: first_key[r])
        clusters: list[Hashable] = []
        for root in roots:
            for i, cluster in enumerate(clusters):
                cluster = uf.find(cluster)
                if has[cluster] & has[root]:
                    continue  # both have their own phone (or email): two people
                uf.union(root, cluster)
                merged = uf.find(root)
                has[merged] = has[cluster] | has[root]
                first_key[merged] = min(first_key[cluster], first_key[root])
                clusters[i] = merged
                break
            else:
                clusters.append(root)


def resolve(records: Iterable[SourceRecord], *, owners: Mapping[Identifier, int],
            source_owners: Mapping[str, int], landlines: frozenset[str]) -> ResolvePlan:
    merge_keys = {}
    kept: list[SourceRecord] = []
    for record in records:
        keys = _merge_keys(record, landlines)
        # a nameless row with only a landline would be one more empty contact per call to that line
        if keys or record.key in source_owners or record.source not in NAMELESS_SOURCES:
            merge_keys[record.key] = keys
            kept.append(record)
    records = kept
    uf = _UnionFind()
    for record in records:
        node = ("r", record.key)
        uf.find(node)
        for identifier in merge_keys[record.key]:
            if identifier.kind == ENTITY:
                continue  # joined below, only where nothing contradicts it
            uf.union(node, ("i", identifier))
            if identifier in owners:
                uf.union(node, ("c", owners[identifier]))
        if record.key in source_owners:
            uf.union(node, ("c", source_owners[record.key]))
    _join_by_entity(uf, records, merge_keys)

    components: dict[Hashable, list[Hashable]] = defaultdict(list)
    for node in list(uf.parent):
        components[uf.find(node)].append(node)

    owner_of_root: dict[Hashable, str] = {}
    new_seeds: list[str] = []
    merges: list[tuple[int, int]] = []
    for root, nodes in components.items():
        contact_ids = sorted(value for kind, value in nodes if kind == "c")
        if contact_ids:
            survivor = contact_ids[0]
            merges.extend((survivor, other) for other in contact_ids[1:])
            owner_of_root[root] = f"id:{survivor}"
        else:
            seed = min(value for kind, value in nodes if kind == "r")
            new_seeds.append(seed)
            owner_of_root[root] = f"seed:{seed}"

    identifier_owner: dict[Identifier, str] = {}
    source_owner: dict[str, str] = {}
    landline_links: set[tuple[Identifier, str]] = set()
    best_name: dict[str, tuple[int, str, str]] = {}
    entity_owners: dict[Identifier, set[str]] = defaultdict(set)
    for record in records:
        for identifier in merge_keys[record.key]:
            if identifier.kind == ENTITY:
                entity_owners[identifier].add(owner_of_root[uf.find(("r", record.key))])
    for record in records:
        owner = owner_of_root[uf.find(("r", record.key))]
        source_owner[record.key] = owner
        for identifier in record.identifiers:
            shared_entity = identifier.kind == ENTITY and len(entity_owners.get(identifier, ())) > 1
            if identifier in merge_keys[record.key] and not shared_entity:
                identifier_owner[identifier] = owner
            else:
                landline_links.add((identifier, owner))  # a link only: a landline, or an LLC several people share
        if record.name and record.name.strip():
            candidate = (NAME_RANK.get(record.source, len(NAME_RANK)), record.key, record.name.strip())
            if owner not in best_name or candidate < best_name[owner]:
                best_name[owner] = candidate

    return ResolvePlan(
        new_seeds=tuple(sorted(new_seeds)),
        identifier_owner=identifier_owner,
        landline_links=tuple(sorted(landline_links)),
        source_owner=source_owner,
        merges=tuple(sorted(merges)),
        display_name={owner: name for owner, (_, _, name) in best_name.items()},
    )
