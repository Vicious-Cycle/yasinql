from __future__ import annotations

from dataclasses import dataclass
from typing import Generic, TypeVar

K = TypeVar("K")
V = TypeVar("V")


class _Node(Generic[K, V]):
    __slots__ = ("key", "value", "visited", "prev", "next")

    def __init__(self, key: K, value: V) -> None:
        self.key = key
        self.value = value
        self.visited = False
        self.prev: _Node[K, V] | None = None
        self.next: _Node[K, V] | None = None


@dataclass(slots=True)
class CacheStats:
    hits: int
    misses: int
    size: int
    capacity: int


class SieveCache(Generic[K, V]):
    """In-process O(1) SIEVE cache for hot-key point lookups."""

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("SieveCache capacity must be >= 1.")
        self._capacity = capacity
        self._map: dict[K, _Node[K, V]] = {}
        self._head: _Node[K, V] | None = None
        self._tail: _Node[K, V] | None = None
        self._hand: _Node[K, V] | None = None
        self.hits = 0
        self.misses = 0
        self.epoch = 0

    def get(self, key: K) -> V | None:
        node = self._map.get(key)
        if node is None:
            self.misses += 1
            return None
        node.visited = True
        self.hits += 1
        return node.value

    def put(self, key: K, value: V) -> None:
        node = self._map.get(key)
        if node is not None:
            node.value = value
            node.visited = True
            return

        if len(self._map) >= self._capacity:
            self._evict()

        new_node = _Node(key, value)
        self._map[key] = new_node
        self._insert_head(new_node)

    def put_if_current(self, key: K, value: V, expected_epoch: int) -> bool:
        if self.epoch != expected_epoch:
            return False
        self.put(key, value)
        return True

    def delete(self, key: K) -> bool:
        self.epoch += 1
        node = self._map.pop(key, None)
        if node is None:
            return False
        if self._hand is node:
            self._hand = node.prev
        self._unlink(node)
        return True

    def clear(self) -> None:
        self.epoch += 1
        self._map.clear()
        self._head = None
        self._tail = None
        self._hand = None

    def invalidate_where(self, predicate: Any) -> int:
        self.epoch += 1
        keys = [k for k in self._map if predicate(k)]
        for k in keys:
            self.delete(k)
        return len(keys)

    def stats(self) -> CacheStats:
        return CacheStats(
            hits=self.hits,
            misses=self.misses,
            size=len(self._map),
            capacity=self._capacity,
        )

    def _insert_head(self, node: _Node[K, V]) -> None:
        node.prev = None
        node.next = self._head
        if self._head is not None:
            self._head.prev = node
        else:
            self._tail = node
        self._head = node

    def _unlink(self, node: _Node[K, V]) -> None:
        if node.prev is not None:
            node.prev.next = node.next
        else:
            self._head = node.next
        if node.next is not None:
            node.next.prev = node.prev
        else:
            self._tail = node.prev
        node.prev = None
        node.next = None

    def _evict(self) -> None:
        obj = self._hand if self._hand is not None else self._tail
        while obj is not None and obj.visited:
            obj.visited = False
            obj = obj.prev if obj.prev is not None else self._tail
        if obj is None:
            return
        self._hand = obj.prev
        self._map.pop(obj.key, None)
        self._unlink(obj)
