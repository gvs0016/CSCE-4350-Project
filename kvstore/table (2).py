"""Custom in-memory hash table (separate chaining).

Written from scratch on purpose: the project forbids the language's built-in
dictionary/map types, so this is the index used for every key lookup.
"""


class _Node:
    """One link in a bucket's chain."""

    __slots__ = ("key", "value", "next")

    def __init__(self, key, value, nxt=None):
        self.key = key
        self.value = value
        self.next = nxt


class HashTable:
    """String-keyed hash table. Last write wins: put() replaces old values."""

    _INITIAL_BUCKETS = 16
    _MAX_LOAD = 0.75

    def __init__(self):
        self._buckets = [None] * self._INITIAL_BUCKETS
        self._size = 0

    @staticmethod
    def _hash(key):
        """FNV-1a 32-bit hash of the UTF-8 bytes of key."""
        h = 2166136261
        for byte in key.encode("utf-8"):
            h ^= byte
            h = (h * 16777619) & 0xFFFFFFFF
        return h

    def _index(self, key):
        return self._hash(key) % len(self._buckets)

    def __len__(self):
        return self._size

    def _find(self, key):
        node = self._buckets[self._index(key)]
        while node is not None:
            if node.key == key:
                return node
            node = node.next
        return None

    def get(self, key, default=None):
        """Return the value for key, or default if absent."""
        node = self._find(key)
        return default if node is None else node.value

    def contains(self, key):
        """True if key is present."""
        return self._find(key) is not None

    def put(self, key, value):
        """Insert or replace key. Returns True if the key was new."""
        node = self._find(key)
        if node is not None:
            node.value = value
            return False
        idx = self._index(key)
        self._buckets[idx] = _Node(key, value, self._buckets[idx])
        self._size += 1
        if self._size > len(self._buckets) * self._MAX_LOAD:
            self._resize()
        return True

    def delete(self, key):
        """Remove key. Returns True if it existed."""
        idx = self._index(key)
        prev = None
        node = self._buckets[idx]
        while node is not None:
            if node.key == key:
                if prev is None:
                    self._buckets[idx] = node.next
                else:
                    prev.next = node.next
                self._size -= 1
                return True
            prev, node = node, node.next
        return False

    def items(self):
        """Return a list of (key, value) pairs (arbitrary order)."""
        out = []
        for head in self._buckets:
            node = head
            while node is not None:
                out.append((node.key, node.value))
                node = node.next
        return out

    def keys(self):
        """Return a list of all keys (arbitrary order)."""
        return [k for k, _ in self.items()]

    def copy(self, copier=None):
        """Return a new table; copier (if given) is applied to each value."""
        new = HashTable()
        for key, value in self.items():
            new.put(key, value if copier is None else copier(value))
        return new

    def _resize(self):
        old = self.items()
        self._buckets = [None] * (len(self._buckets) * 2)
        self._size = 0
        for key, value in old:
            self.put(key, value)
