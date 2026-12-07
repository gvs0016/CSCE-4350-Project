"""Key-value store engine: command handlers, append-only log, transactions."""

import json
import math
import os
import time

from kvstore.table import HashTable

NIL = "nil"
EMPTY = "(empty)"


class UsageError(Exception):
    """Raised by handlers for bad arguments; reported as 'ERR ...'."""


class Entry:
    """A stored value: kind is 'str', 'hash' or 'list'."""

    __slots__ = ("kind", "value", "expires")

    def __init__(self, kind, value, expires=None):
        self.kind = kind
        self.value = value
        self.expires = expires  # absolute unix time in seconds, or None

    def clone(self):
        """Deep copy (used for transaction snapshots)."""
        if self.kind == "hash":
            value = self.value.copy()
        elif self.kind == "list":
            value = list(self.value)
        else:
            value = self.value
        return Entry(self.kind, value, self.expires)


class Store:
    """Persistent KV store. Every write is appended to `path` immediately."""

    def __init__(self, path="data.db", clock=time.time):
        self.path = path
        self.clock = clock
        self.table = HashTable()
        self._tx = None  # (snapshot, pending_log_lines) while in BEGIN block
        self._replaying = False
        self._load()
        self._log = open(path, "a", encoding="utf-8")

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------
    def _load(self):
        """Replay data.db to rebuild the in-memory index."""
        if not os.path.exists(self.path):
            return
        self._replaying = True
        with open(self.path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    parts = json.loads(line)
                except ValueError:
                    continue  # torn final line from a crash: ignore it
                self.execute(parts)
        self._replaying = False

    def _write(self, lines):
        self._log.write("\n".join(lines) + "\n")
        self._log.flush()
        os.fsync(self._log.fileno())

    def _record(self, *parts):
        """Log a mutation (buffered if inside a transaction)."""
        if self._replaying:
            return
        line = json.dumps(list(parts), ensure_ascii=False)
        if self._tx is not None:
            self._tx[1].append(line)
        else:
            self._write([line])

    def close(self):
        """Close the log file. An open transaction is discarded."""
        if self._tx is not None:
            self._restore(self._tx[0])
            self._tx = None
        if not self._log.closed:
            self._log.close()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def _live(self, key):
        """Return the entry for key, dropping it if it has expired."""
        entry = self.table.get(key)
        if entry is None:
            return None
        if entry.expires is not None and entry.expires <= self.clock():
            self.table.delete(key)
            return None
        return entry

    def _typed(self, key, kind):
        entry = self._live(key)
        if entry is not None and entry.kind != kind:
            raise UsageError("wrong type")
        return entry

    def _snapshot(self):
        return [(k, e.clone()) for k, e in self.table.items()]

    def _restore(self, snapshot):
        self.table = HashTable()
        for key, entry in snapshot:
            self.table.put(key, entry)

    @staticmethod
    def _need(args, low, high=None):
        high = low if high is None else high
        if len(args) < low or (high >= 0 and len(args) > high):
            raise UsageError("wrong number of arguments")

    @staticmethod
    def _int(text):
        try:
            return int(text)
        except ValueError:
            raise UsageError("value is not an integer") from None

    # ------------------------------------------------------------------
    # Dispatcher
    # ------------------------------------------------------------------
    def execute(self, parts):
        """Run one command (already split into tokens); return output lines."""
        if not parts:
            return []
        name = parts[0].lower()
        handler = getattr(self, "cmd_" + name, None) if name.isalpha() else None
        if handler is None:
            return ["ERR unknown command"]
        try:
            return handler(parts[1:])
        except UsageError as exc:
            return ["ERR " + str(exc)]

    # ------------------------------------------------------------------
    # Basic
    # ------------------------------------------------------------------
    def cmd_set(self, args):
        self._need(args, 2, -1)
        value = " ".join(args[1:])
        self.table.put(args[0], Entry("str", value))
        self._record("SET", args[0], value)
        return ["OK"]

    def cmd_get(self, args):
        self._need(args, 1)
        entry = self._typed(args[0], "str")
        return [NIL if entry is None else entry.value]

    def cmd_del(self, args):
        self._need(args, 1, -1)
        removed = 0
        for key in args:
            if self._live(key) is not None:
                self.table.delete(key)
                removed += 1
        if removed:
            self._record("DEL", *args)
        return [str(removed)]

    def cmd_exists(self, args):
        self._need(args, 1)
        return ["1" if self._live(args[0]) is not None else "0"]

    # ------------------------------------------------------------------
    # Multi-ops
    # ------------------------------------------------------------------
    def cmd_mset(self, args):
        if not args or len(args) % 2:
            raise UsageError("wrong number of arguments")
        for i in range(0, len(args), 2):
            self.table.put(args[i], Entry("str", args[i + 1]))
        self._record("MSET", *args)
        return ["OK"]

    def cmd_mget(self, args):
        self._need(args, 1, -1)
        out = []
        for key in args:
            entry = self._live(key)
            out.append(entry.value if entry and entry.kind == "str" else NIL)
        return out

    # ------------------------------------------------------------------
    # Expiration
    # ------------------------------------------------------------------
    def cmd_expire(self, args):
        self._need(args, 2)
        seconds = self._int(args[1])
        entry = self._live(args[0])
        if entry is None:
            return ["0"]
        if seconds <= 0:
            self.table.delete(args[0])
            self._record("DEL", args[0])
            return ["1"]
        stamp = self.clock() + seconds
        entry.expires = stamp
        # Log the absolute time so replay yields the same deadline.
        self._record("PEXPIREAT", args[0], str(int(stamp * 1000)))
        return ["1"]

    def cmd_pexpireat(self, args):
        self._need(args, 2)
        entry = self._live(args[0])
        if entry is None:
            return ["0"]
        entry.expires = self._int(args[1]) / 1000.0
        self._record("PEXPIREAT", args[0], args[1])
        return ["1"]

    def cmd_ttl(self, args):
        self._need(args, 1)
        entry = self._live(args[0])
        if entry is None:
            return ["-2"]
        if entry.expires is None:
            return ["-1"]
        return [str(max(0, math.ceil(entry.expires - self.clock())))]

    # ------------------------------------------------------------------
    # Range
    # ------------------------------------------------------------------
    def cmd_range(self, args):
        self._need(args, 2)
        start, end = args
        keys = [k for k in self.table.keys() if self._live(k) is not None]
        hits = sorted(k for k in keys if start <= k <= end)
        return hits if hits else [EMPTY]

    # ------------------------------------------------------------------
    # Transactions
    # ------------------------------------------------------------------
    def cmd_begin(self, args):
        self._need(args, 0)
        if self._tx is not None:
            raise UsageError("transaction already open")
        self._tx = (self._snapshot(), [])
        return ["OK"]

    def cmd_commit(self, args):
        self._need(args, 0)
        if self._tx is None:
            raise UsageError("no transaction")
        pending = self._tx[1]
        self._tx = None
        if pending:
            self._write(pending)
        return ["OK"]

    def cmd_abort(self, args):
        self._need(args, 0)
        if self._tx is None:
            raise UsageError("no transaction")
        self._restore(self._tx[0])
        self._tx = None
        return ["OK"]

    # ------------------------------------------------------------------
    # Hashes
    # ------------------------------------------------------------------
    def cmd_hset(self, args):
        self._need(args, 3, -1)
        entry = self._typed(args[0], "hash")
        if entry is None:
            entry = Entry("hash", HashTable())
            self.table.put(args[0], entry)
        value = " ".join(args[2:])
        is_new = entry.value.put(args[1], value)
        self._record("HSET", args[0], args[1], value)
        return ["1" if is_new else "0"]

    def cmd_hget(self, args):
        self._need(args, 2)
        entry = self._typed(args[0], "hash")
        if entry is None:
            return [NIL]
        return [entry.value.get(args[1], NIL)]

    def cmd_hgetall(self, args):
        self._need(args, 1)
        entry = self._typed(args[0], "hash")
        if entry is None or len(entry.value) == 0:
            return [EMPTY]
        return [f"{k} {v}" for k, v in sorted(entry.value.items())]

    # ------------------------------------------------------------------
    # Lists
    # ------------------------------------------------------------------
    def _push(self, name, args, front):
        self._need(args, 2, -1)
        entry = self._typed(args[0], "list")
        if entry is None:
            entry = Entry("list", [])
            self.table.put(args[0], entry)
        value = " ".join(args[1:])
        if front:
            entry.value.insert(0, value)
        else:
            entry.value.append(value)
        self._record(name, args[0], value)
        return [str(len(entry.value))]

    def cmd_lpush(self, args):
        return self._push("LPUSH", args, True)

    def cmd_rpush(self, args):
        return self._push("RPUSH", args, False)

    def cmd_lrange(self, args):
        self._need(args, 3)
        entry = self._typed(args[0], "list")
        if entry is None:
            return [EMPTY]
        size = len(entry.value)
        start, stop = self._int(args[1]), self._int(args[2])
        if start < 0:
            start = max(0, size + start)
        if stop < 0:
            stop = size + stop
        stop = min(stop, size - 1)
        if start > stop:
            return [EMPTY]
        return list(entry.value[start:stop + 1])

    # ------------------------------------------------------------------
    # Counters
    # ------------------------------------------------------------------
    def _bump(self, name, args, delta):
        self._need(args, 1)
        entry = self._typed(args[0], "str")
        current = 0 if entry is None else self._int(entry.value)
        new = str(current + delta)
        if entry is None:
            self.table.put(args[0], Entry("str", new))
        else:
            entry.value = new
        self._record(name, args[0])
        return [new]

    def cmd_incr(self, args):
        return self._bump("INCR", args, 1)

    def cmd_decr(self, args):
        return self._bump("DECR", args, -1)

    # ------------------------------------------------------------------
    # Management
    # ------------------------------------------------------------------
    def cmd_flushdb(self, args):
        self._need(args, 0)
        self.table = HashTable()
        self._record("FLUSHDB")
        return ["OK"]
