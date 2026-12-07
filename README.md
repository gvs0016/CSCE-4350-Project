# CSCE 4350 Key-Value Store

Persistent, append-only key-value store in Python 3 (standard library only).

- Run: `python main.py` (commands on STDIN, results on STDOUT, data in `data.db`)
- Test: `python -m unittest discover -v`
- Lint: `flake8 .`
- Index: custom chained hash table in `kvstore/table.py` (no built-in dict/map)
- Persistence: one JSON record per line in `data.db`, fsync'd on every write, replayed at startup

Author: <YOUR NAME> (EUID: <YOUR EUID>)
