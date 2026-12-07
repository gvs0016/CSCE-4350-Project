"""CLI entry point: reads commands from STDIN, writes results to STDOUT."""

import shlex
import sys

from kvstore.store import Store

DB_FILE = "data.db"


def tokenize(line):
    """Split a line into tokens, honouring quotes; fall back to whitespace."""
    try:
        return shlex.split(line)
    except ValueError:
        return line.split()


def run(stream_in, stream_out, db_file=DB_FILE):
    """Process commands until EXIT or end of input."""
    store = Store(db_file)
    try:
        for line in stream_in:
            parts = tokenize(line.strip())
            if not parts:
                continue
            if parts[0].upper() == "EXIT":
                stream_out.write("OK\n")
                stream_out.flush()
                break
            for out in store.execute(parts):
                stream_out.write(out + "\n")
            stream_out.flush()
    finally:
        store.close()


if __name__ == "__main__":
    run(sys.stdin, sys.stdout)
