#!/usr/bin/env python3
"""Hadoop Streaming REDUCER - also used as the COMBINER - Task T1.

Input : lines  key <TAB> count   (sorted by key by Hadoop)
Output: one line per key  ->  key <TAB> sum(count)

Summing counts is associative and commutative, so exactly the same script can run
as a combiner (partial sums on the map side, before the shuffle) and as the final
reducer.
"""
import io
import sys


def main():
    stdin = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace", newline="")
    stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", newline="\n")

    current_key, total = None, 0

    for line in stdin:
        line = line.rstrip("\r\n")
        if not line:
            continue

        key, _, value = line.rpartition("\t")
        try:
            count = int(value)
        except ValueError:
            continue

        if key == current_key:
            total += count
        else:
            if current_key is not None:
                stdout.write(f"{current_key}\t{total}\n")
            current_key, total = key, count

    if current_key is not None:
        stdout.write(f"{current_key}\t{total}\n")
    stdout.flush()


if __name__ == "__main__":
    main()
