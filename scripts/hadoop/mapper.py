#!/usr/bin/env python3
"""Hadoop Streaming MAPPER - Task T1 (collision distribution).

Input : lines of the RAW collisions CSV (dft-road-casualty-statistics-collision-last-5-years.csv
        or one of its 100k / 250k subsets), read from stdin.
Output: one line per valid collision
            collision_year,speed_limit,collision_severity <TAB> 1

T1 rules (identical to the Pandas and PySpark RDD versions):
    2021 <= collision_year <= 2025,  speed_limit > 0,  collision_severity in {1, 2, 3}
"""
import csv
import io
import sys

# Column positions in the collisions CSV (see docs/dataset_dictionary.csv).
# Hadoop gives the header line only to the mapper that processes the first split,
# so these defaults are used by every mapper; they are refreshed from the header
# whenever a mapper happens to see it.
YEAR_I, SEV_I, SPEED_I = 1, 8, 21
VALID_SEVERITY = (1, 2, 3)


def to_int(value):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def main():
    global YEAR_I, SEV_I, SPEED_I

    # Read UTF-8 (a BOM at the start is dropped); always write "\n" (not "\r\n" on Windows)
    stdin = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8-sig", errors="replace", newline="")
    stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", newline="\n")

    valid = excluded = 0

    for row in csv.reader(stdin):
        if not row:
            continue

        # header line -> refresh column positions, emit nothing
        if row[0].lstrip("\ufeff").strip() == "collision_index":
            names = [name.lstrip("\ufeff").strip() for name in row]
            YEAR_I = names.index("collision_year")
            SEV_I = names.index("collision_severity")
            SPEED_I = names.index("speed_limit")
            continue

        try:
            year = to_int(row[YEAR_I])
            severity = to_int(row[SEV_I])
            speed = to_int(row[SPEED_I])
        except IndexError:
            excluded += 1
            continue

        if (
            year is not None and speed is not None and severity is not None
            and 2021 <= year <= 2025 and speed > 0 and severity in VALID_SEVERITY
        ):
            stdout.write(f"{year},{speed},{severity}\t1\n")
            valid += 1
        else:
            excluded += 1

    stdout.flush()

    # Custom Hadoop counters (appear in the job log under the group "T1")
    sys.stderr.write(f"reporter:counter:T1,ValidRecords,{valid}\n")
    sys.stderr.write(f"reporter:counter:T1,ExcludedRecords,{excluded}\n")
    sys.stderr.flush()


if __name__ == "__main__":
    main()
