#!/usr/bin/env python3
"""Usage: oswal-s3-bench-spread-times.py CORPUS.jsonl SUMMARY.json

Moves rows that share primary key and event_time with an earlier row to the next free millisecond,
so that a table that deduplicates keeps every row."""
import json
import os
import re
import sys
from datetime import datetime

path, summary = sys.argv[1], json.load(open(sys.argv[2]))
end = int(datetime.fromisoformat(summary["end"].replace("Z", "+00:00")).timestamp() * 1000)
field = re.compile(r'("event_time": ?)(\d+)')
seen, moved = set(), 0
with open(path) as source, open(path + ".new", "w") as target:
    for line in source:
        row = json.loads(line)
        key, time = (row["tenant"], row["app"], row["environment"]), row["event_time"]
        # The last millisecond of the window goes down, the others go up.
        step = 1 if time < end - 1000 else -1
        free = time
        while (key, free) in seen:
            free += step
        seen.add((key, free))
        if free != time:
            moved += 1
            line, count = field.subn(lambda match: match[1] + str(free), line, count=1)
            if count != 1 or json.loads(line) != row | {"event_time": free}:
                raise ValueError(f"cannot move the event_time of {row['observation_id']}")
        target.write(line)
os.replace(path + ".new", path)
print(f"moved {moved} of {len(seen)} rows, {len({key for key, _ in seen})} keys")
