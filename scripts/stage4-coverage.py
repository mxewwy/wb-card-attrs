#!/usr/bin/env python3
"""Union executable source lines across instrumented C++ unit/RPC test processes."""
import gzip
import json
import posixpath
import sys
from pathlib import Path, PurePosixPath

targets = {f"/src/core/{name}": {} for name in ("store.hpp", "service.cpp", "snapshot.cpp")}
for report in sorted(Path(sys.argv[1]).glob("*.gcov.json.gz")):
    with gzip.open(report, "rt", encoding="utf-8") as handle:
        data = json.load(handle)
    for source in data["files"]:
        path = posixpath.normpath(str(PurePosixPath(data["current_working_directory"]) / source["file"]))
        if path not in targets:
            continue
        for line in source["lines"]:
            number = line["line_number"]
            targets[path][number] = targets[path].get(number, False) or line["count"] > 0
print("Module                    Lines hit / executable  Line coverage")
for name, lines in targets.items():
    if not lines:
        raise SystemExit(f"No instrumented lines for {name}")
    hit = sum(lines.values())
    print(f"{name[5:]:26} {hit:4} / {len(lines):4}          {hit/len(lines):6.2%}")
