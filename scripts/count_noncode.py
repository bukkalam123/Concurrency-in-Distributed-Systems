#!/usr/bin/env python3
"""Fence-aware line counter: counts non-code lines (outside ``` fences)."""
from __future__ import annotations

import sys


def count(path: str) -> tuple[int, int, int]:
    total = 0
    noncode = 0
    incode = 0
    in_fence = False
    with open(path) as f:
        for line in f:
            total += 1
            if line.lstrip().startswith("```"):
                in_fence = not in_fence
                noncode += 1
                continue
            if in_fence:
                incode += 1
            else:
                noncode += 1
    return total, noncode, incode


def main() -> None:
    for path in sys.argv[1:]:
        total, noncode, incode = count(path)
        status = "OK" if noncode >= 950 else "SHORT"
        print(f"{path}\n  total={total}  non-code={noncode}  code={incode}  [{status}]")
        print(f"non_code={noncode}")


if __name__ == "__main__":
    main()
