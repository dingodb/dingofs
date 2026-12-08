#!/usr/bin/env python3
"""Keep agent instructions short and their references alive.

- AGENTS.md / CLAUDE.md stay under BUDGET bytes: anything longer belongs in
  code, a lint or a test, not prose.
- Every backticked repo path in them (and in .agents/skills/*/SKILL.md) exists.
"""
import glob
import os
import re
import subprocess
import sys

BUDGET = 1500
ROOT_DOCS = ("AGENTS.md", "CLAUDE.md")
PATH_RE = re.compile(r"`([A-Za-z0-9_.\-]+(?:/[A-Za-z0-9_.\-]+)+/?)`")


def main():
    root = subprocess.run(["git", "rev-parse", "--show-toplevel"], check=True,
                          capture_output=True, text=True).stdout.strip()
    os.chdir(root)
    errors = []
    docs = [d for d in ROOT_DOCS if os.path.exists(d)]
    for doc in docs:
        size = os.path.getsize(doc)
        if size > BUDGET:
            errors.append(f"{doc}: {size} bytes > budget {BUDGET}")
    for doc in docs + sorted(glob.glob(".agents/skills/*/SKILL.md")):
        with open(doc) as f:
            for n, line in enumerate(f, 1):
                for p in PATH_RE.findall(line):
                    if not os.path.exists(p) and not p.startswith("build/"):
                        errors.append(f"{doc}:{n}: missing path `{p}`")
    print("\n".join(errors) or f"ok: {len(docs)} root doc(s)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
