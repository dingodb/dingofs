#!/usr/bin/env python3
"""Lint only the C/C++ lines changed since a base ref.

  clang-format  .clang-format on changed lines (always)
  clang-tidy    readability-identifier-naming from .clang-tidy on changed
                lines of .cc/.cpp files listed in <build-dir>/compile_commands.json
  BANNED        repo-specific patterns that agents/humans got wrong before

Usage: check_changed.py [--base REF] [--build-dir DIR]
Default base: HEAD (i.e. working-tree changes, untracked files included).
"""
import argparse
import json
import os
import re
import subprocess
import sys

CXX = (".h", ".hpp", ".cc", ".cpp")
NAMING = "readability-identifier-naming"
BANNED = [  # (regex on an added line, why)
    (r"PrefixNext\([^;]*(back\(\)|last)",
     "PrefixNext skips keys prefixed by the last one; resume scans with Helper::KeyNext"),
]


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True,
                          text=True).stdout


def changed_ranges(base):
    """{path: [(first, last), ...]} for added/modified lines vs base."""
    ranges, path = {}, None
    for line in git("diff", "-U0", "--no-color", "--diff-filter=AM", base,
                    "--", *("*" + e for e in CXX)).splitlines():
        if line.startswith("+++ "):
            path = line[6:] if line != "+++ /dev/null" else None
        m = re.match(r"@@ .* \+(\d+)(?:,(\d+))? @@", line)
        if path and m and m.group(2) != "0":
            first = int(m.group(1))
            ranges.setdefault(path, []).append(
                (first, first + int(m.group(2) or 1) - 1))
    for path in git("ls-files", "--others", "--exclude-standard").splitlines():
        if path.endswith(CXX):
            with open(path, errors="replace") as f:
                ranges[path] = [(1, max(1, sum(1 for _ in f)))]
    return ranges


def check_format(ranges):
    bad = []
    for path, rs in ranges.items():
        lines = [f"--lines={a}:{b}" for a, b in rs]
        r = subprocess.run(["clang-format", "--dry-run", "--Werror", *lines,
                            path], capture_output=True, text=True)
        if r.returncode:
            bad.append(path)
            sys.stderr.write(r.stderr)
    return bad


def check_banned(ranges):
    bad = []
    for path, rs in ranges.items():
        with open(path, errors="replace") as f:
            lines = f.read().splitlines()
        for a, b in rs:
            for n in range(a, min(b, len(lines)) + 1):
                for pat, why in BANNED:
                    if re.search(pat, lines[n - 1]):
                        print(f"{path}:{n}: {why}")
                        bad.append(path)
    return bad


def check_naming(ranges, build_dir):
    db = os.path.join(build_dir, "compile_commands.json")
    if not os.path.exists(db):
        print(f"skip naming check: {db} not found")
        return []
    with open(db) as f:
        in_db = {os.path.realpath(e["file"]) for e in json.load(f)}
    bad = []
    # shortcut: headers are only checked through no TU, lift with clang-tidy-diff if needed
    for path, rs in ranges.items():
        if os.path.realpath(path) not in in_db:
            continue
        lf = json.dumps([{"name": path, "lines": [list(r) for r in rs]}])
        r = subprocess.run(["clang-tidy", "-p", build_dir, "--quiet",
                            f"--checks=-*,{NAMING}", f"--line-filter={lf}",
                            path], capture_output=True, text=True)
        hits = [l for l in r.stdout.splitlines() if f"[{NAMING}" in l]
        if hits:
            bad.append(path)
            print("\n".join(hits))
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="HEAD")
    ap.add_argument("--build-dir", default="build")
    a = ap.parse_args()
    os.chdir(git("rev-parse", "--show-toplevel").strip())
    ranges = changed_ranges(a.base)
    bad = check_format(ranges) + check_banned(ranges) + check_naming(ranges, a.build_dir)
    if bad:
        print("FAIL:", " ".join(sorted(set(bad))))
        print("fix: clang-format -i <file>; names per .clang-tidy CheckOptions")
        return 1
    print(f"ok: {len(ranges)} changed C++ file(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
