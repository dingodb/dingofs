#!/bin/bash
# Self-test for scripts/lint/check_changed.py on a throwaway repo.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
git init -q . && git config user.email t@t && git config user.name t
cp "$root/.clang-format" "$root/.clang-tidy" .
printf 'int Good() { return 0; }\n' > a.cc
git add -A && git commit -qm base

expect() {  # expect <exit-code> <label> [args...]
  local want=$1 label=$2; shift 2
  set +e; python3 "$here/check_changed.py" "$@" > out.log 2>&1; local got=$?; set -e
  [ "$got" = "$want" ] || { echo "FAIL: $label (exit $got, want $want)"; cat out.log; exit 1; }
  echo "ok: $label"
}

expect 0 "no changes"
printf 'int Good() { return 0; }\nint  Bad( ){return 1;}\n' > a.cc
expect 1 "misformatted changed line"
printf 'int Good() { return 0; }\nint Bad() { return 1; }\n' > a.cc
expect 0 "formatted changed line"
printf 'int  Untracked( ){return 1;}\n' > b.cc
expect 1 "misformatted untracked file"
rm b.cc
printf 'int Good() { return 0; }\nint Bad() { return 1; }\nauto k = Helper::PrefixNext(kvs.back().key);\n' > a.cc
expect 1 "banned pattern on changed line"
grep -q "Helper::KeyNext" out.log || { echo "FAIL: banned reason missing"; exit 1; }
git checkout -q a.cc

mkdir -p build
printf '[{"directory":"%s","file":"%s/a.cc","command":"c++ -std=c++17 -c a.cc"}]\n' \
  "$tmp" "$tmp" > build/compile_commands.json
printf 'int Good() { return 0; }\nint Bad() {\n  int BadName = 1;\n  return BadName;\n}\n' > a.cc
expect 1 "naming violation on changed line"
printf 'int Good() { return 0; }\nint Bad() {\n  int good_name = 1;\n  return good_name;\n}\n' > a.cc
expect 0 "naming ok"
