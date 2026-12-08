# DingoFS

C++17 distributed file system on bRPC/bthread. `src/mds/` metadata service, `src/client/` FUSE client, `src/blockcache/` client cache + cache node. `src/cache/` is the legacy cache server; the client no longer uses it.

- Build/test: `cmake -S . -B build -DBUILD_UNIT_TESTS=ON`, then `make -C build -j$(nproc) <target>`; gtest binaries land in `build/bin/test/` (e.g. `test_mds --gtest_filter=...`).
- Before finishing C++ changes run `python3 scripts/lint/check_changed.py` (clang-format + naming on changed lines).
- Dev cluster only: `scripts/dev-mds/redeploy.sh` to redeploy, `scripts/dev-mds/run_all_test.sh --type=unit|e2e|...` to test.
- A bug fix comes with a regression test next to the existing ones in `test/unit/`.
- Do not git commit unless asked.
