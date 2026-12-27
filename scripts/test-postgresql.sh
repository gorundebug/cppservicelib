#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/dependency-proxy-env.sh
bash scripts/test-conan-install-contract.sh

export CMAKE_BUILD_TARGET=${CMAKE_BUILD_TARGET:-servicelib_transaction_postgres_test}
export CTEST_REGEX=${CTEST_REGEX:-^$CMAKE_BUILD_TARGET$}
compose=(docker compose -f docker-compose.cmake.yml -f docker-compose.postgresql.yml)
trap '"${compose[@]}" rm --stop --force --volumes postgres >/dev/null 2>&1' EXIT
"${compose[@]}" run --build --rm test
