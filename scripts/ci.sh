#!/usr/bin/env bash
# Offline-friendly checks for Gabby (Bazel + rules_rust).
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -x /home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel ]; then
    BAZEL="${BAZEL:-/home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel}"
else
    BAZEL="${BAZEL:-bazel}"
fi
"$BAZEL" test //...
