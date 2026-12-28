#!/usr/bin/env bash
# Offline-friendly checks for Gabby (Bazel + rules_rust).
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -x /home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel ]; then
    BAZEL="${BAZEL:-/home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel}"
else
    BAZEL="${BAZEL:-bazel}"
fi

"$BAZEL" build //bin:gabbyd //bin:gabby
"$BAZEL" test //...

# Smoke-check CLI version output from the built binaries.
GABBYD_VERSION="$(./bazel-bin/bin/gabbyd --version)"
GABBY_VERSION="$(./bazel-bin/bin/gabby --version)"
case "$GABBYD_VERSION" in
    gabbyd\ 0.1.0) ;;
    *) echo "unexpected gabbyd --version output: $GABBYD_VERSION" >&2; exit 1 ;;
esac
case "$GABBY_VERSION" in
    gabby\ 0.1.0) ;;
    *) echo "unexpected gabby --version output: $GABBY_VERSION" >&2; exit 1 ;;
esac
echo "gabby CI ok: $GABBY_VERSION / $GABBYD_VERSION"
