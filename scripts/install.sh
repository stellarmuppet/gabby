#!/usr/bin/env bash
# Install Gabby binaries, default config, and the user-level gabbyd.service.
#
# This script only touches Gabby-owned paths:
#   ~/.local/bin/{gabbyd,gabby}
#   $GABBY_HOME (default ~/.gabby) — existing config.toml is preserved
#   ${XDG_CONFIG_HOME:-~/.config}/systemd/user/gabbyd.service
# It never modifies loom-serve-live.service, ~/workspace systemd units, or
# model configuration. Pass --enable/--start to enable/restart gabbyd.service.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_DIR="${GABBY_BIN_DIR:-$HOME/.local/bin}"
UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
GABBY_HOME_DIR="${GABBY_HOME:-$HOME/.gabby}"
DO_BUILD=0
if [ ! -x "$ROOT/bazel-bin/bin/gabbyd" ] || [ ! -x "$ROOT/bazel-bin/bin/gabby" ]; then
    DO_BUILD=1
fi
DO_ENABLE=0
DO_START=0
for arg in "$@"; do
    case "$arg" in
        --build) DO_BUILD=1 ;;
        --no-build) DO_BUILD=0 ;;
        --enable) DO_ENABLE=1 ;;
        --start) DO_START=1 ;;
        -h|--help)
            cat <<EOF
Usage: $0 [--build|--no-build] [--enable] [--start]
Environment: GABBY_BIN_DIR (default ~/.local/bin), GABBY_HOME (default ~/.gabby),
             XDG_CONFIG_HOME (default ~/.config)
Installs only Gabby binaries/config/user unit; never touches
loom-serve-live.service or ~/workspace systemd configuration.
EOF
            exit 0
            ;;
        *) echo "install.sh: unknown option $arg" >&2; exit 2 ;;
    esac
done

if [ "$DO_BUILD" = 1 ]; then
    if [ -x /home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel ]; then
        BAZEL="${BAZEL:-/home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel}"
    else
        BAZEL="${BAZEL:-bazel}"
    fi
    (cd "$ROOT" && "$BAZEL" build //bin:gabbyd //bin:gabby)
fi
if [ ! -x "$ROOT/bazel-bin/bin/gabbyd" ] || [ ! -x "$ROOT/bazel-bin/bin/gabby" ]; then
    echo "install.sh: built binaries not found under $ROOT/bazel-bin/bin" >&2
    exit 1
fi

install -d -m 0755 "$BIN_DIR"
install -m 0755 "$ROOT/bazel-bin/bin/gabbyd" "$BIN_DIR/gabbyd"
install -m 0755 "$ROOT/bazel-bin/bin/gabby" "$BIN_DIR/gabby"
echo "installed binaries: $BIN_DIR/gabbyd, $BIN_DIR/gabby"

install -d -m 0700 "$GABBY_HOME_DIR"
if [ ! -e "$GABBY_HOME_DIR/config.toml" ]; then
    install -m 0600 "$ROOT/config.example.toml" "$GABBY_HOME_DIR/config.toml"
    echo "installed default config: $GABBY_HOME_DIR/config.toml (logical aliases -> persistent Loom stack)"
else
    echo "preserved existing config: $GABBY_HOME_DIR/config.toml"
fi
# Validate config + any existing persona datastore schemas without mutating.
GABBY_HOME="$GABBY_HOME_DIR" "$BIN_DIR/gabbyd" --home "$GABBY_HOME_DIR" --check >/dev/null

install -d -m 0755 "$UNIT_DIR"
SERVICE_TEMPLATE="$ROOT/packaging/gabbyd.service"
if [ "$BIN_DIR" = "$HOME/.local/bin" ]; then
    install -m 0644 "$SERVICE_TEMPLATE" "$UNIT_DIR/gabbyd.service"
else
    sed "s#%h/.local/bin#$BIN_DIR#g" "$SERVICE_TEMPLATE" > "$UNIT_DIR/gabbyd.service"
    chmod 0644 "$UNIT_DIR/gabbyd.service"
fi
echo "installed user unit: $UNIT_DIR/gabbyd.service"

if command -v systemctl >/dev/null 2>&1; then
    systemctl --user daemon-reload
    if [ "$DO_ENABLE" = 1 ]; then
        systemctl --user enable gabbyd.service
        echo "enabled gabbyd.service"
    fi
    if [ "$DO_START" = 1 ]; then
        systemctl --user restart gabbyd.service
        echo "started/restarted gabbyd.service (listen: http://127.0.0.1:8090/)"
    fi
else
    echo "systemctl not available; unit installed only" >&2
fi
echo "next: systemctl --user status gabbyd.service; gabby --home \"$GABBY_HOME_DIR\" status; open http://127.0.0.1:8090/"
