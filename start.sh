#!/usr/bin/env bash
# Install native dependencies and run the existing local dashboard.
# ./start.sh               open the dashboard without starting a sweep
# ./start.sh --replicated     start the 2,500/5,000-client A/B/C sweep (C: file R1)
# ./start.sh --replicated-r3  start the same sweep with C: file R3
# ./start.sh --setup       check/install dependencies, then exit
# PORT=9000 NO_OPEN=1 ./start.sh
set -euo pipefail
cd "$(dirname "$0")"
ROOT=$(pwd)

VALKEY_VERSION=9.0.8
NATS_VERSION=2.15.0
PORT=${PORT:-8091}
DEPS="$ROOT/.deps"   # downloads and build trees (git-ignored)
BIN="$ROOT/bin"      # broker binaries the dashboard runs (git-ignored)

say()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '    \033[32mok\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31mxx\033[0m %s\n' "$*" >&2; exit 1; }

mode=${1:-}
case "$mode" in ""|--replicated|--replicated-r3|--setup) ;; *) die "usage: ./start.sh [--replicated|--replicated-r3|--setup]" ;; esac
[[ $# -le 1 ]] || die "usage: ./start.sh [--replicated|--replicated-r3|--setup]"
case $(uname -s) in
  Darwin) PLATFORM=darwin; JOBS=$(sysctl -n hw.ncpu) ;;
  Linux) PLATFORM=linux; JOBS=$(getconf _NPROCESSORS_ONLN) ;;
  *) die "unsupported operating system: $(uname -s)" ;;
esac
case $(uname -m) in
  arm64|aarch64) ARCH=arm64 ;;
  x86_64) ARCH=amd64 ;;
  *) die "unsupported CPU: $(uname -m)" ;;
esac
mkdir -p "$DEPS" "$BIN"
export PATH="$BIN:$PATH"
export UV_CACHE_DIR="${UV_CACHE_DIR:-$DEPS/uv-cache}"
export BUN_INSTALL_CACHE_DIR="${BUN_INSTALL_CACHE_DIR:-$DEPS/bun-cache}"

if [[ "$PLATFORM" == darwin ]] && ! xcode-select -p >/dev/null 2>&1; then
  xcode-select --install >/dev/null 2>&1 || true
  die "Install the Command Line Tools in the macOS dialog, then run the same command again."
fi
for dep in curl tar make cc; do
  command -v "$dep" >/dev/null || die "install $dep and rerun (required for native Valkey setup)"
done

# ---------------------------------------------------------------- uv + Python
say "uv + Python"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
if ! command -v uv >/dev/null; then
  curl -LsSf https://astral.sh/uv/install.sh | sh
  export PATH="$HOME/.local/bin:$PATH"
  command -v uv >/dev/null || die "uv install failed"
fi
uv sync --frozen --quiet   # downloads Python 3.12 (.python-version) if the machine doesn't have it
ok "$(uv --version), $(uv run --frozen python --version)"

# ---------------------------------------------------------------- Bun
say "Bun"
export PATH="$HOME/.bun/bin:$PATH"
if ! command -v bun >/dev/null; then
  curl -fsSL https://bun.sh/install | bash
  export PATH="$HOME/.bun/bin:$PATH"
  command -v bun >/dev/null || die "Bun install failed"
fi
(cd bunserver && bun install --frozen-lockfile --silent)
ok "bun $(bun --version)"

# ---------------------------------------------------------------- Valkey (built from source)
say "Valkey $VALKEY_VERSION"
if [[ ! -x "$BIN/valkey-cli" ]] || ! "$BIN/valkey-server" --version 2>/dev/null | grep -q "v=$VALKEY_VERSION "; then
  src="$DEPS/valkey-$VALKEY_VERSION"
  if [[ ! -d $src ]]; then
    curl -fL --progress-bar "https://github.com/valkey-io/valkey/archive/refs/tags/$VALKEY_VERSION.tar.gz" \
      -o "$DEPS/valkey-$VALKEY_VERSION.tar.gz"
    tar -xzf "$DEPS/valkey-$VALKEY_VERSION.tar.gz" -C "$DEPS"
  fi
  echo "    compiling (about a minute)…"
  make -C "$src" -j"$JOBS" BUILD_TLS=no MALLOC=libc valkey-server valkey-cli >"$DEPS/valkey-build.log" 2>&1 \
    || die "Valkey build failed, see $DEPS/valkey-build.log"
  cp "$src/src/valkey-server" "$src/src/valkey-cli" "$BIN/"
fi
ok "$("$BIN/valkey-server" --version | cut -d' ' -f1-3)"

# ---------------------------------------------------------------- NATS server (official release)
say "NATS server $NATS_VERSION"
if ! "$BIN/nats-server" --version 2>/dev/null | grep -q "v$NATS_VERSION\$"; then
  name="nats-server-v$NATS_VERSION-$PLATFORM-$ARCH"
  base="https://github.com/nats-io/nats-server/releases/download/v$NATS_VERSION"
  curl -fL --progress-bar "$base/$name.tar.gz" -o "$DEPS/$name.tar.gz"
  want=$(curl -fsSL "$base/SHA256SUMS" | awk -v f="$name.tar.gz" '($2 == f || $2 == "*" f) {print $1}')
  if command -v shasum >/dev/null 2>&1; then
    got=$(shasum -a 256 "$DEPS/$name.tar.gz" | cut -d' ' -f1)
  else
    got=$(sha256sum "$DEPS/$name.tar.gz" | cut -d' ' -f1)
  fi
  [[ -n $want && $want == "$got" ]] || die "NATS download checksum mismatch ($got vs $want)"
  tar -xzf "$DEPS/$name.tar.gz" -C "$DEPS"
  cp "$DEPS/$name/nats-server" "$BIN/nats-server"
  xattr -d com.apple.quarantine "$BIN/nats-server" 2>/dev/null || true
fi
ok "$("$BIN/nats-server" --version)"

[[ "$mode" == --setup ]] && { say "Setup complete. Run ./start.sh to start the dashboard."; exit 0; }

# 5,000 SSE clients require elevated descriptor limits in the app and drivers.
want_fds=65536
max_fds=$(ulimit -Hn)
if [[ "$PLATFORM" == darwin ]]; then
  kernel_max=$(sysctl -n kern.maxfilesperproc)
  (( kernel_max < want_fds )) && want_fds=$kernel_max
fi
if [[ "$max_fds" =~ ^[0-9]+$ ]] && (( max_fds < want_fds )); then want_fds=$max_fds; fi
ulimit -Sn "$want_fds" 2>/dev/null || true
soft_fds=$(ulimit -Sn)
if [[ "$soft_fds" =~ ^[0-9]+$ ]] && (( soft_fds < 10000 )); then
  echo "    warning: open-file limit is $soft_fds; 5,000-client runs may fail" >&2
fi

# Explicit mode is the only command that starts a sweep on launch.
if [[ "$mode" == --replicated || "$mode" == --replicated-r3 ]]; then
  export SSE_DASHBOARD_AUTORUN="${mode#--}"
fi
if command -v lsof >/dev/null && lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  die "port $PORT is already in use. Use PORT=<free port> ./start.sh"
fi
url="http://127.0.0.1:$PORT"
say "Dashboard on $url (Ctrl-C to stop)"
if [[ "$mode" == --replicated || "$mode" == --replicated-r3 ]]; then
  say "Starting A/B/C with three broker nodes, Python and Bun, at 2,500 and 5,000 clients."
fi
if [[ -z ${NO_OPEN:-} ]]; then
  (
    for _ in $(seq 60); do
      if curl -fs "$url/api/state" >/dev/null 2>&1; then
        if [[ "$PLATFORM" == darwin ]]; then open "$url"
        elif command -v xdg-open >/dev/null; then xdg-open "$url"
        fi
        break
      fi
      sleep 0.5
    done
  ) >/dev/null 2>&1 &
fi
export PORT
exec uv run --frozen python dashboard.py
