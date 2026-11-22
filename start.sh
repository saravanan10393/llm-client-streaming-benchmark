#!/usr/bin/env bash
# One command to set up and start the streaming benchmark on macOS.
#
#   ./start.sh            install whatever is missing, then start the dashboard (http://127.0.0.1:8091)
#   ./start.sh --setup    only install / check dependencies
#   PORT=9000 ./start.sh  dashboard on another port (NO_OPEN=1 to not open the browser)
#
# What it ensures (each step is skipped when already present):
#   Xcode Command Line Tools  needed to compile Valkey (prompts the macOS installer if missing)
#   uv + Python 3.12          uv from astral.sh into ~/.local/bin; uv fetches Python 3.12 (.python-version) and the venv
#   Bun                       from bun.sh into ~/.bun; then `bun install` in bunserver/
#   Valkey 9.0.3              built from the official source release into ./bin (no Homebrew, no system install)
#   NATS server 2.12.15       official macOS release (SHA-256 checked) into ./bin
# Brokers are NOT started here: the dashboard starts them natively on demand
# (Valkey 127.0.0.1:6391, NATS 127.0.0.1:4224, monitor 8224; logs in results/brokers/).
set -euo pipefail
cd "$(dirname "$0")"
ROOT=$(pwd)

VALKEY_VERSION=9.0.3
NATS_VERSION=2.12.15
PORT=${PORT:-8091}
DEPS="$ROOT/.deps"   # downloads and build trees (git-ignored)
BIN="$ROOT/bin"      # broker binaries the dashboard runs (git-ignored)

say()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '    \033[32mok\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31mxx\033[0m %s\n' "$*" >&2; exit 1; }

[[ $(uname -s) == Darwin ]] || die "this script targets macOS"
case $(uname -m) in
  arm64)  ARCH=arm64 ;;
  x86_64) ARCH=amd64 ;;
  *) die "unsupported CPU: $(uname -m)" ;;
esac
mkdir -p "$DEPS" "$BIN"

# ---------------------------------------------------------------- Xcode Command Line Tools (cc, make)
say "Xcode Command Line Tools"
if ! xcode-select -p >/dev/null 2>&1 || ! command -v make >/dev/null || ! command -v cc >/dev/null; then
  xcode-select --install >/dev/null 2>&1 || true
  die "Install the Command Line Tools in the macOS dialog that just opened, then run ./start.sh again."
fi
ok "$(xcode-select -p)"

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
if ! "$BIN/valkey-server" --version 2>/dev/null | grep -q "v=$VALKEY_VERSION "; then
  src="$DEPS/valkey-$VALKEY_VERSION"
  if [[ ! -d $src ]]; then
    curl -fL --progress-bar "https://github.com/valkey-io/valkey/archive/refs/tags/$VALKEY_VERSION.tar.gz" \
      -o "$DEPS/valkey-$VALKEY_VERSION.tar.gz"
    tar -xzf "$DEPS/valkey-$VALKEY_VERSION.tar.gz" -C "$DEPS"
  fi
  echo "    compiling (about a minute)…"
  make -C "$src" -j"$(sysctl -n hw.ncpu)" BUILD_TLS=no valkey-server >"$DEPS/valkey-build.log" 2>&1 \
    || die "Valkey build failed, see $DEPS/valkey-build.log"
  cp "$src/src/valkey-server" "$BIN/valkey-server"
fi
ok "$("$BIN/valkey-server" --version | cut -d' ' -f1-3)"

# ---------------------------------------------------------------- NATS server (official release)
say "NATS server $NATS_VERSION"
if ! "$BIN/nats-server" --version 2>/dev/null | grep -q "v$NATS_VERSION\$"; then
  name="nats-server-v$NATS_VERSION-darwin-$ARCH"
  base="https://github.com/nats-io/nats-server/releases/download/v$NATS_VERSION"
  curl -fL --progress-bar "$base/$name.tar.gz" -o "$DEPS/$name.tar.gz"
  want=$(curl -fsSL "$base/SHA256SUMS" | awk -v f="$name.tar.gz" '$2 == f {print $1}')
  got=$(shasum -a 256 "$DEPS/$name.tar.gz" | cut -d' ' -f1)
  [[ -n $want && $want == "$got" ]] || die "NATS download checksum mismatch ($got vs $want)"
  tar -xzf "$DEPS/$name.tar.gz" -C "$DEPS"
  cp "$DEPS/$name/nats-server" "$BIN/nats-server"
  xattr -d com.apple.quarantine "$BIN/nats-server" 2>/dev/null || true
fi
ok "$("$BIN/nats-server" --version)"

[[ ${1:-} == --setup ]] && { say "Setup complete. Run ./start.sh to start the dashboard."; exit 0; }

# ---------------------------------------------------------------- limits + start
# 5,000 SSE clients need ~10k sockets across the load-client, app and broker processes; macOS's default is 256.
want_fds=65536
max_fds=$(sysctl -n kern.maxfilesperproc)
(( max_fds < want_fds )) && want_fds=$max_fds
ulimit -n "$want_fds" 2>/dev/null || ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
(( $(ulimit -n) >= 20000 )) || echo "    warning: open-file limit is $(ulimit -n); runs above ~2,000 clients may fail"

if lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  die "port $PORT is already in use (another dashboard?). Use PORT=<free port> ./start.sh"
fi
url="http://127.0.0.1:$PORT"
say "Dashboard on $url  (Ctrl-C to stop; brokers keep running, see README to stop them)"
[[ -z ${NO_OPEN:-} ]] && ( for _ in $(seq 60); do curl -fs "$url/api/state" >/dev/null 2>&1 && { open "$url"; exit; }; sleep 0.5; done ) &
export PORT
exec uv run --frozen python dashboard.py
