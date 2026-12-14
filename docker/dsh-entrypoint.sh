#!/usr/bin/env bash
# Container entrypoint for the external-coder dsh lane image.
#
# Modes (first argument, default "both"):
#   both   dsh web UI in the background, bridge in the foreground (default)
#   web    resolve the listen IPv4 and exec dsh --profile web (probes)
#   bridge exec external-coder bridge (probes)
#
# dsh rejects wildcard listen addresses, so the web host is one concrete
# non-loopback IPv4 address: the single address found, or the one on
# DSH_WEB_INTERFACE when the container has more than one interface.

set -euo pipefail

MODE="${1:-both}"
case "$MODE" in
    both | web | bridge) ;;
    *)
        echo "dsh-entrypoint: unknown mode '$MODE' (use both, web, or bridge)" >&2
        exit 2
        ;;
esac

WEB_PORT=3080
WEB_PUBLIC_URL="https://dsh.intra.swindle.casa/"
WEB_TRUSTED_HOST="dsh.intra.swindle.casa"
WEB_PATCH="/opt/external-coder/share/dsh-web.patch.yml"

resolve_web_host() {
    node - <<'JS'
const os = require('node:os');

const family = (addr) => addr.family === 'IPv4' || addr.family === 4;
const isNonLoopbackIPv4 = (addr) =>
  family(addr) && !addr.internal && addr.address !== '0.0.0.0';
const addressesOn = (iface) =>
  (os.networkInterfaces()[iface] || []).filter(isNonLoopbackIPv4).map((a) => a.address);

const want = (process.env.DSH_WEB_INTERFACE || '').trim();
if (want) {
  const interfaces = os.networkInterfaces();
  if (!Object.prototype.hasOwnProperty.call(interfaces, want)) {
    console.error(
      `dsh-entrypoint: DSH_WEB_INTERFACE=${want} not found; available interfaces: ${Object.keys(interfaces).join(', ')}`,
    );
    process.exit(3);
  }
  const found = addressesOn(want);
  if (found.length !== 1) {
    console.error(
      `dsh-entrypoint: DSH_WEB_INTERFACE=${want} has ${found.length} non-loopback IPv4 addresses (${found.join(', ') || 'none'}); need exactly one`,
    );
    process.exit(3);
  }
  console.log(found[0]);
  process.exit(0);
}

const candidates = [];
for (const [iface, addrs] of Object.entries(os.networkInterfaces())) {
  for (const addr of addrs || []) {
    if (isNonLoopbackIPv4(addr)) candidates.push(`${iface}=${addr.address}`);
  }
}
if (candidates.length === 1) {
  console.log(candidates[0].slice(candidates[0].indexOf('=') + 1));
  process.exit(0);
}
if (candidates.length === 0) {
  console.error(
    'dsh-entrypoint: no non-loopback IPv4 address found; attach a network or set DSH_WEB_INTERFACE',
  );
  process.exit(3);
}
console.error(
  `dsh-entrypoint: ambiguous container IPv4 addresses (${candidates.join(', ')}); set DSH_WEB_INTERFACE to the interface to listen on`,
);
process.exit(3);
JS
}

WEB_HOST=""
if [[ "$MODE" != "bridge" ]]; then
    WEB_HOST="$(resolve_web_host)"
    echo "dsh-entrypoint: web listening on ${WEB_HOST}:${WEB_PORT}" >&2
fi

WEB_ARGS=(
    --profile web
    --patch "$WEB_PATCH"
    --no-open
    --host "$WEB_HOST"
    --port "$WEB_PORT"
    --public-url "$WEB_PUBLIC_URL"
    --trusted-host "$WEB_TRUSTED_HOST"
)
BRIDGE_ARGS=(
    bridge
    --work-root "${WORK_ROOT:-/work}"
    --state-dir "${STATE_DIR:-/state}"
)

if [[ "$MODE" == "web" ]]; then
    exec dsh "${WEB_ARGS[@]}"
fi
if [[ "$MODE" == "bridge" ]]; then
    exec external-coder "${BRIDGE_ARGS[@]}"
fi

WEB_PID=""
BRIDGE_PID=""

stop_web() {
    if [[ -n "$WEB_PID" ]] && kill -0 "$WEB_PID" 2>/dev/null; then
        kill -TERM "$WEB_PID" 2>/dev/null || true
        for _ in 1 2 3 4 5 6 7 8 9 10; do
            kill -0 "$WEB_PID" 2>/dev/null || break
            sleep 0.5
        done
        if kill -0 "$WEB_PID" 2>/dev/null; then
            kill -KILL "$WEB_PID" 2>/dev/null || true
        fi
        wait "$WEB_PID" 2>/dev/null || true
    fi
}

forward_signal() {
    local signal="$1" code="$2"
    trap - TERM INT
    if [[ -n "$BRIDGE_PID" ]] && kill -0 "$BRIDGE_PID" 2>/dev/null; then
        kill -"$signal" "$BRIDGE_PID" 2>/dev/null || true
    fi
    if [[ -n "$WEB_PID" ]] && kill -0 "$WEB_PID" 2>/dev/null; then
        kill -"$signal" "$WEB_PID" 2>/dev/null || true
    fi
    if [[ -n "$BRIDGE_PID" ]]; then
        wait "$BRIDGE_PID" 2>/dev/null || true
    fi
    stop_web
    exit "$code"
}

trap 'forward_signal TERM 143' TERM
trap 'forward_signal INT 130' INT

dsh "${WEB_ARGS[@]}" &
WEB_PID=$!

external-coder "${BRIDGE_ARGS[@]}" &
BRIDGE_PID=$!

# The bridge is the lane. If the web UI exits on its own, say so and keep the
# bridge serving; when the bridge exits, stop the web UI and exit with the
# bridge's status.
if wait -n "$BRIDGE_PID" "$WEB_PID"; then
    FIRST_RC=0
else
    FIRST_RC=$?
fi
if kill -0 "$BRIDGE_PID" 2>/dev/null; then
    echo "dsh-entrypoint: web UI exited with status ${FIRST_RC}; bridge continues" >&2
    wait "$BRIDGE_PID"
    BRIDGE_RC=$?
else
    BRIDGE_RC="$FIRST_RC"
fi
stop_web
exit "$BRIDGE_RC"
