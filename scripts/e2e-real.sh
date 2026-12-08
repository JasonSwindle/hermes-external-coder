#!/bin/bash
# One real job through the bridge: pi actually runs, the receipt carries cost and exit.
set -u
cd /opt/data/work/pi-runner || exit 1
set -a; . /opt/data/.env; set +a
export MQTT_HOST=mqtt.intra.swindle.casa MQTT_PORT=1883
export MQTT_USERNAME="$MQTT_HERMES_USER" MQTT_PASSWORD="$MQTT_HERMES_PASSWORD"
export PI_RUNNER_WORK_ROOT=/tmp/pw PI_RUNNER_STATE_DIR=/tmp/ps5
mkdir -p /tmp/pw/demo /tmp/ps5
[ -d /tmp/pw/demo/.git ] || (cd /tmp/pw/demo && git init -q && printf 'hello\n' > README.md)

PY=/tmp/t1/bin/python
export PYTHONPATH="$PWD/src"
"$PY" -u -m hermes_external_coder.bridge --no-sweep --force --log-level INFO > /tmp/bridge-real.log 2>&1 &
BR=$!
sleep 3

echo "=== real job ==="
timeout 260 "$PY" -m hermes_external_coder.caller --project demo \
  --task "Read README.md and reply with its single line of text, then stop." \
  --tools read --timeout 180 --max-cost 0.50
echo "caller rc=$?"

echo "=== ledger ==="
"$PY" - <<'PY'
import sqlite3
c = sqlite3.connect('/tmp/ps5/ledger.db')
for row in c.execute('select state, reason, exit_code, verdict, round(cost_usd,4), tokens_in, tokens_out from jobs order by created_at desc limit 3'):
    print(row)
PY

kill $BR 2>/dev/null; wait $BR 2>/dev/null
echo "=== bridge log ==="
tail -20 /tmp/bridge-real.log
