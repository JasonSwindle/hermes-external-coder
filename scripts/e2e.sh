#!/bin/bash
# End-to-end probe: bridge against the real broker, one refused job, then the ledger.
# Everything in one process tree so nothing depends on a session surviving between calls.
set -u
cd /opt/data/work/pi-runner || exit 1
set -a; . /opt/data/.env; set +a
export MQTT_HOST=mqtt.intra.swindle.casa MQTT_PORT=1883
export MQTT_USERNAME="$MQTT_HERMES_USER" MQTT_PASSWORD="$MQTT_HERMES_PASSWORD"
export PI_RUNNER_WORK_ROOT=/tmp/pw PI_RUNNER_STATE_DIR=/tmp/ps4
mkdir -p /tmp/pw /tmp/ps4

PY=/tmp/t1/bin/python
export PYTHONPATH="$PWD/src"
"$PY" -u -m hermes_external_coder.bridge --no-sweep --force --log-level INFO > /tmp/bridge-e2e.log 2>&1 &
BR=$!
sleep 3

echo "=== refused job, no model call ==="
timeout 30 "$PY" -m hermes_external_coder.caller --project does-not-exist --task "x" --timeout 20
echo "caller rc=$?"

echo "=== ledger ==="
"$PY" - <<'PY'
import sqlite3
c = sqlite3.connect('/tmp/ps4/ledger.db')
for row in c.execute('select job_id, state, reason from jobs order by created_at desc limit 5'):
    print(row)
PY

kill $BR 2>/dev/null
wait $BR 2>/dev/null
echo "=== bridge log ==="
tail -25 /tmp/bridge-e2e.log
