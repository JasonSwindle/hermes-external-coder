# Vendor

Code in this directory was **not written by this project**. It is copied verbatim so the
bridge and the caller can run without reaching into the host's shared paths, and so the
image build has a fixed input.

| file here | origin | SHA-256 |
|---|---|---|
| `pi_run.py` | `/opt/data/scripts/pi-run` | `96e53ffeb30d20ad0a262c9a6b3de1160065caf173070fc36a9699dc86f62909` |
| `mqtt/mqtt_client.py` | `/opt/data/plugins/mqtt/mqtt_client.py` | `d65b795aad2e16f07a18b30a04403f77e7a23b02319e4260246c1dbd97a91b82` |
| `mqtt/mqtt_codec.py` | `/opt/data/plugins/mqtt/mqtt_codec.py` | `e8ff428815331ec7c1ad6a4bbb3477ffc76462ae62cdba424b568e4e2a83cea0` |

The hashes were taken with `sha256sum` on the source files before the move and on the
copies here afterwards, and the two sets are identical — the move is byte-for-byte, not a
re-take. Verified 2026-12-08:

```
# before, at the origin paths
96e53ffe…  /opt/data/scripts/pi-run
d65b795a…  /opt/data/plugins/mqtt/mqtt_client.py
e8ff4288…  /opt/data/plugins/mqtt/mqtt_codec.py

# after, in this directory
96e53ffe…  vendor/pi-run
d65b795a…  vendor/mqtt/mqtt_client.py
e8ff4288…  vendor/mqtt/mqtt_codec.py
```

## Who reads what

- `pi-run` — the wrapper the bridge spawns for every job. `docker/Dockerfile` also places a
  copy at `/opt/pi-runner/pi-run`, which is what `docker/pi-runner-service.yml` names in
  `PI_RUN`. Bridge default when `PI_RUN`/`PI_RUNNER_PI_RUN` is unset is unchanged
  (`/opt/data/scripts/pi-run`), so nothing about job execution moved.
- `mqtt/mqtt_client.py`, `mqtt/mqtt_codec.py` — the house MQTT client.
  `hermes_external_coder.house` resolves the client from this directory by default
  (`<repo>/vendor/mqtt/mqtt_client.py` in a checkout, `/opt/pi-runner/vendor/mqtt/…` in the
  image) and still honours the `PI_RUNNER_MQTT_CLIENT` override. The client imports its
  sibling `mqtt_codec` relatively, so `house.load_client_module` loads it inside a synthetic
  package whose `__path__` is this directory.

## Rules

- Do not edit these files. A change belongs at the origin, then is re-copied here with new
  hashes recorded above.
- The MQTT client is clean-session only: it sets Clean Session/Clean Start unconditionally,
  cannot register a will, and refuses a CONNACK that reports a present session. Nothing
  above `house.py` may assume a durable subscription.
