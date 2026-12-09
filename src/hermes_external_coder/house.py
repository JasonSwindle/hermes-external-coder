"""House MQTT plugin loader — import the plugin by path, never copy it.

The client is clean-session only: it sets Clean Session/Clean Start
unconditionally, cannot register a will, and refuses a CONNACK that reports a
present session.  Nothing above this module may assume a durable subscription.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import types
from pathlib import Path

# The client is vendored, so the default is resolved relative to this package: in the image
# ``/opt/pi-runner/src/hermes_external_coder/house.py`` finds ``/opt/pi-runner/vendor/mqtt/``,
# and a source checkout finds ``<repo>/vendor/mqtt/``. The old host plugin path is the last
# fallback for a package installed away from its vendor directory.
VENDOR_CLIENT_PATH = (Path(__file__).resolve().parents[2]
                      / "vendor" / "mqtt" / "mqtt_client.py")
LEGACY_CLIENT_PATH = "/opt/data/plugins/mqtt/mqtt_client.py"
DEFAULT_CLIENT_PATH = str(VENDOR_CLIENT_PATH)


def client_path() -> str:
    override = os.environ.get("PI_RUNNER_MQTT_CLIENT")
    if override:
        return override
    if VENDOR_CLIENT_PATH.is_file():
        return str(VENDOR_CLIENT_PATH)
    if os.path.isfile(LEGACY_CLIENT_PATH):
        return LEGACY_CLIENT_PATH
    return str(VENDOR_CLIENT_PATH)


def load_client_module(path: str | None = None):
    """Load the plugin module as a member of a synthetic package.

    ``mqtt_client`` imports its sibling ``mqtt_codec`` relatively, so loading it as a bare
    module raises "attempted relative import with no known parent package". A package whose
    ``__path__`` is the plugin directory gives the sibling import something to resolve against.
    """
    path = os.path.abspath(path or client_path())
    pkg_name = "pi_runner_house"
    if pkg_name not in sys.modules:
        pkg = types.ModuleType(pkg_name)
        pkg.__path__ = [os.path.dirname(path)]
        sys.modules[pkg_name] = pkg
    full_name = f"{pkg_name}.mqtt_client"
    existing = sys.modules.get(full_name)
    if existing is not None and getattr(existing, "__file__", None) == path:
        return existing
    spec = importlib.util.spec_from_file_location(full_name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load MQTT client from {path!r}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[full_name] = module
    spec.loader.exec_module(module)
    return module


async def connect(host: str | None = None, port: int | None = None,
                  *, protocol="3.1.1", timeout: float = 10.0):
    """Open a clean-session connection to the house broker.

    MQTT 3.1.1 is requested explicitly: the bridge and caller depend on QoS 0/1
    and retain, not on protocol-5 features, so there is no reason to negotiate 5.
    """
    module = load_client_module()
    host = host or os.environ.get("MQTT_HOST") or "127.0.0.1"
    port = int(port or os.environ.get("MQTT_PORT") or 1883)
    return await module.MqttSession.open(
        host, port, timeout=timeout, protocol=protocol,
        client_id=os.environ.get("PI_RUNNER_MQTT_CLIENT_ID") or "",
        username=os.environ.get("MQTT_USERNAME") or "",
        password=os.environ.get("MQTT_PASSWORD") or "")
