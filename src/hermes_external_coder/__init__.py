"""hermes-external-coder: a coding agent in its own container, fed by MQTT jobs.

``bridge`` subscribes to ``pi/jobs``, runs the wrapper in ``vendor/pi-run``, and
publishes receipts; ``caller`` is the ``mqtt-req`` command; ``ledger`` owns the
SQLite lease/spend state; ``house`` loads the house MQTT client from ``vendor/``.
"""

__all__ = ["bridge", "caller", "house", "ledger"]
