"""Put ``src/`` on sys.path so the suite imports the package without an install.

``pytest`` is run from the repository root and no ``PYTHONPATH`` is set; this is
the only thing that makes ``import hermes_external_coder`` resolve there.
"""

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
