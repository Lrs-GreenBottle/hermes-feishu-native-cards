"""Run inside the Python environment used by the Hermes checkout."""
import sys
import unittest
from pathlib import Path

import hermes_bootstrap  # noqa: F401 -- initialize Hermes runtime imports

suite = unittest.defaultTestLoader.discover(str(Path(__file__).parent / "tests"))
result = unittest.TextTestRunner(verbosity=1).run(suite)
sys.exit(not result.wasSuccessful())
