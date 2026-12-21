"""Make the repo-root modules (detector, trade_monitor, ...) importable from
tests/ regardless of where pytest is invoked."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
