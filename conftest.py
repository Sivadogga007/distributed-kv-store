"""Make the absorbed payments services importable under their original names.

The payments microservices were written as top-level packages (`common`,
`accounts_service`, `ledger_service`, ...). Rather than rewrite every internal
import when folding them in, we put their root on sys.path so the original
source is preserved verbatim.
"""
import os
import sys

_PAYMENTS_ROOT = os.path.join(os.path.dirname(__file__), "payments_py", "payments")
if os.path.isdir(_PAYMENTS_ROOT) and _PAYMENTS_ROOT not in sys.path:
    sys.path.insert(0, _PAYMENTS_ROOT)
