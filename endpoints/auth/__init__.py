"""
Authentication package.

Re-exports the public API from :mod:`endpoints.auth.auth` so that existing
``from endpoints.auth import X`` imports keep working without changes.
"""
from endpoints.auth.auth import *  # noqa: F401,F403
from endpoints.auth.auth import __all__  # noqa: F401
