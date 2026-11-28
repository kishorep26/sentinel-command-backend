"""Vercel entrypoint: the Python runtime serves the ASGI ``app`` exposed by this file.

Vercel's FastAPI support routes every path to this function and passes the original
request path through, so no rewrites are needed (a rewrite to a function path would
change the path the app sees and break routing).
"""

from app.main import app

__all__ = ["app"]
