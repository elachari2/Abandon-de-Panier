"""Local Apache Superset configuration for PANIER ABANDON (Hardened B11).

- Disables in-memory flask-limiter that broke /health across host clock jumps on loopback.
- Re-enables Flask-Talisman security headers (CSP, X-Frame-Options, X-Content-Type-Options)
  with `force_https=False` for localhost 127.0.0.1:8088 development.
- Enables read-only SQLite connections to `/opt/lakehouse/serving/gold_bi.sqlite?mode=ro`.
- Never stores secrets in code.
"""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.getenv(
    "SQLALCHEMY_DATABASE_URI",
    "sqlite:////app/superset_home/superset.db",
)

# Local 127.0.0.1 deployment only: disable in-memory rate-limiting that broke
# /health under host clock shifts (flask-limiter MemoryStorage).
RATELIMIT_ENABLED = False

# Allow connecting to local read-only SQLite Gold serving DB mounted at /opt/lakehouse:ro
PREVENT_UNSAFE_DB_CONNECTIONS = False

# Enable Talisman HTTP security headers (CSP, X-Content-Type-Options, X-Frame-Options)
TALISMAN_ENABLED = True
TALISMAN_CONFIG = {
    "content_security_policy": {
        "base-uri": ["'self'"],
        "default-src": ["'self'"],
        "img-src": ["'self'", "blob:", "data:"],
        "worker-src": ["'self'", "blob:"],
        "connect-src": ["'self'"],
        "object-src": "'none'",
        "style-src": ["'self'", "'unsafe-inline'"],
        "script-src": ["'self'", "'unsafe-inline'", "'unsafe-eval'"],
    },
    "force_https": False,
    "session_cookie_secure": False,
    "frame_options": "SAMEORIGIN",
}
