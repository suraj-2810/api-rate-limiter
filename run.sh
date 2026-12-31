#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3,11) else "API Rate Limiter requires Python 3.11 or newer.")'
if [[ ! -x .venv/bin/python ]]; then
  python3 -m venv .venv
fi
extras=demo
if [[ -n "${REDIS_URL:-}" ]]; then
  extras=demo,redis
fi
if ! .venv/bin/python -c 'import fastapi, uvicorn, os; os.getenv("REDIS_URL") and __import__("redis")' 2>/dev/null; then
  .venv/bin/python -m pip install -e ".[$extras]"
fi
exec .venv/bin/python -m uvicorn demo.app:app --host 127.0.0.1 --port "${PORT:-8000}" --no-proxy-headers
