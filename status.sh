#!/usr/bin/env bash
set -eu
DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"
exec python3 -u "$DIR/fund_control.py" status "$@"
