#!/usr/bin/env bash
# Start a new local database; never use an existing DSN or environment file.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
dist=$(realpath "${1:?pass unpacked Corteza 2026.9.1 distribution}")
pg=$(realpath "${2:?pass a PostgreSQL 17 bin directory}")
[[ "$("$dist/bin/corteza-server" version 2>&1)" == "2026.9.1" ]]
"$pg/postgres" --version | grep -Eq ' 17\.'
work=$(mktemp -d)
cleanup(){ if [[ -n ${ctpid:-} ]]; then kill "$ctpid" 2>/dev/null || true; wait "$ctpid" 2>/dev/null || true; fi; if [[ -n ${pgpid:-} ]]; then kill "$pgpid" 2>/dev/null || true; wait "$pgpid" 2>/dev/null || true; fi; rm -rf -- "$work"; }
trap cleanup EXIT
touch "$work/s2-synthetic-only"
read -r pgport httpport < <(python3 - <<'PYPORT'
import socket
s = [socket.socket(),socket.socket()]
for x in s: x.bind(('127.0.0.1',0))
print(*(x.getsockname()[1] for x in s))
PYPORT
)
uid=$(id -un)
cd "$work"
"$pg/initdb" -D "$work/pg" --auth=trust --encoding=UTF8 --no-locale >"$work/init.log" 2>&1 || { tail -12 "$work/init.log" >&2; exit 1; }
"$pg/postgres" -D "$work/pg" -h 127.0.0.1 -p "$pgport" -c unix_socket_directories= >"$work/pg.log" 2>&1 & pgpid=$!
for ((i=0;i<80;i++)); do "$pg/pg_isready" -h 127.0.0.1 -p "$pgport" -q && break; kill -0 "$pgpid" || exit 1; sleep 0.2; done
mkdir -p "$work/files"
# Limit inherited variables to clean runtime settings. No host .env files.
clean=(env -i "PATH=$PATH" "HOME=$work" "LANG=C.UTF-8" "CORTEZA=$dist/bin/corteza-server" "PGBIN=$pg"
  "PGPORT=$pgport" "PGUSER=$uid" "DB_DSN=postgres://$uid@127.0.0.1:$pgport/postgres?sslmode=disable"
  "HTTP_ADDR=127.0.0.1:$httpport" "DOMAIN=127.0.0.1:$httpport" "HTTP_WEBAPP_ENABLED=true"
  "HTTP_WEBAPP_BASE_DIR=$dist/webapp" "CORREDOR_ENABLED=false" "STORAGE_PATH=$work/files"
  "AUTH_JWT_SECRET=$(openssl rand -hex 32)" "PROVISION_PATH=$dist/provision"
  "S2_LOCAL_FRESH_LAB=$work" "S2_LOCAL_API=http://127.0.0.1:$httpport" "BUNDLE=${BUNDLE_INPUT:?pass package install dir}" "RESULTS=$work" "OUT_DIR=$work" "VISUAL_BUSINESS=${VISUAL_BUSINESS:-0}" "VISUAL_SCREEN=${VISUAL_SCREEN:-0}" "BROWSER_BIN=${BROWSER_BIN:-}" "RENDER_OUTPUT=${RENDER_OUTPUT:-$here}")
ln -s "$dist/provision" "$work/provision"
"${clean[@]}" "$dist/bin/corteza-server" serve-api >"$work/corteza.log" 2>&1 & ctpid=$!
ready=0
for ((i=0;i<120;i++)); do if curl --noproxy '*' -fsS --max-time 1 "http://127.0.0.1:$httpport/healthcheck" >/dev/null 2>&1; then ready=1; break; fi; kill -0 "$ctpid" || exit 1; sleep 0.25; done
[[ $ready == 1 ]] || { echo "Corteza failed local health check" >&2; exit 1; }
"${clean[@]}" node "$here/import.cjs"; cp "$here/projection.cjs" "$work/projection.cjs"; cp "$here/probe.py" "$work/probe.py"; cd "$work"; node projection.cjs; PYTHONPATH="$here/.." PYTHONDONTWRITEBYTECODE=1 python3 probe.py
