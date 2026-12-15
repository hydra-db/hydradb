#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
source "$repo/scripts/lib/rustfs.sh"
node_binary=${1:?pass the DataFusion-enabled graph-node binary}
fixture_binary=${2:?pass the datafusion_rustfs_fixture binary}
python=${PYTHON:-python3}
if ! "$python" -c 'import neo4j' >/dev/null 2>&1; then
  echo 'Install the neo4j Python driver or set PYTHON to a virtualenv with neo4j.' >&2
  exit 2
fi

scratch=$(mktemp -d "${TMPDIR:-/tmp}/datafusion-rustfs.XXXXXX")
rustfs="$(basename "$scratch" | tr '[:upper:]' '[:lower:]')"
bucket=$rustfs
access_key="local-$rustfs"
secret_key="local-secret-$rustfs"
# default.scope1.base64url(byog).base64url(test)
byog_database=default.scope1.YnlvZw.dGVzdA
# default.scope1.base64url(byog).base64url(reads)
ordered_database=default.scope1.YnlvZw.cmVhZHM
node_pid=''

stop_node() {
  if [[ -n "$node_pid" ]]; then
    kill -TERM "$node_pid" 2>/dev/null || true
    wait "$node_pid" 2>/dev/null || true
    node_pid=''
  fi
}

cleanup() {
  stop_node
  docker logs "$rustfs" > "$scratch/rustfs.log" 2>&1 || true
  docker rm -f -v "$rustfs" >/dev/null 2>&1 || true
  docker network rm "$rustfs" >/dev/null 2>&1 || true
  echo "DataFusion RustFS smoke logs: $scratch"
}
trap cleanup EXIT

docker network create "$rustfs" >/dev/null
start_rustfs "$rustfs" "$rustfs" 0 "$access_key" "$secret_key"
rustfs_endpoint="http://$(docker port "$rustfs" 9000/tcp)"
docker run --rm --network "$rustfs" --entrypoint /bin/sh "$RC_IMAGE" -c \
  'rc alias set local "http://$1:9000" "$2" "$3" >/dev/null && rc mb "local/$4" >/dev/null' \
  sh "$rustfs" "$access_key" "$secret_key" "$bucket"

storage_env=(
  "PATH=$PATH" "RUST_MIN_STACK=${RUST_MIN_STACK:-33554432}"
  CLOUD_PROVIDER=aws "AWS_ACCESS_KEY_ID=$access_key" "AWS_SECRET_ACCESS_KEY=$secret_key"
  AWS_DEFAULT_REGION=us-east-1 "AWS_ENDPOINT=$rustfs_endpoint" "AWS_BUCKET=$bucket"
  AWS_ALLOW_HTTP=true AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false AWS_EC2_METADATA_DISABLED=true
)
env -i "${storage_env[@]}" "$fixture_binary" "$byog_database" "$ordered_database"
printf '%s\n' 'local-datafusion-rustfs-smoke-only-token' > "$scratch/token"

# Keep the three ports reserved together while selecting distinct addresses.
ports=$("$python" - <<'PY'
from socket import socket

listeners = [socket() for _ in range(3)]
for listener in listeners:
    listener.bind(("127.0.0.1", 0))
print(*(listener.getsockname()[1] for listener in listeners))
PY
)
read -r bolt http admin <<< "$ports"

run_checks() {
  local phase=$1
  shift
  local cache="$scratch/$phase-cache"
  mkdir "$cache"
  local -a phase_env=("GRAPH_DATA_CACHE_DIR=$cache")
  if [[ "$phase" == read-regressions ]]; then
    phase_env+=(GRAPH_MAX_QUERY_RESULT_VERTICES=64)
  fi
  env -i "${storage_env[@]}" "${phase_env[@]}" RUST_LOG=info,hydradb_query_work=trace GRAPH_USAGE_REPORT_ENABLED=false \
    GRAPH_CYPHER_ENGINE=datafusion GRAPH_CYPHER_MUTATION_ATOMICITY=statement \
    GRAPH_NAMESPACE=smoke GRAPH_ID=default GRAPH_CELL_ID=cell-0 GRAPH_CELLS=cell-0 GRAPH_DATA_PATH=data \
    GRAPH_ALLOW_PLAINTEXT=true "GRAPH_AUTH_TOKEN_FILE=$scratch/token" \
    GRAPH_DATA_CACHE_BYTES=67108864 \
    GRAPH_NODE_ID=node-0 "GRAPH_BOLT_NODE_ADDRESSES=node-0=127.0.0.1:$bolt" \
    "GRAPH_BOLT_ADDR=127.0.0.1:$bolt" "GRAPH_ADVERTISED_BOLT_ADDR=127.0.0.1:$bolt" \
    "GRAPH_HTTP_ADDR=127.0.0.1:$http" "GRAPH_ADMIN_ADDR=127.0.0.1:$admin" \
    "$node_binary" > "$scratch/$phase-node.log" 2>&1 &
  node_pid=$!
  for ((attempt = 0; attempt < 160; attempt++)); do
    if curl -fsS "http://127.0.0.1:$admin/readyz" >/dev/null 2>&1; then
      break
    fi
    if ! kill -0 "$node_pid" 2>/dev/null; then
      cat "$scratch/$phase-node.log" >&2
      return 1
    fi
    sleep 0.25
  done
  curl -fsS "http://127.0.0.1:$admin/readyz" >/dev/null
  "$python" "$repo/scripts/datafusion_rustfs_smoke.py" --bolt-port "$bolt" --admin-port "$admin" \
    --token-file "$scratch/token" --byog-database "$byog_database" --ordered-database "$ordered_database" --node-log "$scratch/$phase-node.log" "$@"
  stop_node
}

run_checks queries
run_checks restart --readback
run_checks read-regressions --read-regressions
