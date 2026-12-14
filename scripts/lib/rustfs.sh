#!/usr/bin/env bash
# Shared RustFS startup for the disposable S3 test harnesses. The caller owns
# the container/network cleanup and creates the Docker network before calling.
RUSTFS_IMAGE="${GRAPH_RUSTFS_IMAGE:-rustfs/rustfs:1.0.3@sha256:9ca9559533b537d10482fe923288b676ad08f92a7069d9a17327fbae3cab688b}"
RC_IMAGE="${GRAPH_RC_IMAGE:-rustfs/rc:v0.1.36@sha256:ab024bfebee49a750ce886b4c70963ccd9ddaa03f491704a90710641d7a26699}"

start_rustfs() {
  local name="$1" network="$2" port="$3" access_key="$4" secret_key="$5"
  shift 5
  docker run --detach --name "$name" --network "$network" \
    --publish "127.0.0.1:$port:9000" \
    --env "RUSTFS_ACCESS_KEY=$access_key" \
    --env "RUSTFS_SECRET_KEY=$secret_key" \
    --env RUSTFS_VOLUMES=/data \
    --env RUSTFS_CONSOLE_ENABLE=false \
    --health-cmd 'curl -fsS http://localhost:9000/health || exit 1' \
    --health-interval 1s --health-timeout 3s --health-retries 60 \
    "$@" "$RUSTFS_IMAGE" >/dev/null

  for _ in {1..60}; do
    if [[ "$(docker inspect --format '{{.State.Health.Status}}' "$name")" == healthy ]]; then
      return 0
    fi
    sleep 1
  done
  echo "RustFS did not become healthy within 60 seconds" >&2
  docker logs "$name" >&2
  return 1
}
