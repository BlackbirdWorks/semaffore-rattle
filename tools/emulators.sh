#!/usr/bin/env bash
# Starts gopherstack and the Valkey servers the gated rows name, runs those rows and removes what it started.
# Needs docker with host networking (Linux). Valkey listens on 127.0.0.1 from port $SR_EMULATOR_PORT_BASE up.
set -euo pipefail
cd "$(dirname "$0")/.."

# gopherstack 1.10.4 and valkey 9.1, by digest
GOPHERSTACK=ghcr.io/blackbirdworks/gopherstack@sha256:2c7909f91f62c66a4440c3299067a81621ee6d42c85bb1c1b28591273664b302
VALKEY=docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e

base=${SR_EMULATOR_PORT_BASE:-27300}
prefix=sr-emulator-$$
started=()
work=$(mktemp -d)

cleanup() {
  if [ "${#started[@]}" -gt 0 ]; then docker rm -f -v "${started[@]}" >/dev/null; fi
  rm -rf "$work"
}
trap cleanup EXIT

# run <name> <docker run arguments>...
run() {
  local name=$prefix-$1
  shift
  docker run -d --name "$name" "$@" >/dev/null
  started+=("$name")
}

# valkey <name> <port> <server arguments>...
valkey() {
  local name=$1 port=$2
  shift 2
  run "$name" --network host -v "$work:/material:ro" "$VALKEY" valkey-server --bind 127.0.0.1 --save '' \
    --appendonly no --port "$port" "$@"
}

# wait_for <what> <command>...: polls the command until it succeeds
wait_for() {
  local what=$1
  shift
  for _ in $(seq 300); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "timed out waiting for $what" >&2
  return 1
}

answers() { [ "$(docker exec "$prefix-$1" valkey-cli -p "$2" ping)" = PONG ]; }
follows() { docker exec "$prefix-replica" valkey-cli -p "$1" info replication | grep -q master_link_status:up; }
formed() { docker exec "$prefix-$1" valkey-cli -p "$2" cluster info | grep -q cluster_state:ok; }

primary=$((base + 10))
replica=$((base + 11))
victim=$((base + 12))
cluster=($((base + 13)) $((base + 14)) $((base + 15)))
tls=$((base + 16))

chmod 755 "$work"
SR_VALKEY_TLS_DIR=$work cargo test --locked -p sr-valkey --test tls write_the_material_of_the_tls_server
chmod 644 "$work"/*

run s3 -p 127.0.0.1::8000 "$GOPHERSTACK"
s3=$(docker port "$prefix-s3" 8000/tcp)
s3=127.0.0.1:${s3##*:}

valkey primary "$primary"
valkey replica "$replica" --replicaof 127.0.0.1 "$primary"
valkey victim "$victim"
members=()
for index in 0 1 2; do
  # a long node timeout: a paused node is not failed over while a row looks at it
  valkey "node$index" "${cluster[$index]}" --cluster-enabled yes --cluster-node-timeout 120000
  members+=("127.0.0.1:${cluster[$index]}")
done
valkey tls 0 --tls-port "$tls" --tls-cert-file /material/server.crt --tls-key-file /material/server.key \
  --tls-ca-cert-file /material/ca.crt --tls-auth-clients no

wait_for gopherstack curl -s -o /dev/null "http://$s3/"
wait_for primary answers primary "$primary"
wait_for replica follows "$replica"
wait_for victim answers victim "$victim"
for index in 0 1 2; do wait_for "node $index" answers "node$index" "${cluster[$index]}"; done
docker exec "$prefix-node0" valkey-cli --cluster create "${members[@]}" --cluster-replicas 0 --cluster-yes >/dev/null
for index in 0 1 2; do wait_for "the cluster" formed "node$index" "${cluster[$index]}"; done
wait_for tls docker exec "$prefix-tls" valkey-cli --tls --cacert /material/ca.crt -p "$tls" ping

export SEMAFFORE_S3_EMULATOR=$s3
export SR_VALKEY_ADDR=127.0.0.1:$primary
export SR_VALKEY_REPLICA=127.0.0.1:$replica
export SR_VALKEY_CLUSTER=127.0.0.1:${cluster[0]},127.0.0.1:${cluster[1]},127.0.0.1:${cluster[2]}
export SR_VALKEY_VICTIM=127.0.0.1:$victim
export SR_VALKEY_VICTIM_ID=$prefix-victim
export SR_VALKEY_CLUSTER_VICTIM_ID=$prefix-node1
export SR_VALKEY_TLS=127.0.0.1:$tls
export SR_VALKEY_TLS_DIR=$work

# --nocapture, so that a row that skipped itself is seen: here every server is up, and a skip is a failure
log=$work/rows.log
{
  cargo test --locked -p sr-s3 -p sr-valkey -- --nocapture
  cargo test --locked -p semaffore --test emulator -- --nocapture
} 2>&1 | tee "$log"
if grep -q '^skipped:' "$log"; then
  echo "a gated row was skipped" >&2
  exit 1
fi
