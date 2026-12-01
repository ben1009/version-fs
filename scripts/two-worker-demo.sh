#!/usr/bin/env bash
set -euo pipefail

# Reproducible two-worker Version FS CLI demo against ToyKvMetadataAuthority + DirectoryObjectStore.
# Extracted directly from versionfs-cli/tests/cli_lifecycle.rs.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

cargo build -p versionfs-service --bin versionfsd
cargo build -p versionfs-cli --bin versionfs-cli

VERSIONFSD="${ROOT_DIR}/target/debug/versionfsd"
VERSIONFS="${ROOT_DIR}/target/debug/versionfs-cli"

WORK_DIR="$(mktemp -d)"
cleanup() {
  if [[ -n "${WORKER_B_PID:-}" ]]; then kill "$WORKER_B_PID" 2>/dev/null || true; fi
  if [[ -n "${WORKER_A_PID:-}" ]]; then kill "$WORKER_A_PID" 2>/dev/null || true; fi
  if [[ -n "${SVC_PID:-}" ]]; then kill "$SVC_PID" 2>/dev/null || true; fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

META_DIR="${WORK_DIR}/svc-meta"
OBJ_DIR="${WORK_DIR}/svc-objects"
AUTH_TOKEN="demo-token"
WS_ID="11111111111111111111111111111111"
PRINCIPAL_ID="22222222222222222222222222222222"

READY_FILE="${WORK_DIR}/ready"
"$VERSIONFSD" \
  --metadata-dir "$META_DIR" \
  --object-dir "$OBJ_DIR" \
  --listen "tcp://127.0.0.1:0" \
  --auth-token "$AUTH_TOKEN" >"$READY_FILE" 2>"${WORK_DIR}/versionfsd.log" &
SVC_PID=$!

for _ in $(seq 1 50); do
  if grep -q '^READY ' "$READY_FILE" 2>/dev/null; then
    break
  fi
  sleep 0.1
done
ENDPOINT="$(sed -n 's/^READY //p' "$READY_FILE" | head -n1)"
if [[ -z "$ENDPOINT" ]]; then
  echo "versionfsd failed to become ready" >&2
  exit 1
fi
echo "Service ready at $ENDPOINT"

cli() {
  "$VERSIONFS" \
    --endpoint "$ENDPOINT" \
    --workspace-id "$WS_ID" \
    --principal-id "$PRINCIPAL_ID" \
    --auth-token "$AUTH_TOKEN" \
    "$@"
}

# 1. Create workspace.
CREATED_JSON="$(cli workspace create --capacity-bytes 131072)"
MAIN_BRANCH_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["branch"]["branch_id"])' <<<"$CREATED_JSON")"
echo "Created workspace with main branch $MAIN_BRANCH_ID"

# 2. Start Worker A.
WORKER_A_DIR="${WORK_DIR}/worker-a"
mkdir -p "$WORKER_A_DIR"
SOCK_A="${WORKER_A_DIR}/worker-a.sock"
"$VERSIONFS" \
  --endpoint "$ENDPOINT" \
  --workspace-id "$WS_ID" \
  --principal-id "$PRINCIPAL_ID" \
  --auth-token "$AUTH_TOKEN" \
  volume serve \
  --branch-id "$MAIN_BRANCH_ID" \
  --cache-dir "${WORKER_A_DIR}/cache" \
  --journal-dir "${WORKER_A_DIR}/journal" \
  --capture-dir "${WORKER_A_DIR}/capture" \
  --control-socket "$SOCK_A" >"${WORK_DIR}/worker-a.log" 2>&1 &
WORKER_A_PID=$!

for _ in $(seq 1 50); do
  [[ -S "$SOCK_A" ]] && break
  sleep 0.1
done

# 3. Write, flush, checkpoint with provenance, inspect provenance, and collect report.
DATA_HEX="$(python3 -c 'print("cafebabe" * 1024)')"
cli volume write --control-socket "$SOCK_A" --offset 0 --data-hex "$DATA_HEX" >/dev/null
cli volume flush --control-socket "$SOCK_A" >/dev/null
G1_JSON="$(cli checkpoint create --control-socket "$SOCK_A" --mode block_cut --actor agent-a --reason "two-worker-demo")"
G1_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["generation_id"])' <<<"$G1_JSON")"
echo "Published Generation G1: $G1_ID"

cli generation inspect-provenance --generation-id "$G1_ID" >/dev/null
REPORT_JSON="$(cli report collect)"
echo "Collected report: $(python3 -c 'import json,sys; d=json.load(sys.stdin); print("marked=", d["marked_objects"], "unreachable=", d["unreachable_objects"])' <<<"$REPORT_JSON")"

# 4. Detach Worker A and delete Worker A's entire local state directory.
cli volume detach --control-socket "$SOCK_A" --branch-id "$MAIN_BRANCH_ID" >/dev/null
wait "$WORKER_A_PID" || true
unset WORKER_A_PID
rm -rf "$WORKER_A_DIR"

# 5. Worker B (clean cache): fork from G1, acquire writer, attach, serve, and verify bytes at offset 0.
CAND_JSON="$(cli branch create --name worker-b --base-generation "$G1_ID")"
FORK_BRANCH_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["branch_id"])' <<<"$CAND_JSON")"
FORK_REV="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["revision"])' <<<"$CAND_JSON")"
FORK_EPOCH="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["writer_epoch"])' <<<"$CAND_JSON")"
cli writer acquire --branch-id "$FORK_BRANCH_ID" --expected-revision "$FORK_REV" --expected-writer-epoch "$FORK_EPOCH" >/dev/null
cli volume attach --branch-id "$FORK_BRANCH_ID" --expected-revision "$FORK_REV" >/dev/null
WORKER_B_DIR="${WORK_DIR}/worker-b"
mkdir -p "$WORKER_B_DIR"
SOCK_B="${WORKER_B_DIR}/worker-b.sock"
"$VERSIONFS" \
  --endpoint "$ENDPOINT" \
  --workspace-id "$WS_ID" \
  --principal-id "$PRINCIPAL_ID" \
  --auth-token "$AUTH_TOKEN" \
  volume serve \
  --branch-id "$FORK_BRANCH_ID" \
  --cache-dir "${WORKER_B_DIR}/cache" \
  --journal-dir "${WORKER_B_DIR}/journal" \
  --capture-dir "${WORKER_B_DIR}/capture" \
  --control-socket "$SOCK_B" >"${WORK_DIR}/worker-b.log" 2>&1 &
WORKER_B_PID=$!

for _ in $(seq 1 50); do
  [[ -S "$SOCK_B" ]] && break
  sleep 0.1
done

READ_JSON="$(cli volume read --control-socket "$SOCK_B" --offset 0 --length 4096)"
READ_HEX="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["data_hex"])' <<<"$READ_JSON")"
if [[ "$READ_HEX" != "$DATA_HEX" ]]; then
  echo "Worker B readback mismatch!" >&2
  exit 1
fi
cli volume detach --control-socket "$SOCK_B" --branch-id "$FORK_BRANCH_ID" >/dev/null
wait "$WORKER_B_PID" || true
unset WORKER_B_PID
echo "Two-worker demo succeeded: Worker B verified G1 bytes from clean cache."
