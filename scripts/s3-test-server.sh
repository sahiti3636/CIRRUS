#!/usr/bin/env bash
# Start the pinned MinIO test server for the S3 contract suite and the probes
# in tools/s3-probe/, with a throwaway data directory that is deleted on exit.
#
#   scripts/s3-test-server.sh [--source | --docker | --binary PATH] [--port N]
#
# Then, in another shell (the live contract cases are #[ignore]d):
#   CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 \
#     cargo nextest run -p cirrus-storage --features s3 --run-ignored only
#
# Why this script exists: MinIO's upstream repository is archived. Its binary
# downloads return 410, the minio/minio images on Docker Hub and quay.io are
# no longer publicly pullable (checked 2026-11-13), and the Homebrew formula is
# disabled on 2027-02-17. Every MinIO claim in docs/design.md §3.1 / §5.2 was
# observed on exactly this release, so the script only ever runs exactly this
# release, built from source at a pinned commit.
#
# Modes (default: auto = first that works of cached build, --binary from PATH
# if its commit matches, --source, --docker):
#   --source       verified 2026-12-15 on macOS arm64 (Homebrew Go 1.27.5;
#                  GOTOOLCHAIN fetched go1.24.8): contract 18/18, CLI 2/2.
#                  Build with a local Go (>= 1.21; GOTOOLCHAIN fetches go1.24.8).
#   --docker       verified 2026-12-15 (Docker 29.5.3, linux/arm64 image):
#                  contract 18/18, CLI 2/2.
#                  Build inside Docker from scripts/minio-pinned.Dockerfile;
#                  base images pinned by digest; no local Go needed.
#   --binary PATH  verified 2026-11-13 with Homebrew's build of the pinned
#                  commit. Uses an existing binary after checking that its
#                  `--version` reports the pinned commit.
set -euo pipefail

MINIO_TAG="RELEASE.2025-10-15T17-29-55Z"
MINIO_VERSION="2025-10-15T17:29:55Z"
MINIO_COMMIT="9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a"
GO_TOOLCHAIN="go1.24.8" # from the tag's go.mod `toolchain` line
GO_IMAGE="golang:1.24.8-bookworm@sha256:4ed690d6649d63c312b99a6120025ec79ce3b542968a37da53d6236c7c61a848"
RUNTIME_IMAGE="debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc"

ROOT_USER="minioadmin"
ROOT_PASSWORD="minioadmin"
PORT=9000
MODE=auto
BINARY=""
CACHE_DIR="${CIRRUS_MINIO_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/cirrus/minio-$MINIO_TAG}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

die() { echo "s3-test-server: $*" >&2; exit 1; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --source) MODE=source ;;
    --docker) MODE=docker ;;
    --binary) MODE=binary; BINARY="${2:?--binary needs a path}"; shift ;;
    --port) PORT="${2:?--port needs a number}"; shift ;;
    -h|--help) sed -n '2,29p' "$0"; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
  shift
done

ldflags() {
  printf '%s' "-s -w" \
    " -X github.com/minio/minio/cmd.Version=$MINIO_VERSION" \
    " -X github.com/minio/minio/cmd.CopyrightYear=2025" \
    " -X github.com/minio/minio/cmd.ReleaseTag=$MINIO_TAG" \
    " -X github.com/minio/minio/cmd.CommitID=$MINIO_COMMIT" \
    " -X github.com/minio/minio/cmd.ShortCommitID=${MINIO_COMMIT:0:12}"
}

# True iff the binary reports the pinned commit.
is_pinned() { "$1" --version 2>/dev/null | grep -q "commit-id=$MINIO_COMMIT"; }

build_source() {
  command -v go >/dev/null || die "--source needs Go on PATH (or use --docker)"
  command -v git >/dev/null || die "--source needs git"
  local src="$CACHE_DIR/src"
  rm -rf "$src"
  mkdir -p "$CACHE_DIR"
  git clone --quiet --depth 1 --branch "$MINIO_TAG" https://github.com/minio/minio "$src"
  [[ "$(git -C "$src" rev-parse HEAD)" == "$MINIO_COMMIT" ]] \
    || die "tag $MINIO_TAG no longer points at $MINIO_COMMIT; refusing to build"
  (cd "$src" && CGO_ENABLED=0 GOTOOLCHAIN="$GO_TOOLCHAIN" \
     go build -trimpath -ldflags "$(ldflags)" -o "$CACHE_DIR/minio" .)
  rm -rf "$src"
  is_pinned "$CACHE_DIR/minio" || die "built binary does not report commit $MINIO_COMMIT"
}

run_native() {
  local bin="$1"
  # Fixed per-port path, wiped at start as well as on exit: a SIGKILLed run
  # (which no trap can catch) leaves at most one stale directory, and the next
  # run on that port deletes it before starting.
  local data="$CACHE_DIR/data-$PORT"
  rm -rf "$data"
  mkdir -p "$data"
  echo "s3-test-server: $("$bin" --version | head -1), data in $data (wiped at start and exit)" >&2
  echo "s3-test-server: export CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:$PORT" >&2
  MINIO_ROOT_USER="$ROOT_USER" MINIO_ROOT_PASSWORD="$ROOT_PASSWORD" \
    "$bin" server --quiet --address "127.0.0.1:$PORT" \
    --console-address "127.0.0.1:$((PORT + 1))" "$data" &
  local pid=$!
  # Stop the server and delete the data directory on Ctrl-C, TERM or exit.
  trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; rm -rf "$data"' EXIT
  trap 'exit 130' INT TERM
  wait "$pid"
}

run_docker() {
  command -v docker >/dev/null || die "--docker needs docker"
  docker info >/dev/null 2>&1 || die "the Docker daemon is not running"
  local image="cirrus-minio:$MINIO_TAG"
  docker build --quiet -t "$image" -f "$SCRIPT_DIR/minio-pinned.Dockerfile" \
    --build-arg GO_IMAGE="$GO_IMAGE" --build-arg RUNTIME_IMAGE="$RUNTIME_IMAGE" \
    --build-arg MINIO_TAG="$MINIO_TAG" --build-arg MINIO_COMMIT="$MINIO_COMMIT" \
    --build-arg MINIO_LDFLAGS="$(ldflags)" "$SCRIPT_DIR" >/dev/null
  docker run --rm "$image" --version | grep -q "commit-id=$MINIO_COMMIT" \
    || die "image does not report commit $MINIO_COMMIT"
  echo "s3-test-server: $image, data on tmpfs (deleted on exit)" >&2
  echo "s3-test-server: export CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:$PORT" >&2
  exec docker run --rm --init --tmpfs /data \
    -p "127.0.0.1:$PORT:9000" -p "127.0.0.1:$((PORT + 1)):9001" \
    -e MINIO_ROOT_USER="$ROOT_USER" -e MINIO_ROOT_PASSWORD="$ROOT_PASSWORD" \
    "$image" server --quiet /data --console-address :9001
}

case "$MODE" in
  binary)
    is_pinned "$BINARY" || die "$BINARY does not report commit-id=$MINIO_COMMIT"
    run_native "$BINARY" ;;
  source)
    is_pinned "$CACHE_DIR/minio" || build_source
    run_native "$CACHE_DIR/minio" ;;
  docker)
    run_docker ;;
  auto)
    if is_pinned "$CACHE_DIR/minio"; then run_native "$CACHE_DIR/minio"
    elif command -v minio >/dev/null && is_pinned "$(command -v minio)"; then run_native "$(command -v minio)"
    elif command -v go >/dev/null; then build_source; run_native "$CACHE_DIR/minio"
    elif command -v docker >/dev/null && docker info >/dev/null 2>&1; then run_docker
    else die "no pinned binary, no Go and no running Docker; see --help"
    fi ;;
esac
