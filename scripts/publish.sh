#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

usage() {
  cat <<'EOF'
Usage: scripts/publish.sh [options]

Validate or publish the Rill packages in dependency order
(packages/rill first, then packages/rill_flutter).

By default the script runs a dry run for both packages.

Options:
  --dry-run          Validate both packages without publishing (default).
  --publish          Publish both packages to pub.dev.
  --force            Publish without interactive confirmation.
  --ignore-warnings  Treat pub.dev warnings as non-fatal.
  -h, --help         Show this help.
EOF
}

mode="dry-run"
extra=()

while (($# > 0)); do
  case "$1" in
    --dry-run)
      mode="dry-run"
      ;;
    --publish)
      mode="publish"
      ;;
    --force|--ignore-warnings)
      extra+=("$1")
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

if [[ "$mode" == "dry-run" ]]; then
  extra+=("--dry-run")
fi

publish_rill() {
  (
    cd "$ROOT/packages/rill"
    dart pub publish "${extra[@]}"
  )
}

publish_rill_flutter() {
  (
    cd "$ROOT/packages/rill_flutter"
    flutter pub publish "${extra[@]}"
  )
}

if [[ "$mode" == "publish" ]]; then
  publish_rill
  publish_rill_flutter
else
  status=0
  publish_rill || status=$?
  publish_rill_flutter || status=$?
  exit "$status"
fi
