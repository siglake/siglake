#!/usr/bin/env bash
# store_rm.sh <location>: everything under a test's place in a store is deleted, by
# the store's own tool. Only a place under runs/ of a bucket is taken.
set -uo pipefail
AT="${1:?a location: s3://bucket/runs/... or gs://bucket/runs/...}"
case "$AT" in
  s3://*/runs/?*) aws s3 rm --recursive --only-show-errors "${AT:?}" ;;
  gs://*/runs/?*) gcloud storage rm --recursive --quiet "${AT:?}" > /dev/null 2>&1 || echo "nothing was deleted under $AT" ;;
  *) echo "not a test's place in a store: $AT" >&2; exit 2 ;;
esac
