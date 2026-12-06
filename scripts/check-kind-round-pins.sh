#!/usr/bin/env bash
# Keep the kind round on one upstream-tested Kubernetes/KEDA pairing. Static:
# file reads and mutation fixtures only; no kind, kubectl, Helm, or Docker.

set -euo pipefail

cd "$(dirname "$0")/.."

ROUND=scripts/kind-round.sh
UP=scripts/kind-up.sh
CLUSTER=deploy/kind/cluster.yaml
CHART=deploy/helm/siglake/Chart.yaml
DOC=deploy/kind/README.md

EXPECTED_KEDA=2.19.0
EXPECTED_PROM=77.11.1
EXPECTED_NODE=kindest/node:v1.34.11@sha256:44e222ee2132dab25ff87301682f89eb82c7880ea3a1bf543bfe9708fd08d67d
EXPECTED_SIGLAKE_KUBE='>=1.27.0-0'

fail() {
  echo "FAIL $*" >&2
  return 1
}

line_count() { printf '%s\n' "$1" | grep -c . || true; }

assignment() {
  local file=$1 name=$2
  sed -n "s/^${name}=//p" "$file"
}

check_pins() {
  local round=$1 up=$2 cluster=$3 chart=$4 doc=$5
  local keda prom image kube round_body up_body doc_body

  keda=$(assignment "$round" KEDA_CHART_VERSION)
  [[ $(line_count "$keda") == 1 && $keda == "$EXPECTED_KEDA" ]] ||
    fail "$round must pin KEDA_CHART_VERSION=$EXPECTED_KEDA (found ${keda:-none})" || return
  prom=$(assignment "$round" PROM_CHART_VERSION)
  [[ $(line_count "$prom") == 1 && $prom == "$EXPECTED_PROM" ]] ||
    fail "$round must pin PROM_CHART_VERSION=$EXPECTED_PROM (found ${prom:-none})" || return

  round_body=$(grep -vE '^[[:space:]]*(#|$)' "$round" || true)
  [[ $(printf '%s\n' "$round_body" | grep -cF -- "--version \"\$KEDA_CHART_VERSION\"" || true) == 1 ]] ||
    fail "$round must install KEDA from its single chart-version pin" || return
  [[ $(printf '%s\n' "$round_body" | grep -cF -- "--version \"\$PROM_CHART_VERSION\"" || true) == 1 ]] ||
    fail "$round must install kube-prometheus-stack from its single chart-version pin" || return
  [[ $(printf '%s\n' "$round_body" | grep -cF "\"\$ROOT/scripts/kind-up.sh\"" || true) == 1 ]] ||
    fail "$round must bootstrap exactly once through scripts/kind-up.sh" || return

  up_body=$(grep -vE '^[[:space:]]*(#|$)' "$up" || true)
  [[ $(printf '%s\n' "$up_body" | grep -cF "kind create cluster --name \"\$CLUSTER_NAME\" --config \"\$KIND_DIR/cluster.yaml\"" || true) == 1 ]] ||
    fail "$up must create the cluster from deploy/kind/cluster.yaml" || return

  image=$(sed -n 's/^[[:space:]]*image:[[:space:]]*//p' "$cluster")
  [[ $(line_count "$image") == 1 && $image == "$EXPECTED_NODE" ]] ||
    fail "$cluster must pin image $EXPECTED_NODE (found ${image:-none})" || return
  [[ $image =~ ^kindest/node:v[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$ ]] ||
    fail "$cluster node image must include an exact tag and sha256 digest" || return

  kube=$(sed -n 's/^kubeVersion:[[:space:]]*"\([^"]*\)"/\1/p' "$chart")
  [[ $(line_count "$kube") == 1 && $kube == "$EXPECTED_SIGLAKE_KUBE" ]] ||
    fail "$chart Kubernetes requirement changed from $EXPECTED_SIGLAKE_KUBE; re-evaluate the round pairing" || return

  doc_body=$(tr '\n' ' ' <"$doc")
  for fact in \
    'Kubernetes 1.34.11' \
    'KEDA chart 2.19.0' \
    'kube-prometheus-stack 77.11.1' \
    "$EXPECTED_NODE" \
    "KEDA 2.19's tested 1.32–1.34" \
    'requires Kubernetes 1.25+' \
    'Siglake chart requires 1.27+' \
    "KEDA 2.17.2 or $EXPECTED_KEDA chart"; do
    [[ $doc_body == *"$fact"* ]] ||
      fail "$doc does not record '$fact' for the effective round pins" || return
  done
}

check_pins "$ROUND" "$UP" "$CLUSTER" "$CHART" "$DOC"

fixture=$(mktemp -d "${TMPDIR:-/tmp}/siglake-kind-round-pins.XXXXXX")
trap 'rm -rf -- "$fixture"' EXIT
mkdir -p "$fixture/scripts" "$fixture/deploy/kind" "$fixture/deploy/helm/siglake"
cp "$ROUND" "$fixture/scripts/kind-round.sh"
cp "$UP" "$fixture/scripts/kind-up.sh"
cp "$CLUSTER" "$fixture/deploy/kind/cluster.yaml"
cp "$CHART" "$fixture/deploy/helm/siglake/Chart.yaml"
cp "$DOC" "$fixture/deploy/kind/README.md"

fixtures=0
mutate() {
  local name=$1 file=$2 expression=$3 want=$4
  local case_dir="$fixture/$name" out rc=0
  cp -R "$fixture/scripts" "$case_dir-scripts"
  mkdir -p "$case_dir/deploy/kind" "$case_dir/deploy/helm/siglake"
  cp "$fixture/deploy/kind/cluster.yaml" "$case_dir/deploy/kind/cluster.yaml"
  cp "$fixture/deploy/kind/README.md" "$case_dir/deploy/kind/README.md"
  cp "$fixture/deploy/helm/siglake/Chart.yaml" "$case_dir/deploy/helm/siglake/Chart.yaml"
  case "$file" in
    round) file="$case_dir-scripts/kind-round.sh" ;;
    up) file="$case_dir-scripts/kind-up.sh" ;;
    cluster) file="$case_dir/deploy/kind/cluster.yaml" ;;
    chart) file="$case_dir/deploy/helm/siglake/Chart.yaml" ;;
    doc) file="$case_dir/deploy/kind/README.md" ;;
    *) fail "unknown fixture file $file"; exit 1 ;;
  esac
  sed -i -e "$expression" "$file"
  out=$(check_pins "$case_dir-scripts/kind-round.sh" \
    "$case_dir-scripts/kind-up.sh" "$case_dir/deploy/kind/cluster.yaml" \
    "$case_dir/deploy/helm/siglake/Chart.yaml" \
    "$case_dir/deploy/kind/README.md" 2>&1) || rc=$?
  [[ $rc != 0 ]] || { fail "fixture $name was not caught"; exit 1; }
  [[ $out == *"$want"* ]] || {
    fail "fixture $name was caught by the wrong check; wanted '$want': $out"
    exit 1
  }
  fixtures=$((fixtures + 1))
}

mutate keda-drift round 's/^KEDA_CHART_VERSION=.*/KEDA_CHART_VERSION=2.20.0/' 'KEDA_CHART_VERSION=2.19.0'
mutate prom-drift round 's/^PROM_CHART_VERSION=.*/PROM_CHART_VERSION=78.0.0/' 'PROM_CHART_VERSION=77.11.1'
mutate bypass-bootstrap round "/\"\$ROOT\\/scripts\\/kind-up.sh\"/d" 'bootstrap exactly once'
mutate bypass-config up "s/ --config \"\$KIND_DIR\\/cluster.yaml\"//" 'create the cluster from'
mutate node-tag-drift cluster 's/v1\.34\.11/v1.35.8/' 'must pin image'
mutate node-digest-drift cluster 's/44e222ee/04e222ee/' 'must pin image'
mutate chart-floor-drift chart 's/>=1\.27\.0-0/>=1.35.0-0/' 'Kubernetes requirement changed'
mutate docs-drift doc 's/KEDA chart 2\.19\.0/KEDA chart 2.20.0/' 'KEDA chart 2.19.0'
mutate restart-doc-drift doc 's/2\.17\.2 or 2\.19\.0 chart/2.17.2 chart/' 'KEDA 2.17.2 or 2.19.0 chart'

echo "ok (kind round: Kubernetes 1.34.11 + KEDA $EXPECTED_KEDA, Prometheus $EXPECTED_PROM; digest pinned; $fixtures fixtures)"
