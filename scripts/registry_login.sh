#!/usr/bin/env bash
# registry_login.sh <image>
#
# Run ON a node with docker: log docker in to the registry an image's name
# is in, where that takes something of this machine. A registry of Amazon's
# (ECR) is logged in to with the machine's own role. For any other the
# machine is to be logged in already (`docker login <registry>`), and this
# only says whether it is.
set -uo pipefail
IMAGE="${1:?the name of an image}"
REGISTRY="${IMAGE%%/*}"
case "$REGISTRY" in
  *.dkr.ecr.*.amazonaws.com)
    REGION="$(sed -E 's/.*\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com$/\1/' <<< "$REGISTRY")"
    aws ecr get-login-password --region "$REGION" | sudo docker login --username AWS --password-stdin "$REGISTRY" > /dev/null 2>&1
    ;;
  *)
    sudo test -s /root/.docker/config.json && sudo grep -q "\"$REGISTRY\"" /root/.docker/config.json
    ;;
esac
