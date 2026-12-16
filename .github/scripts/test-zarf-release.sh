#!/usr/bin/env bash
set -Eeuo pipefail

mode=${1:?Usage: test-zarf-release.sh MODE README}
readme=${2:?A path to the release README is required}

# Exercise the commands a reader sees, with a stable marker for each fenced block.
run_readme_block() {
  local commands
  commands=$(awk -v marker="<!-- consumer:$1 -->" '
    $0 == marker { found = 1; next }
    found && /^```bash$/ { in_block = 1; next }
    in_block && /^```$/ { exit }
    in_block { print }
  ' "$readme")
  [[ -n "$commands" ]] || { echo "README block missing: $1" >&2; exit 1; }
  source /dev/stdin <<< "$commands"
}

run_readme_block coordinates

report_cluster_failure() {
  if [[ -n "${KUBECONFIG:-}" && -s "$KUBECONFIG" ]]; then
    kubectl --request-timeout=10s get pods -A -o wide || true
    kubectl --request-timeout=10s -n chainbell get pvc || true
    kubectl --request-timeout=10s -n chainbell get events --sort-by=.lastTimestamp || true
    kubectl --request-timeout=10s -n chainbell logs deployment/chainbell --tail=50 || true
  fi
}

case "$mode" in
  stage)
    time run_readme_block downloads
    time run_readme_block node
    ;;
  tutorial)
    export KUBECONFIG="$PWD/zarf-tutorial.kubeconfig"
    local_roots=(--trusted-root "$PWD/sigstore-trusted-root.json")
    zarf_signer=(--certificate-identity "$ZARF_IDENTITY" --certificate-oidc-issuer "$ISSUER")
    kind create cluster --name zarf-tutorial --image "$NODE" --wait 120s
    trap 'kind delete cluster --name zarf-tutorial' EXIT
    time zarf init "$INIT" --confirm --verify=always "${local_roots[@]}" "${zarf_signer[@]}"
    curl -fLSs https://zarf.dev/cosign.pub -o tutorial.cosign.pub
    time zarf package deploy oci://ghcr.io/zarf-dev/packages/dos-games:1.3.0 \
      --key "$PWD/tutorial.cosign.pub" --verify=always --confirm
    kubectl get pods -A
    ;;
  online)
    trap 'status=$?; trap - ERR; report_cluster_failure; exit "$status"' ERR
    time run_readme_block verify
    time run_readme_block online
    time run_readme_block deploy
    ;;
  offline)
    trap 'status=$?; trap - ERR; report_cluster_failure; tail -60 dockerd-offline.log || true; exit "$status"' ERR
    export HOME="$PWD/offline-home"
    mkdir -p "$HOME"
    ip link set lo up
    [[ -z "$(ip route show default)" ]]
    if curl -sS --noproxy '*' --max-time 5 https://1.1.1.1/ >/dev/null; then
      echo 'Direct external connection unexpectedly succeeded' >&2
      exit 1
    fi
    echo 'The isolated network namespace has no external route.'
    export DOCKER_HOST="unix://$PWD/offline-docker.sock"
    printf '%s\n' '{"features":{"containerd-snapshotter":false}}' > docker-offline.json
    dockerd --config-file "$PWD/docker-offline.json" --storage-driver vfs \
      --host "$DOCKER_HOST" --data-root "$PWD/docker-data" --exec-root "$PWD/docker-exec" \
      --pidfile "$PWD/dockerd.pid" > dockerd-offline.log 2>&1 &
    daemon_pid=$!
    for attempt in {1..40}; do
      if docker info >/dev/null 2>&1; then break; fi
      if ! kill -0 "$daemon_pid" 2>/dev/null; then cat dockerd-offline.log >&2; exit 1; fi
      sleep 1
    done
    if ! docker info >/dev/null 2>&1; then cat dockerd-offline.log >&2; exit 1; fi
    time run_readme_block offline
    time run_readme_block verify
    time run_readme_block deploy
    kind delete cluster --name "$CLUSTER"
    kill "$daemon_pid"
    ;;
  *)
    echo "Unknown test mode: $mode" >&2
    exit 2
    ;;
esac
