# Verify and deploy Chainbell with Zarf

Choose a signed tag from [Chainbell Releases](https://github.com/Cypher-CP0/chainbell/releases). This walkthrough uses `v0.2.3` on Linux amd64. The packaged instance has persistent SQLite storage and exposes `/healthz` and `/metrics`. Its demo configuration has zero chains, so it starts without RPC endpoints. For chain ingestion and webhook delivery, configure services that your cluster can reach. [Chainbell configuration](../README.md#configuration)

## Stage the release while connected

Use Bash, Docker Engine with Linux containers, kind v0.33.0, Zarf v1.1.0, Cosign v3.1.6, GitHub CLI 2.96 or later, kubectl, curl, OpenSSL, and the usual Linux core utilities. [Docker](https://docs.docker.com/engine/install/) · [kind](https://kind.sigs.k8s.io/docs/user/quick-start/) · [Zarf](https://github.com/zarf-dev/zarf/releases/tag/v1.1.0) · [Cosign](https://github.com/sigstore/cosign/releases/tag/v3.1.6) · [GitHub CLI](https://cli.github.com/) · [kubectl](https://kubernetes.io/docs/tasks/tools/install-kubectl-linux/)

Open a fresh directory and run the following in Bash. Run all subsequent blocks in the same shell and directory. On a disconnected target, re-run the variable definitions with the same `TAG` and with the transferred directory as your working directory.

<!-- consumer:coordinates -->
```bash
set -euo pipefail
REPO=Cypher-CP0/chainbell
TAG=${TAG:-v0.2.3}
ZARF_VERSION=v1.1.0
IMAGE=ghcr.io/cypher-cp0/chainbell
PKG="zarf-package-chainbell-amd64-zarf-$TAG.tar.zst"
OCI="oci://$IMAGE:zarf-$TAG-amd64"
INIT="zarf-init-amd64-$ZARF_VERSION.tar.zst"
ISSUER=https://token.actions.githubusercontent.com
SIGNER="$REPO/.github/workflows/release.yml"
IDENTITY="https://github.com/$SIGNER@refs/tags/$TAG"
ZARF_IDENTITY="https://github.com/zarf-dev/zarf/.github/workflows/release.yml@refs/tags/$ZARF_VERSION"
NODE=kindest/node:v1.36.4
NODE_DIGEST=sha256:099e049362a1526b2db71494e1947aae99bd16290d7c895f2b7ea312e3cbfaed
```

Download the release assets and obtain both trust-root files while connected to their upstream sources. Authenticate the README and these sources before making the transfer. Keep the roots with your trusted toolchain and refresh them for each release intake.

<!-- consumer:downloads -->
```bash
for asset in "$PKG" image-manifest.json chainbell-linux-amd64.spdx.json \
  chainbell-linux-arm64.spdx.json provenance.sigstore.json SHA256SUMS SHA256SUMS.sigstore.json; do
  curl -fLSs "https://github.com/$REPO/releases/download/$TAG/$asset" -o "$asset"
done
curl -fLSs "https://github.com/zarf-dev/zarf/releases/download/$ZARF_VERSION/$INIT" -o "$INIT"
zarf tools trusted-root create --with-default-services > sigstore-trusted-root.json
gh attestation trusted-root > github-trusted-root.jsonl
```

For a fresh offline cluster, also stage the kind node image while connected. The node image supplies the cluster and its default storage provisioner. The Zarf init archive supplies the in-cluster registry and agent.

<!-- consumer:node -->
```bash
docker pull --platform linux/amd64 "$NODE@$NODE_DIGEST"
docker tag "${NODE%:*}@$NODE_DIGEST" "$NODE"
docker save -o kind-node.tar "$NODE"
```

## Verify the local artifacts

Run this block online or offline. Use the exact workflow path and tag from the published release. The OCI index bytes are a local file whose SHA-256 is the published image digest. GitHub CLI verifies the attestation's subject against those bytes.

<!-- consumer:verify -->
```bash
local_roots=(--trusted-root "$PWD/sigstore-trusted-root.json")
chainbell_signer=(--certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER")
zarf_signer=(--certificate-identity "$ZARF_IDENTITY" --certificate-oidc-issuer "$ISSUER")

cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  "${local_roots[@]}" "${chainbell_signer[@]}" SHA256SUMS
sha256sum --strict --check SHA256SUMS
IMAGE_REF="$IMAGE@sha256:$(sha256sum image-manifest.json | cut -d ' ' -f 1)"
printf '%s\n' "$IMAGE_REF"

gh attestation verify image-manifest.json --repo "$REPO" \
  --signer-workflow "$SIGNER" --source-ref "refs/tags/$TAG" \
  --bundle provenance.sigstore.json --custom-trusted-root github-trusted-root.jsonl
zarf package verify "$PKG" "${local_roots[@]}" "${chainbell_signer[@]}"
zarf package verify "$INIT" "${local_roots[@]}" "${zarf_signer[@]}"
zarf package inspect images "$PKG" --verify=always \
  "${local_roots[@]}" "${chainbell_signer[@]}" | grep -F "$IMAGE_REF"
```

## Online deployment

After local verification, verify the registry image signature and pull the signed package directly from GHCR. The package pulled from OCI has its own Zarf signature verification. Its outer tar archive can differ from the GitHub release asset.

<!-- consumer:online -->
```bash
cosign verify "${local_roots[@]}" "${chainbell_signer[@]}" "$IMAGE_REF"
mkdir -p from-oci
zarf package pull "$OCI" --output-directory from-oci \
  --verify=always "${local_roots[@]}" "${chainbell_signer[@]}"
DEPLOY_PKG="from-oci/$PKG"
CLUSTER=chainbell-online
```

Continue to **Deploy and check Chainbell**.

## Offline deployment

Transfer this README, the downloaded release assets, the two verified trust-root inputs, the Zarf init archive, the kind node archive, and the tools. Use a Linux VM whose Docker daemon and kind nodes are inside the VM. Disconnect its external interface after staging. Keep loopback and container networking available. As a control, this probe should fail.

<!-- consumer:offline -->
```bash
if curl -sS --max-time 5 https://ghcr.io/v2/ >/dev/null; then
  echo 'Registry is still reachable' >&2
  exit 1
fi
docker load -i kind-node.tar
DEPLOY_PKG="$PKG"
CLUSTER=chainbell-offline
```

Run **Verify the local artifacts** on this machine while disconnected, then continue below. For the offline image check, the signed checksums authenticate the image index and both SBOMs. The GitHub attestation binds build provenance to the index digest, and Zarf authenticates the package payload and its pinned image reference. `cosign verify` against the GHCR image reference uses the registry. `cosign verify-blob` above verifies the portable release evidence.

## Deploy and check Chainbell

<!-- consumer:deploy -->
```bash
export KUBECONFIG="$PWD/$CLUSTER.kubeconfig"
kind create cluster --name "$CLUSTER" --image "$NODE" --wait 120s
zarf init "$INIT" --confirm --verify=always "${local_roots[@]}" "${zarf_signer[@]}"

kubectl create namespace chainbell
kubectl -n zarf get secret private-registry -o go-template='{{ index .data ".dockerconfigjson" }}' \
  | base64 --decode \
  | kubectl -n chainbell create secret generic private-registry \
      --type=kubernetes.io/dockerconfigjson --from-file=.dockerconfigjson=/dev/stdin
kubectl -n chainbell create secret generic chainbell-secrets \
  --from-file=CHAINBELL_ENCRYPTION_KEY=<(openssl rand -hex 32) \
  --from-file=CHAINBELL_API_KEY=<(openssl rand -hex 32 | tr -d '\n')

zarf package deploy "$DEPLOY_PKG" --confirm --verify=always --timeout 150s \
  "${local_roots[@]}" "${chainbell_signer[@]}"
kubectl -n chainbell rollout status deployment/chainbell --timeout=120s
kubectl -n chainbell get pvc chainbell-data

kubectl -n chainbell port-forward service/chainbell 18080:8080 > port-forward.log 2>&1 &
port_forward_pid=$!
trap 'kill "$port_forward_pid" 2>/dev/null || true' EXIT
curl -fSs --max-time 10 --retry 8 --retry-max-time 45 --retry-connrefused http://127.0.0.1:18080/healthz
curl -fSs --max-time 10 http://127.0.0.1:18080/metrics | tee metrics.txt
grep -F '# TYPE chainbell_deliveries gauge' metrics.txt
kill "$port_forward_pid"
trap - EXIT
```

The `private-registry` secret copies the cluster-local registry credentials generated by `zarf init` into the namespace created for Chainbell. The command uses the Kubernetes API and keeps credential contents out of terminal output. [Zarf init and registry pull secrets](https://docs.zarf.dev/ref/init-package/)

Expect `{"ok":true}`, Prometheus output containing `chainbell_deliveries`, and a `Bound` PVC. Save the encryption key securely if you intend to preserve the SQLite volume. A replacement key cannot open a database encrypted using the original. To delete the disposable cluster and its data, run `kind delete cluster --name "$CLUSTER"`.

## Maintainers

The [release workflow](../.github/workflows/release.yml) runs the project's CI on a new stable `vMAJOR.MINOR.PATCH` tag. It renders the same pushed digest into [`zarf.yaml`](zarf.yaml) and [`manifests.yaml`](manifests.yaml). The version must match `Cargo.toml`. Publish from the protected branch after checks pass. The image and OCI package use the same public GHCR repository with distinct tags.

The workflow signs by GitHub OIDC, records transparency evidence in Sigstore bundles, and uses GitHub Artifact Attestations for SLSA build provenance. Docker BuildKit emits SPDX SBOMs for both image platforms. [Zarf signing](https://docs.zarf.dev/ref/package-signing/) · [Sigstore blob verification](https://docs.sigstore.dev/cosign/verifying/verify/) · [GitHub offline attestations](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/verify-attestations-offline) · [Docker SBOMs](https://docs.docker.com/build/ci/github-actions/attestations/)

See [FINDINGS.md](FINDINGS.md) for the test record and transfer inventory.
