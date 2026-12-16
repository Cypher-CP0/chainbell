# Release verification findings

## What the consumer needs

1. **Two trust-root files.** Zarf and Cosign accept Sigstore TrustedRoot JSON. GitHub CLI's offline attestation verification accepts the JSONL produced by `gh attestation trusted-root`. Generate them on a connected machine independently of the release assets. The verification commands also pin the issuer, the signing workflow and the tag. [Zarf package signing](https://docs.zarf.dev/ref/package-signing/) · [GitHub offline verification](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/verify-attestations-offline)
2. **An OCI digest alone gives an offline verifier no bytes to hash.** Pass the exact OCI index bytes as a local file to `gh attestation verify`, with the exported provenance bundle and local GitHub trust root. The SHA-256 of that file is the same digest as the GHCR image index. A registry reference itself still requires a registry lookup. The keyless release checksum signature also covers the SBOMs, evidence and Zarf archive.
3. **A working Kubernetes install needs cluster bootstrap assets.** The Zarf package carries the app image and manifests. The matching Zarf init archive carries the Zarf registry and agent, and the cached kind node image carries Kubernetes and its default storage provisioner. A clean offline machine needs all three and the tools that load them.
4. **An empty chain list is a usable offline configuration.** Chainbell v0.2.x can serve health and Prometheus metrics against local SQLite with no configured RPC endpoints. File-backed storage requires a persistent 32-byte encryption key. The package expects that fresh secret to be made at the target. For real event processing, Chainbell needs access to configured RPC endpoints and webhook receivers. [Chainbell configuration](../README.md#configuration)

## What travels offline

| Input | Purpose |
| --- | --- |
| README, Bash, core utilities, curl, OpenSSL, Docker, kind, kubectl, Zarf, Cosign, and GitHub CLI | Run deployment and independently check evidence |
| Signed Chainbell Zarf archive | App image layers and manifests plus the native Zarf signature bundle |
| `SHA256SUMS` and `SHA256SUMS.sigstore.json` | Authenticate release downloads and verify the expected release workflow identity |
| `image-manifest.json`, `provenance.sigstore.json`, and both SPDX JSON assets | Check build provenance and examine the software inventory using local files |
| Sigstore TrustedRoot JSON and GitHub TrustedRoot JSONL | Trust anchors used to verify the bundles without TUF, Fulcio, Rekor, or the GitHub API |
| Signed Zarf init archive and `kind-node.tar` | Initialize Kubernetes and seed the local registry and agent |

## Documentation gaps and process changes

- Zarf v1beta1 rejected a bare string under `images` and the v1alpha1 `required: true` component field. `zarf dev lint` and package creation passed after adding `name` to the image entry and using the default component behavior. The old local Chainbell v0.1.0 checkout had no `/metrics` route, so the demo started from public v0.2.0, which includes metrics and requires the SQLite encryption key.
- The Zarf signing guide shows offline keyless verification and shows deploy-time verification with a key. The consumer needs to combine the keyless identity flags with `--verify=always` for pull and deploy. The Chainbell README pins exact workflow identities for both the app and init archives.
- Zarf v1.1.0 publishes to `metadata.version` by default. Its OCI index records the architecture and the registry tag keeps the version alone. Set `--tag` explicitly to publish a name with an `-amd64` suffix and use that exact name in the release notes.
- The GitHub offline attestation example uses a local artifact. It leaves the equivalent local file for an OCI image implicit. The release exports the raw OCI index and checks its SHA-256 against the build output before publishing it.
- Keep the first disconnected bootstrap in the release test. A pre-initialized cluster can conceal a missing init archive or kind node image. Maintain a small explicit list of transfer inputs alongside the release.

## Consumer test record

The local setup used Zarf v1.1.0, Cosign v3.1.6, kind v0.33.0, and Docker Desktop 29.9.2 in WSL. A fresh kind cluster became ready in 16 seconds and verification of the signed upstream init archive took 7.4 seconds. A local Chainbell v0.2.0 package built in 19.5 seconds and passed Zarf signature and checksum verification with a disposable Cosign key. The test registry failed to start after the Windows drive reached 0 bytes free and Docker's snapshot store became read-only. The DOS Games tutorial reached the Zarf seed-registry step before the injector timed out after 1 minute 58 seconds.

An additional WSL verification run had only a loopback interface and could not resolve GHCR. Zarf verified the upstream keyless init archive with the staged Sigstore root in 11.3 seconds and the local smoke archive with its staged public key in 3.8 seconds. Both checksum and signature checks passed.

The previous emulated ARM image job took 45 minutes. The v0.2.1 publication run was cancelled during the image build, leaving its Git tag in place. Starting with v0.2.2, GitHub builds amd64 and arm64 in parallel on native runners and merges the two digests into the signed image index. [Cancelled v0.2.1 run](https://github.com/Cypher-CP0/chainbell/actions/runs/49795036151)

The v0.2.2 image signature, provenance generation, and Zarf archive verification succeeded. Zarf published its OCI index under `zarf-v0.2.2`, and the workflow looked up `zarf-v0.2.2-amd64`. The registry lookup stopped GitHub Release creation. An independent anonymous pull with strict signature verification succeeded at the unsuffixed coordinate in 20.5 seconds. The next run sets the OCI tag explicitly. [v0.2.2 publication log](https://github.com/Cypher-CP0/chainbell/actions/runs/49796332452/job/153419012240)

The v0.2.3 GitHub release shipped seven assets. In a separate disconnected WSL namespace, GitHub CLI verified one build attestation against the public release's saved OCI index and staged trust roots in 1.5 seconds. Zarf verified the released archive's signature and checksums in 4.0 seconds. [v0.2.3 release](https://github.com/Cypher-CP0/chainbell/releases/tag/v0.2.3)

The first hosted consumer run staged the public release and bootstrap dependencies in 27 seconds and deployed a running DOS Games pod in 94 seconds. Chainbell's online deployment then waited at Helm install and was cancelled after 6 minutes 32 seconds in that phase. The bounded rerun showed a `Bound` SQLite PVC and an `ImagePullBackOff` caused by the missing `private-registry` secret. The Zarf webhook had already rewritten the image to the local registry. The fix copies the init-created pull secret from the `zarf` namespace into the consumer-created `chainbell` namespace over the Kubernetes API. [Tutorial and first wait](https://github.com/Cypher-CP0/chainbell/actions/runs/49797434814/job/153423779088) · [Online diagnostics](https://github.com/Cypher-CP0/chainbell/actions/runs/49799702824/job/153428354401)

The first disconnected hosted run verified the release, both signed SBOM checksums, provenance, both Zarf archives, and the package image reference in 0.9 seconds after loading the kind node archive. Both a direct external IP check and a GHCR DNS check failed as expected. The nested Docker daemon then failed to launch the kind node with `/usr/local/bin/entrypoint` missing. The retry uses a classic `vfs` image store in the isolated network namespace. [Disconnected diagnostics](https://github.com/Cypher-CP0/chainbell/actions/runs/49799702824/job/153428353984)
