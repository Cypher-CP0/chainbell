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
- The GitHub offline attestation example uses a local artifact. It leaves the equivalent local file for an OCI image implicit. The release exports the raw OCI index and checks its SHA-256 against the build output before publishing it.
- Keep the first disconnected bootstrap in the release test. A pre-initialized cluster can conceal a missing init archive or kind node image. Maintain a small explicit list of transfer inputs alongside the release.

## Consumer test record

The local setup used Zarf v1.1.0, Cosign v3.1.6, kind v0.33.0, and Docker Desktop 29.9.2 in WSL. A fresh kind cluster became ready in 16 seconds and verification of the signed upstream init archive took 7.4 seconds. A local Chainbell v0.2.0 package built in 19.5 seconds and passed Zarf signature and checksum verification with a disposable Cosign key. The test registry failed to start after the Windows drive reached 0 bytes free and Docker's snapshot store became read-only. The DOS Games tutorial reached the Zarf seed-registry step before the injector timed out after 1 minute 58 seconds.
