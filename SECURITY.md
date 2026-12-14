# Security policy

## Reporting a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/Cypher-CP0/chainbell/security/advisories/new). Include the affected version and the behaviour you observed. Remove credentials, signing secrets, and data from production systems before attaching logs.

## Supported versions

Security fixes target the latest stable release. Upgrade v0.1.0 installations using the [migration guide](README.md#upgrading-from-v010).

## Threat model

| Threat | Coverage |
| --- | --- |
| Database or backup disclosure | Webhook signing secrets are encrypted at rest with AES-256-GCM. Subscription filters, URLs, event data, and the generated API key remain readable. Legacy backups can also contain plaintext signing secrets. |
| Compromised host or container | The process needs the storage key to sign webhooks. A compromise can expose the key and the data it protects. |
| Misuse by an API key holder | The holder can manage subscriptions and rotate their secrets. By default, the webhook guard blocks private, loopback, and link-local destinations, validates DNS addresses at connection time, and refuses redirects. |
| False data from an RPC provider | Chainbell trusts its configured endpoints. Choose providers you trust and keep their credentials private. |
| A receiver skips signature verification | Receivers are responsible for verifying the signature against the raw body, enforcing a timestamp window, and deduplicating by delivery ID. See [signature verification](README.md#verifying-the-signature). |

## Operating checklist

- Keep the API and metrics endpoints on a private network. Use TLS at the reverse proxy for remote API access.
- Keep `ALLOW_PRIVATE_WEBHOOKS` disabled in production and supply your own RPC credentials.
- Store `CHAINBELL_ENCRYPTION_KEY` outside the database volume and image. Back up the key separately and rehearse a restore with it.
- Keep database backups private. Restrict access to logs that contain the generated API key.
- Rotate compromised subscription signing secrets and update their receivers. The storage key must match for the service to start. See [key recovery](README.md#upgrading-from-v010).
