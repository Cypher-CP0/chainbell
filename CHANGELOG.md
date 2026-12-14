# Changelog

This project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.2.0]

### Added

- Versioned SQLite migrations and a startup log for completed schema upgrades.
- Adaptive EVM log polling, per-host webhook concurrency limits, automatic endpoint pauses, and Prometheus metrics.
- Subscription signing-secret rotation and a local-development Compose override.
- CI coverage for Anvil reorgs and process-kill recovery, dependency checks, and a repeatable EVM catch-up benchmark.

### Changed

- The default Compose API port binds to host loopback.
- Updated the SQLite, JSON, and URL dependencies and refreshed the GitHub Actions used for tests and image publishing.

### Security

- Existing webhook signing secrets are encrypted at rest during migration.
- Webhook targets must resolve to public addresses by default. Connections revalidate DNS addresses, and redirects are refused.

### Upgrade notes

- Back up the v0.1.0 volume before starting v0.2.0. File-backed databases require a persistent `CHAINBELL_ENCRYPTION_KEY`. See [Upgrading from v0.1.0](README.md#upgrading-from-v010).
- Use the [development override](README.md#local-development) when testing with an intentionally private receiver.

[0.2.0]: https://github.com/Cypher-CP0/chainbell/compare/v0.1.0...v0.2.0
