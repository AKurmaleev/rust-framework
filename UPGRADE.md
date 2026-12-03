# Upgrade guide

Each section of this guide covers one minor version of Laravel for Rust and lists the changes to make to your application when you upgrade to it.

Until 1.0, a new minor version, such as 0.2, may change the framework's public API. Cargo treats it as incompatible, so an application that requires `laravel-rust = "0.1"` stays on the newest 0.1 release until you change that requirement. Patch releases, such as 0.1.1, never require changes to your application.

To upgrade, change the `laravel-rust` version in your application's `Cargo.toml`, then work through the section for the new version. Each change says how likely it is to affect your application.

## Queued model connection identity

**Opt-in payload change.** Writers continue using legacy key-only references by default. Upgraded readers accept both legacy version 1 and explicit version 2. Set `queue.model_references.format` to `ModelReferenceFormat::ConnectionV2` only after upgrading every consumer and draining or isolating incompatible old workers. Set `queue.model_references.allowed_connections` from trusted application configuration; configured database names are not permissions, and an empty allowlist denies retained references.

Applications constructing `config::queue::Queue` with a full struct literal must supply `model_references: Default::default()` or start from `Queue::from_env`/`Queue::default()`. Prepare eager chain/batch members within the application's scope to apply its writer opt-in; values encoded outside a scope remain legacy.

Legacy jobs still restore using model declaration/default lookup, with an identity-not-retained warning. Version 2 retains the loaded instance's resolved named connection and reloads its current writer row. Every special model/Option/Vec reference in one restoring value must pass preflight before model SQL; same-model mixed connections reject. See [retained connection policy and limits](docs/queues.md#retaining-and-authorizing-model-connections).

Each independently retained job/callback keeps its own decoder version. Do not relabel or reinterpret saved data when changing the writer setting. Rollback binaries must retain version 2 readers while delayed, chained, batched or failed work still uses it. Manual `Queueable` implementations keep their legacy behavior and must explicitly implement versioned restoration before writing version 2; prefer the derive for automatic model references.
