# Upgrade guide

Each section of this guide covers one minor version of Laravel for Rust and lists the changes to make to your application when you upgrade to it.

Until 1.0, a new minor version, such as 0.2, may change the framework's public API. Cargo treats it as incompatible, so an application that requires `laravel-rust = "0.1"` stays on the newest 0.1 release until you change that requirement. Patch releases, such as 0.1.1, never require changes to your application.

To upgrade, change the `laravel-rust` version in your application's `Cargo.toml`, then work through the section for the new version. Each change says how likely it is to affect your application.

## Queued model connection identity

**Opt-in payload change.** Writers continue using legacy key-only references by default. Upgraded readers accept actual legacy envelope 1 and described envelope 2. Envelope `version` is not the model decoder: envelope 2 requires non-null `model_data_version` and `required_capabilities`. Identity writers use model data 2 with `["model-data-v2"]`. Reserved metadata on legacy envelopes, bare development V2, duplicates, null descriptors and unsupported/inconsistent capabilities reject before restoration. Unknown ordinary legacy fields remain ignored; unknown envelope-2 fields reject. Set `queue.model_references.format` to `ModelReferenceFormat::ConnectionV2` only after upgrading every consumer and draining or isolating incompatible old workers. Set `queue.model_references.allowed_connections` from trusted application configuration; configured database names are not permissions, and an empty allowlist denies retained references.

Applications constructing `config::queue::Queue` with a full struct literal must supply `model_references: Default::default()` or start from `Queue::from_env`/`Queue::default()`. Prepare eager chain/batch members within the application's scope to apply its writer opt-in; values encoded outside a scope remain legacy.

Legacy jobs still restore using model declaration/default lookup, with an identity-not-retained warning. Version 2 retains the loaded instance's resolved named connection and reloads its current writer row. Every special model/Option/Vec reference in one restoring value must pass preflight before model SQL; same-model mixed connections reject. See [retained connection policy and limits](docs/queues.md#retaining-and-authorizing-model-connections).

Each independently retained job/callback keeps its own model-data descriptor and requirements. Identity-only readers reject any `unique` presence, including null; they do not implement or authenticate `unique-ownership-v1`. Combined identity/ownership work needs both reader capabilities, and callbacks never support ownership. Capability metadata is not permission or an ownership seal.

Do not relabel saved data when changing writers. Drain/isolate all incompatible consumers, including old retained callback execution, before writer enablement: older member/callback readers can ignore added metadata even under an otherwise readable root. Rollback must retain every required reader and ownership configuration until delayed, chained, batched and failed work is drained/dispositioned. Unsupported readers must not force-unlock ownership. Descriptor-less unreleased V2 work, if retained, needs explicit disposition rather than inference. Manual `Queueable` implementations keep their model-data-1 behavior independently of the envelope version; model data 2 needs explicit versioned restoration, normally supplied by the derive.
