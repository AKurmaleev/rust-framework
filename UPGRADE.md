# Upgrade guide

Each section of this guide covers one minor version of Laravel for Rust and lists the changes to make to your application when you upgrade to it.

Until 1.0, a new minor version, such as 0.2, may change the framework's public API. Cargo treats it as incompatible, so an application that requires `laravel-rust = "0.1"` stays on the newest 0.1 release until you change that requirement. Patch releases, such as 0.1.1, never require changes to your application.

To upgrade, change the `laravel-rust` version in your application's `Cargo.toml`, then work through the section for the new version. Each change says how likely it is to affect your application.

## Enabling ordinary-job uniqueness

Applications that do not declare uniqueness keep ordinary format-1 dispatch behavior. To use `#[job(unique_for = .., unique_via = "..")]`, first deploy format-2-capable readers to every worker, then enable unique writers. Old workers cannot run format 2; drain or isolate them before enabling it.

Before adding uniqueness to an existing registered name, drain its queued and failed format-1 jobs, or give the new declaration a new stable name. A currently unique declaration rejects payloads without retained policy; replay must not silently bypass admission.

Configure a stable `APP_KEY` and the built-in database queue plus named standalone Redis lock store. Keep application name, cache prefix, store/lock connection and required previous encryption keys available for every delayed, retrying and retained failed unique job. Removing or changing the declaration does not erase its authenticated retained format-2 policy. Native retries keep that policy and owner; `queue:retry` acquires a fresh owner under it. Incompatible/unreadable metadata never authorizes an unlock and falls back to finite TTL expiry.

Unique writers use explicit envelope 2 with `model_data_version: 1` and `required_capabilities: ["unique-ownership-v1"]`; ordinary upstream legacy work remains envelope 1 with no reserved metadata. Retained policy authenticates the model-data selector and actual standalone Redis destination/database fingerprint using the existing encryption service, domain `laravel.queue.unique.v2`. Deploy these readers before these writers. Descriptor-less branch-v2 dialects and their earlier unreleased seals are rejected, not inferred or automatically upgraded; only actual upstream legacy format 1 is supported for compatibility. Disposition/drain any retained unreleased branch formats before enabling writers. Live registry rebinding or cache-store replacement fails closed instead of moving admission or cleanup to another backend. Unknown payload versions and erased legacy compositions containing a currently unique job reject before replay push/forget or earlier composition effects.

Unique lifetimes must not exceed `i64::MAX / 2` milliseconds, matching the existing Redis lock primitive rather than silently clamping the retained lifetime.

Unique terminal I/O now has a separate five-second completion budget per external stage; failure hooks use the shorter of five seconds and the job timeout. Later cleanup still runs after record/hook errors. Native failure errors preserve the initiating and unconfirmed settlement errors without unlocking. A timeout does not undo external effects; confirmed native deletion is not replayed because later cleanup failed. Deterministic native database configuration errors acquire no owner; possibly executed INSERT errors retain ownership for TTL recovery.

Model data 1 delegates to the unchanged upstream `QueuedKey` decoder, preserving non-default connection metadata and connection-partitioned restoration for both legacy and unique envelopes. This standalone uniqueness reader rejects the separate stricter model data 2 (`model-data-v2`) capability before restoration or user code; rejecting that capability does not remove upstream connection retention. Nested jobs and callbacks have independent descriptors; callbacks never support ownership. Old readers may ignore new nested metadata, so drain/isolate their callback execution too. Rollback readers must retain support for every outstanding descriptor/capability/seal generation, along with keys and coordination configuration. Failed replay preserves its retained model selector when acquiring/resealing a fresh owner.

Review the [unique-job support, settlement, uncertainty and rollout contract](docs/queues.md#unique-jobs) before enabling writers. TTL expiry can permit a successor while old work still runs; this is not exactly-once execution.
