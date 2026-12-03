//! Models on the queue: a model field stored as its key, and the model events that queued
//! listeners take.

use std::collections::{HashMap, HashSet};

use futures_util::future::BoxFuture;
use serde_json::json;

use super::__queueable::{
    self as queueable, __undecodable, DefaultKind, Field, Fields, Group, ModelField, ModelKind, ModelRows, Pending,
};
use super::{MissingModels, Queueable};
use crate::Result;
use crate::model::{__Models, __query, Changes, Created, Deleted, Model, Updated};

/// The keys of model `M` that a restore needs, and the rows it read for them. A `required` key
/// belongs to a bare or `Option` field, so its missing row fails the restore. A key only `Vec`
/// fields hold may be missing: those fields leave it out.
struct Rows<M: Model> {
    required: Vec<M::Key>,
    optional: Vec<M::Key>,
    found: HashMap<M::Key, M>,
    connection: Option<String>,
}

impl<M: Model> Default for Rows<M> {
    fn default() -> Self {
        Self {
            required: Vec::new(),
            optional: Vec::new(),
            found: HashMap::new(),
            connection: None,
        }
    }
}

impl<M: Model> Rows<M> {
    fn retain(&mut self, connection: String) -> Result<()> {
        if self.connection.as_ref().is_some_and(|previous| previous != &connection) {
            return Err(__undecodable(format!(
                "mixed connections for queued model `{}`",
                M::META.name
            )));
        }
        self.connection = Some(connection);
        Ok(())
    }
}

impl<M: Model> Group for Rows<M> {
    fn validate(&self, policy: &crate::config::queue::ModelReferences) -> Result<()> {
        if let Some(name) = &self.connection {
            if !policy.allowed_connections.contains(name) {
                return Err(__undecodable(format!(
                    "queued model connection `{name}` is not authorized"
                )));
            }
        } else if !self.required.is_empty() || !self.optional.is_empty() {
            tracing::warn!(target: "laravel::queue", model = M::META.name,
                "legacy queued model identity not retained; using declared/default connection");
        }
        Ok(())
    }

    fn resolve(&self) -> Result<()> {
        if let Some(name) = &self.connection {
            // Resolving the configured handle does not acquire a pool or run SQL.
            crate::db::connection(name)?;
        }
        Ok(())
    }

    fn load(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let keys: HashSet<_> = self.required.iter().chain(&self.optional).cloned().collect();
            if keys.is_empty() {
                return Ok(());
            }
            let mut query = __query::<M>().use_write_connection();
            if let Some(name) = &self.connection {
                query = query.connection(name);
            }
            let models = query.find_many(keys).await?;
            self.found = models
                .into_iter()
                .map(|model| (M::META.key.get(&model).clone(), model))
                .collect();

            let mut missing: Vec<String> = self
                .required
                .iter()
                .filter(|key| !self.found.contains_key(key))
                .map(ToString::to_string)
                .collect();
            missing.sort_unstable();
            missing.dedup();
            if missing.is_empty() {
                return Ok(());
            }

            Err(MissingModels::new(M::META.name, missing).into())
        })
    }
}

fn key<M: Model>(model: &M, name: &str, rows: &mut ModelRows) -> Result<serde_json::Value> {
    let key = serde_json::to_value(M::META.key.get(model))
        .map_err(|error| __undecodable(format!("field `{name}`: {error}")))?;
    if rows.model_data_version() == 1 {
        return Ok(key);
    }
    rows.reference()?;
    let connection = model
        .__connection()
        .name()
        .or(M::META.connection)
        .map(str::to_owned)
        .unwrap_or_else(|| crate::db::manager().default_connection_name());
    connection_name(&connection)?;
    rows.group::<Rows<M>>().retain(connection.clone())?;
    Ok(json!({ "connection": connection, "key": key }))
}

fn connection_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) {
        return Err(__undecodable(
            "queued model connection must be 1..255 bytes without control characters",
        ));
    }
    Ok(())
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    connection: String,
    key: serde_json::Value,
}

fn parse<T: serde::de::DeserializeOwned>(stored: Option<serde_json::Value>, name: &str) -> Result<T> {
    let stored = stored.ok_or_else(|| __undecodable(format!("missing field `{name}`")))?;

    serde_json::from_value(stored).map_err(|error| __undecodable(format!("field `{name}`: {error}")))
}

/// Record `models` without their relationships, as a queue fake reads them back.
fn record<'a, M: Model>(rows: &mut ModelRows, models: impl IntoIterator<Item = &'a M>) {
    let rows = rows.group::<Rows<M>>();
    for model in models {
        rows.found
            .insert(M::META.key.get(model).clone(), model.__without_relations());
    }
}

impl<T: __Models> ModelField<T> for Field<T> {
    fn store(&self, value: &T, name: &str, rows: &mut ModelRows) -> Result<serde_json::Value> {
        let stored = value.store(|model| key(model, name, rows))?;
        record(rows, value.models());
        Ok(stored)
    }

    fn collect(&self, stored: Option<serde_json::Value>, name: &str, rows: &mut ModelRows) -> Result<Pending<T>> {
        let stored = match T::OPTIONAL {
            true => Some(stored.unwrap_or_default()),
            false => stored,
        };
        let stored = stored.ok_or_else(|| __undecodable(format!("missing field `{name}`")))?;
        let keys: T::Keys = if rows.model_data_version() == 1 {
            serde_json::from_value(stored).map_err(|error| __undecodable(format!("field `{name}`: {error}")))?
        } else {
            rows.admit_references(T::reference_count(&stored))?;
            T::decode(stored, |stored| {
                let reference: Reference = serde_json::from_value(stored)
                    .map_err(|error| __undecodable(format!("field `{name}`: {error}")))?;
                connection_name(&reference.connection)?;
                rows.group::<Rows<T::Model>>().retain(reference.connection)?;
                Ok(reference.key)
            })
            .map_err(|error| __undecodable(format!("field `{name}`: {error}")))?
        };
        let group = rows.group::<Rows<T::Model>>();
        match T::REQUIRED {
            true => group.required.extend(T::keys(&keys)),
            false => group.optional.extend(T::keys(&keys)),
        }

        Ok(Pending::models(move |rows| {
            T::restore(keys, &rows.loaded::<Rows<T::Model>>().found)
        }))
    }
}

impl<M: Model> DefaultKind<Option<M>> for ModelKind {
    fn default_value(self) -> Option<M> {
        None
    }
}

impl<M: Model> DefaultKind<Vec<M>> for ModelKind {
    fn default_value(self) -> Vec<M> {
        Vec::new()
    }
}

/// Stored as `{"model": 42}`, and restored by reading the row again.
impl<M: Model> Queueable for Created<M> {
    fn __store(&self, rows: &mut ModelRows) -> Result<serde_json::Value> {
        let key = key(&self.model, "model", rows)?;
        record(rows, [&self.model]);
        Ok(json!({ "model": key }))
    }

    fn __assemble(stored: serde_json::Value, rows: &ModelRows) -> Result<Self> {
        queueable::__assemble(stored, created::<M>, rows)
    }

    async fn __restore(stored: serde_json::Value) -> Result<Self> {
        queueable::__restore(stored, created::<M>).await
    }

    async fn __restore_versioned(stored: serde_json::Value, version: u32) -> Result<Self> {
        queueable::__restore_versioned(stored, created::<M>, version).await
    }
}

fn created<M: Model>(stored: serde_json::Value, rows: &mut ModelRows) -> Result<Pending<Created<M>>> {
    let model = Field::<M>::new().collect(Fields::object(stored)?.take("model"), "model", rows)?;

    Ok(model.map(|model| Created { model }))
}

/// Stored as `{"model": 42, "changes": ["email", "updated_at"]}`, with the names of the changed
/// columns but not their values. The worker reads the row again.
impl<M: Model> Queueable for Updated<M> {
    fn __store(&self, rows: &mut ModelRows) -> Result<serde_json::Value> {
        let key = key(&self.model, "model", rows)?;
        record(rows, [&self.model]);
        let columns: Vec<_> = self.changes.columns().collect();

        Ok(json!({ "model": key, "changes": columns }))
    }

    fn __assemble(stored: serde_json::Value, rows: &ModelRows) -> Result<Self> {
        queueable::__assemble(stored, updated::<M>, rows)
    }

    async fn __restore(stored: serde_json::Value) -> Result<Self> {
        queueable::__restore(stored, updated::<M>).await
    }

    async fn __restore_versioned(stored: serde_json::Value, version: u32) -> Result<Self> {
        queueable::__restore_versioned(stored, updated::<M>, version).await
    }
}

fn updated<M: Model>(stored: serde_json::Value, rows: &mut ModelRows) -> Result<Pending<Updated<M>>> {
    let mut fields = Fields::object(stored)?;
    let changes = Changes::columns_only(columns::<M>(parse(fields.take("changes"), "changes")?)?);
    let model = Field::<M>::new().collect(fields.take("model"), "model", rows)?;

    Ok(model.map(|model| Updated { model, changes }))
}

/// The stored names of changed columns, each one of `M`'s columns.
fn columns<M: Model>(stored: Vec<String>) -> Result<Vec<&'static str>> {
    stored
        .into_iter()
        .map(|column| {
            M::META
                .columns
                .iter()
                .find(|field| field.name == column)
                .map(|field| field.name)
                .ok_or_else(|| __undecodable(format!("field `changes`: `{}` has no column `{column}`", M::META.name)))
        })
        .collect()
}

/// A queued listener can't take `Deleted<M>`: the event's row is gone before a worker could read
/// it again.
#[diagnostic::on_unimplemented(
    message = "a queued listener can't take `Deleted<{Self}>`, because the row is gone before a worker could read it",
    label = "`Deleted<{Self}>` can't be stored on the queue",
    note = "listen without `queued`, and dispatch a job with the values the work needs"
)]
pub trait __RowIsGone {}

impl<M: Model + __RowIsGone> Queueable for Deleted<M> {
    fn __store(&self, _: &mut ModelRows) -> Result<serde_json::Value> {
        unreachable!("no model implements `__RowIsGone`")
    }

    fn __assemble(_: serde_json::Value, _: &ModelRows) -> Result<Self> {
        unreachable!("no model implements `__RowIsGone`")
    }

    async fn __restore(_: serde_json::Value) -> Result<Self> {
        unreachable!("no model implements `__RowIsGone`")
    }
}
