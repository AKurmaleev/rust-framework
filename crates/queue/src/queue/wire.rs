//! Private, shared envelope contract. Capability support is supplied by the owning reader;
//! recognizing ownership metadata does not authenticate or implement ownership.

use std::fmt;

use serde::de::{IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use super::queueable::__undecodable;
use crate::Result;

pub(crate) const LEGACY_ENVELOPE_VERSION: u32 = 1;
pub(crate) const DESCRIBED_ENVELOPE_VERSION: u32 = 2;
pub(crate) const LEGACY_MODEL_DATA_VERSION: u32 = 1;
pub(crate) const CONNECTION_MODEL_DATA_VERSION: u32 = 2;
pub(crate) const MODEL_DATA_V2: &str = "model-data-v2";
pub(crate) const UNIQUE_OWNERSHIP_V1: &str = "unique-ownership-v1";

pub(crate) const fn legacy_envelope_version() -> u32 {
    LEGACY_ENVELOPE_VERSION
}

pub(crate) fn is_legacy_envelope_version(version: &u32) -> bool {
    *version == LEGACY_ENVELOPE_VERSION
}

/// Unlike ordinary Option deserialization, null is passed to T and never means absent.
pub(crate) fn present<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// Opaque presence only, including null. No owner, seal or other value is retained/debugged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct IgnoredMetadata;

impl<'de> Deserialize<'de> for IgnoredMetadata {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        IgnoredAny::deserialize(deserializer)?;
        Ok(Self)
    }
}

/// Only presence is needed to reject unknown V2 members. Do not retain attacker-selected
/// names/values or add an unbounded map to the legacy reader's ignored metadata.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnknownFields(bool);

impl UnknownFields {
    pub(crate) fn check(self, envelope_version: u32) -> Result<()> {
        if envelope_version != LEGACY_ENVELOPE_VERSION && self.0 {
            return Err(__undecodable("queued wire: unknown envelope field"));
        }
        Ok(())
    }
}

impl<'de> Deserialize<'de> for UnknownFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = UnknownFields;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("envelope metadata")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Self::Value, A::Error> {
                let mut present = false;
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {
                    present = true;
                }
                Ok(UnknownFields(present))
            }
        }
        deserializer.deserialize_map(Fields)
    }
}

/// Read at most two known literal requirements. Unknown strings never become owned Strings;
/// extra entries are discarded only far enough to report the bounded-list violation.
pub(crate) fn requirements<'de, D>(deserializer: D) -> std::result::Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct Capability(&'static str);
    impl<'de> Deserialize<'de> for Capability {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
            struct Name;
            impl Visitor<'_> for Name {
                type Value = Capability;

                fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                    formatter.write_str("a known queued wire capability")
                }

                fn visit_str<E: serde::de::Error>(self, value: &str) -> std::result::Result<Self::Value, E> {
                    match value {
                        MODEL_DATA_V2 => Ok(Capability(MODEL_DATA_V2)),
                        UNIQUE_OWNERSHIP_V1 => Ok(Capability(UNIQUE_OWNERSHIP_V1)),
                        _ => Err(E::custom("queued wire: unknown required capability")),
                    }
                }
            }
            deserializer.deserialize_str(Name)
        }
    }
    struct Requirements;
    impl<'de> Visitor<'de> for Requirements {
        type Value = Vec<String>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("at most two queued wire capabilities")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> std::result::Result<Self::Value, A::Error> {
            let mut values = Vec::with_capacity(2);
            for _ in 0..2 {
                match sequence.next_element::<Capability>()? {
                    Some(Capability(name)) => values.push(name.to_owned()),
                    None => return Ok(values),
                }
            }
            if sequence.next_element::<IgnoredAny>()?.is_some() {
                return Err(serde::de::Error::custom("queued wire: too many required capabilities"));
            }
            Ok(values)
        }
    }
    deserializer.deserialize_seq(Requirements).map(Some)
}

/// Return the model-data version, never the envelope version. This is structural admission;
/// a supporting ownership engine must separately authenticate the retained policy.
pub(crate) fn check_format(
    envelope_version: u32,
    model_data_version: Option<u32>,
    required_capabilities: Option<&[String]>,
    unique_present: bool,
    supported_capabilities: &[&str],
    allow_unique: bool,
) -> Result<u32> {
    if envelope_version == LEGACY_ENVELOPE_VERSION {
        if model_data_version.is_some() || required_capabilities.is_some() || unique_present {
            return Err(__undecodable("queued wire: legacy envelope contains reserved metadata"));
        }
        return Ok(LEGACY_MODEL_DATA_VERSION);
    }
    if envelope_version != DESCRIBED_ENVELOPE_VERSION {
        return Err(__undecodable("queued wire: unsupported envelope version"));
    }
    let (Some(data_version @ (LEGACY_MODEL_DATA_VERSION | CONNECTION_MODEL_DATA_VERSION)), Some(required)) =
        (model_data_version, required_capabilities)
    else {
        return Err(__undecodable(
            "queued wire: missing or invalid model descriptor/capabilities",
        ));
    };
    if required.is_empty() || required.len() > 2 || (required.len() == 2 && required[0] == required[1]) {
        return Err(__undecodable("queued wire: invalid required capabilities"));
    }
    for capability in required {
        if !matches!(capability.as_str(), MODEL_DATA_V2 | UNIQUE_OWNERSHIP_V1)
            || !supported_capabilities.contains(&capability.as_str())
        {
            return Err(__undecodable("queued wire: unsupported required capability"));
        }
    }
    let has = |capability| required.iter().any(|name| name == capability);
    if has(MODEL_DATA_V2) != (data_version == CONNECTION_MODEL_DATA_VERSION) {
        return Err(__undecodable("queued wire: inconsistent model data capability"));
    }
    if has(UNIQUE_OWNERSHIP_V1) != unique_present {
        return Err(__undecodable("queued wire: inconsistent ownership capability"));
    }
    if unique_present && !allow_unique {
        return Err(__undecodable("queued wire: ownership is not supported here"));
    }
    Ok(data_version)
}

/// Canonical descriptors from the actual encoder and policy presence, never retained reads.
/// Callers validate the resulting carrier before effects; unsupported encoder versions reject.
pub(crate) fn for_write(model_data_version: u32, unique_present: bool) -> (u32, Option<u32>, Option<Vec<String>>) {
    if model_data_version == LEGACY_MODEL_DATA_VERSION && !unique_present {
        return (LEGACY_ENVELOPE_VERSION, None, None);
    }
    let mut required = Vec::with_capacity(2);
    if model_data_version == CONNECTION_MODEL_DATA_VERSION {
        required.push(MODEL_DATA_V2.to_owned());
    }
    if unique_present {
        required.push(UNIQUE_OWNERSHIP_V1.to_owned());
    }
    (DESCRIBED_ENVELOPE_VERSION, Some(model_data_version), Some(required))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_writer_and_supported_reader_matrix_are_orthogonal() {
        let both = [MODEL_DATA_V2, UNIQUE_OWNERSHIP_V1];
        let cases = [
            (1, false, (1, None, None)),
            (2, false, (2, Some(2), Some(vec!["model-data-v2".to_owned()]))),
            (1, true, (2, Some(1), Some(vec!["unique-ownership-v1".to_owned()]))),
            (
                2,
                true,
                (
                    2,
                    Some(2),
                    Some(vec!["model-data-v2".to_owned(), "unique-ownership-v1".to_owned()]),
                ),
            ),
        ];
        for (data_version, unique, expected) in cases {
            let actual = for_write(data_version, unique);
            assert_eq!(actual, expected);
            let (envelope, model, required) = actual;
            assert_eq!(
                check_format(envelope, model, required.as_deref(), unique, &both, true).unwrap(),
                data_version
            );
            assert_eq!(
                check_format(envelope, model, required.as_deref(), unique, &[MODEL_DATA_V2], false).is_ok(),
                !unique
            );
            assert_eq!(
                check_format(
                    envelope,
                    model,
                    required.as_deref(),
                    unique,
                    &[UNIQUE_OWNERSHIP_V1],
                    true
                )
                .is_ok(),
                data_version == 1
            );
        }
        let reversed = vec![UNIQUE_OWNERSHIP_V1.to_owned(), MODEL_DATA_V2.to_owned()];
        assert_eq!(check_format(2, Some(2), Some(&reversed), true, &both, true).unwrap(), 2);
        assert!(
            check_format(2, Some(2), Some(&reversed), true, &both, false).is_err(),
            "callbacks never support ownership"
        );
    }

    #[test]
    fn bounded_requirements_and_opaque_presence_do_not_retain_unknown_values() {
        for input in [
            "null",
            "42",
            r#""model-data-v2""#,
            r#"["unknown"]"#,
            r#"["model-data-v2","unique-ownership-v1","model-data-v2"]"#,
        ] {
            let mut decoder = serde_json::Deserializer::from_str(input);
            assert!(requirements(&mut decoder).is_err(), "{input}");
        }
        let mut decoder = serde_json::Deserializer::from_str(r#"["model-data-v2"]"#);
        assert_eq!(
            requirements(&mut decoder).unwrap(),
            Some(vec![MODEL_DATA_V2.to_owned()])
        );
        let mut decoder = serde_json::Deserializer::from_str("null");
        let retained: Option<IgnoredMetadata> = present(&mut decoder).unwrap();
        assert_eq!(retained, Some(IgnoredMetadata), "explicit null is still present");
        let opaque: IgnoredMetadata =
            serde_json::from_str(r#"{"owner":"private-owner","seal":"private-seal"}"#).unwrap();
        assert_eq!(format!("{opaque:?}"), "IgnoredMetadata");
    }
}
