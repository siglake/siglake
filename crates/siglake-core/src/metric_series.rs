//! Canonical identities for OTLP metric series.

use std::fmt;
use std::str::FromStr;

use sha2::{Digest, Sha256};
use thiserror::Error;

const FORMAT_VERSION: u8 = 1;
const MAX_CANONICAL_BYTES: usize = 64 * 1024;
const MAX_VALUE_DEPTH: usize = 8;

/// An OTLP `AnyValue` retained without string conversion.
#[derive(Clone, Debug, PartialEq)]
pub enum LabelValue {
    Str(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Array(Vec<LabelValue>),
    KvList(Vec<(String, LabelValue)>),
}

/// OTLP aggregation temporality that affects a series' meaning.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Temporality {
    Delta,
    Cumulative,
}

/// The metric data-point kind and its identity-bearing properties.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SeriesKind {
    Gauge,
    Sum {
        temporality: Temporality,
        monotonic: bool,
    },
    Histogram {
        temporality: Temporality,
    },
    ExponentialHistogram {
        temporality: Temporality,
    },
    Summary,
}

/// All fields that identify one metric series.
#[derive(Clone, Copy, Debug)]
pub struct SeriesIdentity<'a> {
    pub tenant: &'a str,
    pub resource: &'a [(&'a str, LabelValue)],
    pub scope_name: &'a str,
    pub scope_version: &'a str,
    pub scope_attributes: &'a [(&'a str, LabelValue)],
    pub metric_name: &'a str,
    pub unit: &'a str,
    pub kind: SeriesKind,
    pub attributes: &'a [(&'a str, LabelValue)],
}

/// The truncated SHA-256 digest of a canonical series identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SeriesKey([u8; 16]);

impl SeriesKey {
    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for SeriesKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

/// A malformed textual [`SeriesKey`].
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum ParseSeriesKeyError {
    #[error("series key must contain exactly 32 lowercase hexadecimal characters")]
    InvalidLength,
    #[error("series key contains a non-lowercase-hexadecimal character")]
    InvalidCharacter,
}

impl FromStr for SeriesKey {
    type Err = ParseSeriesKeyError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        if input.len() != 32 {
            return Err(ParseSeriesKeyError::InvalidLength);
        }

        let mut bytes = [0_u8; 16];
        for (output, pair) in bytes.iter_mut().zip(input.as_bytes().chunks_exact(2)) {
            let high = decode_hex_digit(pair[0])?;
            let low = decode_hex_digit(pair[1])?;
            *output = (high << 4) | low;
        }
        Ok(Self(bytes))
    }
}

fn decode_hex_digit(digit: u8) -> Result<u8, ParseSeriesKeyError> {
    match digit {
        b'0'..=b'9' => Ok(digit - b'0'),
        b'a'..=b'f' => Ok(digit - b'a' + 10),
        _ => Err(ParseSeriesKeyError::InvalidCharacter),
    }
}

/// A canonical-identity refusal.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum IdentityError {
    #[error("duplicate label key `{key}`")]
    DuplicateKey { key: String },
    #[error("label keys must not be empty")]
    EmptyLabelKey,
    #[error("metric name must not be empty")]
    EmptyMetricName,
    #[error("tenant `{tenant}` is not a valid Siglake tenant")]
    InvalidTenant { tenant: String },
    #[error("label value nesting exceeds {MAX_VALUE_DEPTH} levels")]
    NestingTooDeep,
    #[error("canonical identity exceeds {MAX_CANONICAL_BYTES} bytes")]
    EncodingTooLarge,
    #[error("series key {key} is already assigned to a different canonical identity")]
    KeyCollision { key: SeriesKey },
}

/// The candidate has the same canonical identity as the stored series.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verified {
    Same,
}

/// Encode a metric series identity in the stable version-1 format.
pub fn canonical_bytes(identity: &SeriesIdentity<'_>) -> Result<Vec<u8>, IdentityError> {
    if identity.metric_name.is_empty() {
        return Err(IdentityError::EmptyMetricName);
    }
    let tenant = crate::tenant::sanitize_tenant(identity.tenant).ok_or_else(|| {
        IdentityError::InvalidTenant {
            tenant: identity.tenant.to_owned(),
        }
    })?;

    let mut encoder = Encoder::new();
    encoder.push_byte(FORMAT_VERSION)?;
    encoder.push_bytes(tenant.as_bytes())?;
    encoder.push_label_set(identity.resource)?;
    encoder.push_bytes(identity.scope_name.as_bytes())?;
    encoder.push_bytes(identity.scope_version.as_bytes())?;
    encoder.push_label_set(identity.scope_attributes)?;
    encoder.push_bytes(identity.metric_name.as_bytes())?;
    encoder.push_bytes(identity.unit.as_bytes())?;
    encoder.push_kind(identity.kind)?;
    encoder.push_label_set(identity.attributes)?;
    Ok(encoder.finish())
}

/// Derive the series key and return the canonical bytes used to derive it.
pub fn series_key(identity: &SeriesIdentity<'_>) -> Result<(SeriesKey, Vec<u8>), IdentityError> {
    let canonical = canonical_bytes(identity)?;
    let digest = Sha256::digest(&canonical);
    let mut key = [0_u8; 16];
    key.copy_from_slice(&digest[..16]);
    Ok((SeriesKey(key), canonical))
}

/// Compare a candidate with the canonical identity already stored under `key`.
pub fn verify_identity(
    key: &SeriesKey,
    stored_canonical: &[u8],
    candidate: &SeriesIdentity<'_>,
) -> Result<Verified, IdentityError> {
    let candidate_canonical = canonical_bytes(candidate)?;
    if candidate_canonical == stored_canonical {
        Ok(Verified::Same)
    } else {
        Err(IdentityError::KeyCollision { key: *key })
    }
}

struct Encoder {
    bytes: Vec<u8>,
}

impl Encoder {
    fn new() -> Self {
        Self {
            bytes: Vec::with_capacity(256),
        }
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }

    fn reserve(&self, additional: usize) -> Result<(), IdentityError> {
        if self
            .bytes
            .len()
            .checked_add(additional)
            .is_none_or(|size| size > MAX_CANONICAL_BYTES)
        {
            Err(IdentityError::EncodingTooLarge)
        } else {
            Ok(())
        }
    }

    fn push_byte(&mut self, byte: u8) -> Result<(), IdentityError> {
        self.reserve(1)?;
        self.bytes.push(byte);
        Ok(())
    }

    fn push_u32(&mut self, value: usize) -> Result<(), IdentityError> {
        let value = u32::try_from(value).map_err(|_| IdentityError::EncodingTooLarge)?;
        self.push_fixed(&value.to_le_bytes())
    }

    fn push_fixed(&mut self, value: &[u8]) -> Result<(), IdentityError> {
        self.reserve(value.len())?;
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn push_bytes(&mut self, value: &[u8]) -> Result<(), IdentityError> {
        self.push_u32(value.len())?;
        self.push_fixed(value)
    }

    fn push_label_set(&mut self, labels: &[(&str, LabelValue)]) -> Result<(), IdentityError> {
        let mut sorted: Vec<_> = labels.iter().collect();
        sorted.sort_unstable_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
        validate_sorted_keys(sorted.iter().map(|entry| entry.0))?;

        self.push_u32(sorted.len())?;
        for (key, value) in sorted {
            self.push_bytes(key.as_bytes())?;
            self.push_value(value, 0)?;
        }
        Ok(())
    }

    fn push_kv_list(
        &mut self,
        values: &[(String, LabelValue)],
        depth: usize,
    ) -> Result<(), IdentityError> {
        let mut sorted: Vec<_> = values.iter().collect();
        sorted.sort_unstable_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
        validate_sorted_keys(sorted.iter().map(|entry| entry.0.as_str()))?;

        self.push_u32(sorted.len())?;
        for (key, value) in sorted {
            self.push_bytes(key.as_bytes())?;
            self.push_value(value, depth)?;
        }
        Ok(())
    }

    fn push_value(&mut self, value: &LabelValue, depth: usize) -> Result<(), IdentityError> {
        if depth > MAX_VALUE_DEPTH {
            return Err(IdentityError::NestingTooDeep);
        }

        match value {
            LabelValue::Str(value) => {
                self.push_byte(0)?;
                self.push_bytes(value.as_bytes())?;
            }
            LabelValue::Bool(value) => {
                self.push_byte(1)?;
                self.push_byte(u8::from(*value))?;
            }
            LabelValue::Int(value) => {
                self.push_byte(2)?;
                self.push_fixed(&value.to_le_bytes())?;
            }
            LabelValue::Double(value) => {
                self.push_byte(3)?;
                let bits = if value.is_nan() {
                    f64::NAN.to_bits()
                } else {
                    value.to_bits()
                };
                self.push_fixed(&bits.to_le_bytes())?;
            }
            LabelValue::Bytes(value) => {
                self.push_byte(4)?;
                self.push_bytes(value)?;
            }
            LabelValue::Array(values) => {
                self.push_byte(5)?;
                self.push_u32(values.len())?;
                for value in values {
                    self.push_value(value, depth + 1)?;
                }
            }
            LabelValue::KvList(values) => {
                self.push_byte(6)?;
                self.push_kv_list(values, depth + 1)?;
            }
        }
        Ok(())
    }

    fn push_kind(&mut self, kind: SeriesKind) -> Result<(), IdentityError> {
        match kind {
            SeriesKind::Gauge => self.push_byte(0),
            SeriesKind::Sum {
                temporality,
                monotonic,
            } => {
                self.push_byte(1)?;
                self.push_temporality(temporality)?;
                self.push_byte(u8::from(monotonic))
            }
            SeriesKind::Histogram { temporality } => {
                self.push_byte(2)?;
                self.push_temporality(temporality)
            }
            SeriesKind::ExponentialHistogram { temporality } => {
                self.push_byte(3)?;
                self.push_temporality(temporality)
            }
            SeriesKind::Summary => self.push_byte(4),
        }
    }

    fn push_temporality(&mut self, temporality: Temporality) -> Result<(), IdentityError> {
        self.push_byte(match temporality {
            Temporality::Delta => 0,
            Temporality::Cumulative => 1,
        })
    }
}

fn validate_sorted_keys<'a>(keys: impl IntoIterator<Item = &'a str>) -> Result<(), IdentityError> {
    let mut previous = None;
    for key in keys {
        if key.is_empty() {
            return Err(IdentityError::EmptyLabelKey);
        }
        if previous == Some(key) {
            return Err(IdentityError::DuplicateKey {
                key: key.to_owned(),
            });
        }
        previous = Some(key);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use proptest::prelude::*;

    use super::*;

    fn base_identity<'a>(attributes: &'a [(&'a str, LabelValue)]) -> SeriesIdentity<'a> {
        SeriesIdentity {
            tenant: "default",
            resource: &[],
            scope_name: "scope",
            scope_version: "1.0",
            scope_attributes: &[],
            metric_name: "requests",
            unit: "{request}",
            kind: SeriesKind::Gauge,
            attributes,
        }
    }

    fn key(identity: &SeriesIdentity<'_>) -> SeriesKey {
        series_key(identity).unwrap().0
    }

    #[test]
    fn metric_series_label_order_is_canonical() {
        let first = [
            ("zone", LabelValue::Str("a".into())),
            ("attempt", LabelValue::Int(2)),
        ];
        let second = [
            ("attempt", LabelValue::Int(2)),
            ("zone", LabelValue::Str("a".into())),
        ];

        let (first_key, first_bytes) = series_key(&base_identity(&first)).unwrap();
        let (second_key, second_bytes) = series_key(&base_identity(&second)).unwrap();
        assert_eq!(first_bytes, second_bytes);
        assert_eq!(first_key, second_key);
    }

    #[test]
    fn metric_series_tenant_isolation_changes_key() {
        let mut acme = base_identity(&[]);
        acme.tenant = "acme";
        let mut beta = acme;
        beta.tenant = "beta";
        assert_ne!(key(&acme), key(&beta));
    }

    #[test]
    fn metric_series_each_identity_component_changes_key() {
        let resource = [("service", LabelValue::Str("api".into()))];
        let changed_resource = [("service", LabelValue::Str("worker".into()))];
        let scope_attributes = [("scope", LabelValue::Bool(true))];
        let changed_scope_attributes = [("scope", LabelValue::Bool(false))];
        let attributes = [("method", LabelValue::Str("GET".into()))];
        let changed_attributes = [("method", LabelValue::Str("POST".into()))];
        let original = SeriesIdentity {
            tenant: "acme",
            resource: &resource,
            scope_name: "otel/sdk",
            scope_version: "1.0",
            scope_attributes: &scope_attributes,
            metric_name: "http.requests",
            unit: "{request}",
            kind: SeriesKind::Sum {
                temporality: Temporality::Cumulative,
                monotonic: true,
            },
            attributes: &attributes,
        };
        let original_key = key(&original);

        let mut changes = Vec::new();
        changes.push(SeriesIdentity {
            tenant: "beta",
            ..original
        });
        changes.push(SeriesIdentity {
            resource: &changed_resource,
            ..original
        });
        changes.push(SeriesIdentity {
            scope_name: "other",
            ..original
        });
        changes.push(SeriesIdentity {
            scope_version: "2.0",
            ..original
        });
        changes.push(SeriesIdentity {
            scope_attributes: &changed_scope_attributes,
            ..original
        });
        changes.push(SeriesIdentity {
            metric_name: "http.errors",
            ..original
        });
        changes.push(SeriesIdentity {
            unit: "1",
            ..original
        });
        changes.push(SeriesIdentity {
            kind: SeriesKind::Gauge,
            ..original
        });
        changes.push(SeriesIdentity {
            kind: SeriesKind::Sum {
                temporality: Temporality::Delta,
                monotonic: true,
            },
            ..original
        });
        changes.push(SeriesIdentity {
            kind: SeriesKind::Sum {
                temporality: Temporality::Cumulative,
                monotonic: false,
            },
            ..original
        });
        changes.push(SeriesIdentity {
            attributes: &changed_attributes,
            ..original
        });

        for changed in changes {
            assert_ne!(original_key, key(&changed), "changed identity: {changed:?}");
        }
    }

    #[test]
    fn metric_series_value_types_and_float_bits_are_distinct() {
        let values = [
            LabelValue::Str("1".into()),
            LabelValue::Int(1),
            LabelValue::Double(1.0),
            LabelValue::Bool(true),
            LabelValue::Bytes(b"1".to_vec()),
        ];
        let keys: HashSet<_> = values
            .into_iter()
            .map(|value| key(&base_identity(&[("value", value)])))
            .collect();
        assert_eq!(keys.len(), 5);

        let positive_zero = [("value", LabelValue::Double(0.0))];
        let negative_zero = [("value", LabelValue::Double(-0.0))];
        assert_ne!(
            key(&base_identity(&positive_zero)),
            key(&base_identity(&negative_zero))
        );

        let canonical_nan = [("value", LabelValue::Double(f64::NAN))];
        let signed_nan = [(
            "value",
            LabelValue::Double(f64::from_bits(f64::NAN.to_bits() | (1 << 63))),
        )];
        assert_eq!(
            key(&base_identity(&canonical_nan)),
            key(&base_identity(&signed_nan))
        );
    }

    #[test]
    fn metric_series_nested_kv_lists_sort_but_arrays_do_not() {
        let first = [(
            "nested",
            LabelValue::Array(vec![
                LabelValue::KvList(vec![
                    ("b".into(), LabelValue::Int(2)),
                    ("a".into(), LabelValue::Int(1)),
                ]),
                LabelValue::KvList(vec![("c".into(), LabelValue::Bool(true))]),
            ]),
        )];
        let reordered_map = [(
            "nested",
            LabelValue::Array(vec![
                LabelValue::KvList(vec![
                    ("a".into(), LabelValue::Int(1)),
                    ("b".into(), LabelValue::Int(2)),
                ]),
                LabelValue::KvList(vec![("c".into(), LabelValue::Bool(true))]),
            ]),
        )];
        let reversed_array = [(
            "nested",
            LabelValue::Array(vec![
                LabelValue::KvList(vec![("c".into(), LabelValue::Bool(true))]),
                LabelValue::KvList(vec![
                    ("a".into(), LabelValue::Int(1)),
                    ("b".into(), LabelValue::Int(2)),
                ]),
            ]),
        )];

        assert_eq!(
            key(&base_identity(&first)),
            key(&base_identity(&reordered_map))
        );
        assert_ne!(
            key(&base_identity(&first)),
            key(&base_identity(&reversed_array))
        );
    }

    #[test]
    fn metric_series_refuses_invalid_identities() {
        let duplicate = [("same", LabelValue::Int(1)), ("same", LabelValue::Int(2))];
        assert_eq!(
            canonical_bytes(&base_identity(&duplicate)),
            Err(IdentityError::DuplicateKey { key: "same".into() })
        );

        let nested_duplicate = [(
            "outer",
            LabelValue::KvList(vec![
                ("same".into(), LabelValue::Int(1)),
                ("same".into(), LabelValue::Int(2)),
            ]),
        )];
        assert_eq!(
            canonical_bytes(&base_identity(&nested_duplicate)),
            Err(IdentityError::DuplicateKey { key: "same".into() })
        );

        let empty_key = [("", LabelValue::Int(1))];
        assert_eq!(
            canonical_bytes(&base_identity(&empty_key)),
            Err(IdentityError::EmptyLabelKey)
        );

        let mut empty_metric = base_identity(&[]);
        empty_metric.metric_name = "";
        assert_eq!(
            canonical_bytes(&empty_metric),
            Err(IdentityError::EmptyMetricName)
        );

        let mut invalid_tenant = base_identity(&[]);
        invalid_tenant.tenant = "acme.corp";
        assert_eq!(
            canonical_bytes(&invalid_tenant),
            Err(IdentityError::InvalidTenant {
                tenant: "acme.corp".into()
            })
        );

        let mut nested = LabelValue::Int(1);
        for _ in 0..9 {
            nested = LabelValue::Array(vec![nested]);
        }
        let too_deep = [("nested", nested)];
        assert_eq!(
            canonical_bytes(&base_identity(&too_deep)),
            Err(IdentityError::NestingTooDeep)
        );

        let too_large = [("large", LabelValue::Str("x".repeat(70_000)))];
        assert_eq!(
            canonical_bytes(&base_identity(&too_large)),
            Err(IdentityError::EncodingTooLarge)
        );
    }

    #[test]
    fn metric_series_lengths_prevent_concatenation_ambiguity() {
        let mut first = base_identity(&[]);
        first.metric_name = "ab";
        first.unit = "c";
        let mut second = first;
        second.metric_name = "a";
        second.unit = "bc";
        assert_ne!(key(&first), key(&second));

        let short_key = [("a", LabelValue::Str("bc".into()))];
        let long_key = [("ab", LabelValue::Str("c".into()))];
        assert_ne!(
            key(&base_identity(&short_key)),
            key(&base_identity(&long_key))
        );
    }

    #[test]
    fn metric_series_collision_verification_refuses_aliasing() {
        let original_attributes = [("method", LabelValue::Str("GET".into()))];
        let candidate_attributes = [("method", LabelValue::Str("POST".into()))];
        let original = base_identity(&original_attributes);
        let candidate = base_identity(&candidate_attributes);
        let (original_key, canonical) = series_key(&original).unwrap();

        assert_eq!(
            verify_identity(&original_key, &canonical, &original),
            Ok(Verified::Same)
        );
        assert_eq!(
            verify_identity(&original_key, &canonical, &candidate),
            Err(IdentityError::KeyCollision { key: original_key })
        );
    }

    #[test]
    fn metric_series_pinned_version_one_key() {
        let resource = [("service.name", LabelValue::Str("api".into()))];
        let attributes = [
            ("http.method", LabelValue::Str("GET".into())),
            ("http.status_code", LabelValue::Int(200)),
        ];
        let identity = SeriesIdentity {
            tenant: "default",
            resource: &resource,
            scope_name: "otel/sdk",
            scope_version: "1.0",
            scope_attributes: &[],
            metric_name: "http.server.duration",
            unit: "ms",
            kind: SeriesKind::Histogram {
                temporality: Temporality::Cumulative,
            },
            attributes: &attributes,
        };

        assert_eq!(
            key(&identity).to_string(),
            "d6a1127f8f01d92140b673a7a8ff977e"
        );
    }

    #[test]
    fn metric_series_key_text_round_trip_and_refusal() {
        let key = key(&base_identity(&[]));
        assert_eq!(key.to_string().parse(), Ok(key));
        assert_eq!(
            "0123456789ABCDEF0123456789ABCDEF".parse::<SeriesKey>(),
            Err(ParseSeriesKeyError::InvalidCharacter)
        );
    }

    fn arbitrary_label_value() -> impl Strategy<Value = LabelValue> {
        let leaf = prop_oneof![
            any::<String>().prop_map(LabelValue::Str),
            any::<bool>().prop_map(LabelValue::Bool),
            any::<i64>().prop_map(LabelValue::Int),
            any::<u64>().prop_map(|bits| LabelValue::Double(f64::from_bits(bits))),
            proptest::collection::vec(any::<u8>(), 0..32).prop_map(LabelValue::Bytes),
        ];
        leaf.prop_recursive(3, 16, 4, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(LabelValue::Array),
                proptest::collection::vec(inner, 0..4).prop_map(|values| {
                    LabelValue::KvList(
                        values
                            .into_iter()
                            .enumerate()
                            .map(|(index, value)| (format!("nested-{index}"), value))
                            .collect(),
                    )
                }),
            ]
        })
    }

    proptest! {
        #[test]
        fn metric_series_random_label_shuffle_is_stable_and_extra_label_changes_key(
            values in proptest::collection::vec(arbitrary_label_value(), 0..=16),
            rotation in any::<usize>(),
        ) {
            let owned: Vec<_> = values
                .into_iter()
                .enumerate()
                .map(|(index, value)| (format!("label-{index:02}"), value))
                .collect();
            let labels: Vec<_> = owned
                .iter()
                .map(|(name, value)| (name.as_str(), value.clone()))
                .collect();
            let mut shuffled = labels.clone();
            if !shuffled.is_empty() {
                let len = shuffled.len();
                shuffled.rotate_left(rotation % len);
            }

            let original_key = key(&base_identity(&labels));
            prop_assert_eq!(original_key, key(&base_identity(&shuffled)));

            let mut extended = labels;
            extended.push(("extra", LabelValue::Bool(true)));
            prop_assert_ne!(original_key, key(&base_identity(&extended)));
        }
    }
}
