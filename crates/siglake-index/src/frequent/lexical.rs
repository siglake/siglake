//! Select one exact count without allocating an entire dictionary of strings.
use serde::de::{DeserializeSeed, Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;
use std::fmt;

pub(super) fn lookup(map: &RawValue, term: &str) -> Option<u64> {
    struct IsKey<'a>(&'a str);
    impl<'de> DeserializeSeed<'de> for IsKey<'_> {
        type Value = bool;
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<bool, D::Error> {
            d.deserialize_str(self)
        }
    }
    impl Visitor<'_> for IsKey<'_> {
        type Value = bool;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a dictionary key")
        }
        fn visit_str<E: serde::de::Error>(self, key: &str) -> Result<bool, E> {
            Ok(key == self.0)
        }
    }

    struct Lookup<'a>(&'a str);
    impl<'de> Visitor<'de> for Lookup<'_> {
        type Value = Option<u64>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a dictionary of row counts")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut found = None;
            while let Some(matched) = map.next_key_seed(IsKey(self.0))? {
                let count: u64 = map.next_value()?;
                if matched {
                    found = Some(count);
                }
            }
            Ok(found)
        }
    }
    let mut de = serde_json::Deserializer::from_str(map.get());
    de.deserialize_map(Lookup(term)).ok()?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn escaped_keys_match_and_malformed_counts_decline() {
        let map = RawValue::from_string(r#"{"caf\u00e9":4,"other":7,"café":9}"#.into()).unwrap();
        assert_eq!(lookup(&map, "café"), Some(9));
        assert_eq!(lookup(&map, "absent"), None);
        let bad = RawValue::from_string(r#"{"wanted":4,"other":-2}"#.into()).unwrap();
        assert_eq!(lookup(&bad, "wanted"), None);
    }
}
