//! Content digests over canonical JSON (ADR 0005).
//!
//! Canonical form: the value is serialized with `serde_json`, then rewritten
//! with object keys sorted lexicographically (by UTF-8 bytes), no
//! insignificant whitespace, and serde_json's number/string formatting. The
//! digest is `sha256:` + lower-case hex of SHA-256 over those bytes. Sorting is
//! done here explicitly so the result does not depend on serde_json's
//! `preserve_order` feature being enabled elsewhere in the dependency graph.
//!
//! **Absent ≡ default for additive fields.** Object members whose value is
//! `null`, `[]` or an object with only such members are omitted (array
//! elements are kept). Adding an
//! `Option`, `Vec` or map field to a digested type (the permitted, additive
//! kind of contract change) therefore leaves the digest of every existing value
//! unchanged, so old revisions keep verifying. Rules for digested types: new
//! fields must be `Option`, collections, or carry
//! `skip_serializing_if` for their default; map *values* in digested types must
//! never be null/empty (an entry would be indistinguishable from no entry).
//! Changing the meaning of digested data still requires bumping the owning
//! digest schema (`PLAN_DIGEST_SCHEMA`, `SCOPE_DIGEST_SCHEMA`).

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// A `sha256:<hex>` content digest.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ContentDigest(String);

impl ContentDigest {
    const PREFIX: &'static str = "sha256:";

    /// Digest raw bytes.
    pub fn of_bytes(bytes: &[u8]) -> Self {
        Self(format!(
            "{}{}",
            Self::PREFIX,
            hex::encode(Sha256::digest(bytes))
        ))
    }

    /// Digest the canonical JSON form of a serializable value.
    pub fn of_canonical<T: Serialize + ?Sized>(value: &T) -> Result<Self, serde_json::Error> {
        Ok(Self::of_bytes(canonical_json(value)?.as_bytes()))
    }

    /// Borrow the `sha256:<hex>` string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ContentDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for ContentDigest {
    type Error = String;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        let hex_part = s
            .strip_prefix(Self::PREFIX)
            .ok_or_else(|| format!("digest `{s}` must start with `sha256:`"))?;
        if hex_part.len() == 64
            && hex_part
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            Ok(Self(s))
        } else {
            Err(format!(
                "digest `{s}` must contain 64 lower-case hex characters"
            ))
        }
    }
}

impl From<ContentDigest> for String {
    fn from(d: ContentDigest) -> String {
        d.0
    }
}

/// Serialize `value` to canonical JSON (sorted keys, compact, `null`/`[]`/`{}`
/// object members omitted).
pub fn canonical_json<T: Serialize + ?Sized>(value: &T) -> Result<String, serde_json::Error> {
    let value = serde_json::to_value(value)?;
    let mut out = String::new();
    write_canonical(&value, &mut out)?;
    Ok(out)
}

fn is_absent(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::Array(a) => a.is_empty(),
        Value::Object(o) => o.values().all(is_absent),
        _ => false,
    }
}

fn write_canonical(value: &Value, out: &mut String) -> Result<(), serde_json::Error> {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().filter(|(_, v)| !is_absent(v)).collect();
            entries.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
            out.push('{');
            for (i, (k, v)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k)?);
                out.push(':');
                write_canonical(v, out)?;
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, v) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(v, out)?;
            }
            out.push(']');
        }
        scalar => out.push_str(&serde_json::to_string(scalar)?),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keys_are_sorted_recursively() {
        let v = json!({"b": 1, "a": {"d": [3, {"z": 1, "y": 2}], "c": "x"}});
        assert_eq!(
            canonical_json(&v).unwrap(),
            r#"{"a":{"c":"x","d":[3,{"y":2,"z":1}]},"b":1}"#
        );
    }

    #[test]
    fn added_optional_or_empty_members_do_not_change_the_digest() {
        let old = json!({"a": 1, "list": [null, []], "o": {"x": "y"}});
        let new = json!({"a": 1, "list": [null, []], "o": {"x": "y", "n": null}, "added": null, "tags": [], "extra": {"deep": null, "e": []}});
        assert_eq!(canonical_json(&old).unwrap(), canonical_json(&new).unwrap());
        assert_eq!(
            canonical_json(&old).unwrap(),
            r#"{"a":1,"list":[null,[]],"o":{"x":"y"}}"#
        );
        let set = json!({"a": 1, "list": [null, []], "o": {"x": "y"}, "added": "v"});
        assert_ne!(canonical_json(&old).unwrap(), canonical_json(&set).unwrap());
    }

    #[test]
    fn known_digest() {
        // sha256("{}")
        assert_eq!(
            ContentDigest::of_canonical(&json!({})).unwrap().as_str(),
            "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
        );
    }

    #[test]
    fn digest_string_validation() {
        assert!(serde_json::from_str::<ContentDigest>("\"md5:abc\"").is_err());
        assert!(serde_json::from_str::<ContentDigest>("\"sha256:abc\"").is_err());
        let d = ContentDigest::of_bytes(b"x");
        let json = serde_json::to_string(&d).unwrap();
        assert_eq!(serde_json::from_str::<ContentDigest>(&json).unwrap(), d);
    }
}
