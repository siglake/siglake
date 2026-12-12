# Metric series identity

Status: format version 1, introduced for the Siglake 0.6.0 metrics work. This
module is a pure identity definition. Registry storage, postings, admission and
runtime wiring belong to later metrics slices.

## Identity

A series identity contains these fields, in this order:

1. the validated tenant;
2. resource attributes;
3. instrumentation scope name;
4. instrumentation scope version;
5. instrumentation scope attributes;
6. metric name;
7. unit;
8. metric kind and its properties; and
9. point attributes.

The kind is gauge, sum, histogram, exponential histogram or summary. Sum
identity includes aggregation temporality and the monotonic flag. Histogram and
exponential-histogram identity includes aggregation temporality. Temporality is
delta or cumulative.

The metric description is metadata and is not identity. Exemplar trace IDs,
span IDs and filtered attributes are observations attached to points and are
also excluded. A change to an included field creates a different series; a
change to an excluded field does not.

Label values preserve all seven OTLP `AnyValue` arms: string, Boolean, signed
64-bit integer, binary64 floating point, bytes, ordered array and key-value
list. Values are never converted to strings. Arrays preserve element order.
Attribute sets and key-value lists sort entries by the UTF-8 bytes of their
keys, so caller order does not affect identity.

The tenant is required and is the first encoded field. It must be accepted by
`siglake_core::tenant::sanitize_tenant`; the returned trimmed tenant is the
encoded value. The same telemetry under two tenants therefore has two keys.

## Canonical byte format

All integers use little-endian byte order. The first byte is the format version,
currently `1`. The remaining fields use the identity order above. Strings and
byte strings are a four-byte unsigned byte length followed by those bytes.
Sequences are a four-byte unsigned element count followed by their elements.

Resource attributes, scope attributes and point attributes are each encoded as
a sequence after sorting by key bytes. An entry is:

1. key byte length (`u32`) and key UTF-8 bytes;
2. one value type tag; and
3. the typed value encoding.

The value tags and encodings are:

| Tag | OTLP arm | Encoding after the tag |
|---:|---|---|
| 0 | string | `u32` byte length, then UTF-8 bytes |
| 1 | Boolean | one byte: `0` or `1` |
| 2 | integer | eight-byte `i64` bit pattern |
| 3 | double | eight-byte `f64` bit pattern |
| 4 | bytes | `u32` byte length, then bytes |
| 5 | array | `u32` element count, then typed values in order |
| 6 | key-value list | `u32` entry count, then sorted entries |

Positive and negative zero retain their distinct IEEE 754 bit patterns. Every
NaN bit pattern maps to Rust's canonical `f64::NAN` bit pattern before encoding.

Metric kinds use these tags:

| Tag | Kind | Following bytes |
|---:|---|---|
| 0 | gauge | none |
| 1 | sum | temporality tag, then monotonic byte (`0` or `1`) |
| 2 | histogram | temporality tag |
| 3 | exponential histogram | temporality tag |
| 4 | summary | none |

The temporality tag is `0` for delta and `1` for cumulative. Fixed field order,
length or count prefixes for every variable-length component, and separate type
tags make the encoding injective. An outside reader can reproduce a key by
encoding version 1 exactly as described, hashing the bytes with SHA-256, taking
the first 16 digest bytes and formatting those bytes as 32 lowercase hexadecimal
characters.

For example, the pinned test identity is tenant `default`, resource
`service.name=Str("api")`, scope `otel/sdk` version `1.0`, metric
`http.server.duration`, unit `ms`, cumulative histogram, and point attributes
`http.method=Str("GET")` and `http.status_code=Int(200)`. Its version-1 key is
`d6a1127f8f01d92140b673a7a8ff977e`.

## Refusals

Canonicalization refuses an identity when:

- a label set or nested key-value list repeats a key;
- a label key is empty;
- the metric name is empty;
- the tenant validator refuses the tenant;
- a label value is nested more than eight container levels deep; or
- the complete canonical encoding would exceed 65,536 bytes.

OTLP requires key-value-list keys to be unique and leaves receiver behavior
unpredictable when they are not. Refusal avoids choosing one of several values
for the same key. The depth and byte limits bound canonicalization work before a
registry or admission path exists.

## Collision verification

The registry stores the canonical bytes beside the 128-bit key. The first
canonical identity stored under a key wins. A candidate for an existing key is
canonicalized again and compared byte for byte with the stored identity. Equal
bytes identify the same series. Different bytes are a key collision and are
refused; the candidate is never aliased to the stored series.
