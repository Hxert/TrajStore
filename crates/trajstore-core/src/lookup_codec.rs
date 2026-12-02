//! Versioned compact values for the derived index. Ordered keys do not change.
use super::NodeMeta;
use crate::{
    Result,
    codec::{Cursor, put_bytes, put_uleb},
    error::corrupt,
    format::Location,
    positions::{Edge, Relation},
};
use uuid::Uuid;

pub(super) const FILE_NAME: &str = "lookup-v2.redb";
pub(super) const SCHEMA_KEY: &[u8] = b"!";
/// Recognized earlier schemas; all upgrade by rebuilding from committed authority.
pub(super) const LEGACY_SCHEMAS: [&[u8]; 3] = [
    b"TSLOOKUP\x02NPB\x01",
    b"TSLOOKUP\x03NPB\x01PBG\x01",
    b"TSLOOKUP\x04NPB\x01PBG\x01SCP\x01",
];
/// 0.6: `y` scope-projection rows (`encode_scope`) and `V` placement rows
/// (placements.rs, design/trajstore_v0/placements_v060.md).
pub(super) const SCHEMA: &[u8] = b"TSLOOKUP\x05NPB\x01PBG\x01SCP\x01PLC\x01";

/// Fixed-width call projection for scope filtering: trajectory, source sequence,
/// flags, external CID. 25 bytes versus a full `CallRecord` JSON value, so scope
/// enumeration and per-candidate scope checks never decode the wide record.
pub(super) const SCOPE_ROW_BYTES: usize = 25;
pub(super) const SCOPE_VALID: u8 = 1;
pub(super) const SCOPE_HAS_EXTERNAL_CID: u8 = 2;

/// The subset of a call directory row needed to evaluate `Scope::contains`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ScopeRow {
    pub trajectory: u64,
    pub source_sequence: u64,
    pub valid: bool,
    pub external_cid: Option<u64>,
}

pub(super) fn encode_scope(row: &ScopeRow) -> Vec<u8> {
    let mut out = Vec::with_capacity(SCOPE_ROW_BYTES);
    out.extend_from_slice(&row.trajectory.to_be_bytes());
    out.extend_from_slice(&row.source_sequence.to_be_bytes());
    let mut flags = 0u8;
    if row.valid {
        flags |= SCOPE_VALID;
    }
    if row.external_cid.is_some() {
        flags |= SCOPE_HAS_EXTERNAL_CID;
    }
    out.push(flags);
    out.extend_from_slice(&row.external_cid.unwrap_or(0).to_be_bytes());
    out
}

pub(super) fn decode_scope(bytes: &[u8]) -> Result<ScopeRow> {
    if bytes.len() != SCOPE_ROW_BYTES {
        return Err(corrupt("compact scope row width"));
    }
    let trajectory = u64::from_be_bytes(bytes[..8].try_into().expect("checked width"));
    let source_sequence = u64::from_be_bytes(bytes[8..16].try_into().expect("checked width"));
    let flags = bytes[16];
    if flags & !(SCOPE_VALID | SCOPE_HAS_EXTERNAL_CID) != 0 || trajectory == 0 {
        return Err(corrupt("compact scope row flags/identity"));
    }
    let raw = u64::from_be_bytes(bytes[17..25].try_into().expect("checked width"));
    let external_cid = if flags & SCOPE_HAS_EXTERNAL_CID != 0 {
        if raw == 0 {
            return Err(corrupt("compact scope row external CID"));
        }
        Some(raw)
    } else {
        if raw != 0 {
            return Err(corrupt("compact scope row stray external CID"));
        }
        None
    };
    Ok(ScopeRow {
        trajectory,
        source_sequence,
        valid: flags & SCOPE_VALID != 0,
        external_cid,
    })
}

pub(super) fn encode_node(n: &NodeMeta) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    put_uleb(n.trajectory, &mut out);
    out.push(n.kind);
    out.extend_from_slice(&n.digest);
    out.extend_from_slice(n.location.file.as_bytes());
    put_uleb(n.location.page, &mut out);
    put_uleb(u64::from(n.location.slot), &mut out);
    out
}

pub(super) fn decode_node(id: u64, bytes: &[u8]) -> Result<NodeMeta> {
    let mut c = Cursor::new(bytes);
    let trajectory = c.uleb()?;
    let kind = c.u8()?;
    if id == 0 || trajectory == 0 || kind > 9 {
        return Err(corrupt("compact node identity/type"));
    }
    let digest = c.take(32)?.try_into().expect("checked width");
    let file = Uuid::from_slice(c.take(16)?).map_err(|_| corrupt("compact node UUID"))?;
    let page = c.uleb()?;
    let slot = u32::try_from(c.uleb()?).map_err(|_| corrupt("compact node slot overflow"))?;
    c.finish()?;
    Ok(NodeMeta {
        id,
        trajectory,
        kind,
        digest,
        location: Location { file, page, slot },
    })
}

pub(super) fn encode_relation(r: &Relation, slot: u64) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match r {
        Relation::Field { key, visible } => {
            out.push(u8::from(*visible));
            put_bytes(key.as_bytes(), &mut out);
        }
        Relation::Leaf { index } | Relation::Flat { index } => {
            if *index != slot {
                return Err(corrupt("compact edge slot disagreement"));
            }
            out.push(if matches!(r, Relation::Leaf { .. }) {
                2
            } else {
                5
            });
        }
        Relation::Inner { base, end } => {
            if base >= end {
                return Err(corrupt("compact inner interval"));
            }
            out.push(3);
            put_uleb(*base, &mut out);
            put_uleb(*end, &mut out);
        }
        Relation::Array { len } => {
            out.push(4);
            put_uleb(*len, &mut out);
        }
    }
    Ok(out)
}

fn relation(c: &mut Cursor<'_>, slot: u64) -> Result<Relation> {
    Ok(match c.u8()? {
        visible @ 0..=1 => Relation::Field {
            key: c.string()?,
            visible: visible == 1,
        },
        2 => Relation::Leaf { index: slot },
        3 => {
            let base = c.uleb()?;
            let end = c.uleb()?;
            if base >= end {
                return Err(corrupt("compact inner interval"));
            }
            Relation::Inner { base, end }
        }
        4 => Relation::Array { len: c.uleb()? },
        5 => Relation::Flat { index: slot },
        _ => return Err(corrupt("unknown compact edge tag")),
    })
}

pub(super) fn encode_forward(edge: &Edge) -> Result<Vec<u8>> {
    if edge.child == 0 {
        return Err(corrupt("compact edge child ID"));
    }
    let mut out = Vec::new();
    put_uleb(edge.child, &mut out);
    out.extend_from_slice(&encode_relation(&edge.relation, edge.slot)?);
    Ok(out)
}

fn check_key(key: &[u8], prefix: u8, width: usize) -> Result<()> {
    if key.len() != width || key.first() != Some(&prefix) {
        return Err(corrupt("compact edge key"));
    }
    Ok(())
}

pub(super) fn decode_forward(key: &[u8], bytes: &[u8]) -> Result<Edge> {
    check_key(key, b'P', 17)?;
    let slot = u64::from_be_bytes(key[9..17].try_into().expect("checked width"));
    let mut c = Cursor::new(bytes);
    let child = c.uleb()?;
    if child == 0 {
        return Err(corrupt("compact edge child ID"));
    }
    let relation = relation(&mut c, slot)?;
    c.finish()?;
    Ok(Edge {
        child,
        slot,
        relation,
    })
}

pub(super) fn decode_reverse(key: &[u8], bytes: &[u8]) -> Result<(u64, Relation)> {
    check_key(key, b'B', 25)?;
    let parent = u64::from_be_bytes(key[9..17].try_into().expect("checked width"));
    let slot = u64::from_be_bytes(key[17..25].try_into().expect("checked width"));
    let mut c = Cursor::new(bytes);
    let relation = relation(&mut c, slot)?;
    c.finish()?;
    Ok((parent, relation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paged::key;

    #[test]
    fn all_relation_types_preserve_occurrences_visibility_and_wide_values() {
        for slot in [0, 127, 128, u32::MAX as u64, u64::MAX] {
            for child in [1, 128, u32::MAX as u64 + 1, u64::MAX] {
                for relation in [
                    Relation::Field {
                        key: "a\0中文😀\"/".into(),
                        visible: false,
                    },
                    Relation::Field {
                        key: "".into(),
                        visible: true,
                    },
                    Relation::Leaf { index: slot },
                    Relation::Flat { index: slot },
                    Relation::Inner {
                        base: 128,
                        end: u64::MAX,
                    },
                    Relation::Array { len: u64::MAX },
                ] {
                    let edge = Edge {
                        child,
                        slot,
                        relation: relation.clone(),
                    };
                    let encoded = encode_forward(&edge).unwrap();
                    assert_eq!(
                        decode_forward(&key(b'P', &[99, slot]), &encoded).unwrap(),
                        edge
                    );
                    let encoded = encode_relation(&relation, slot).unwrap();
                    assert_eq!(
                        decode_reverse(&key(b'B', &[child, 99, slot]), &encoded).unwrap(),
                        (99, relation)
                    );
                }
            }
        }
        assert!(encode_relation(&Relation::Leaf { index: 2 }, 1).is_err());
        assert!(encode_relation(&Relation::Inner { base: 2, end: 2 }, 0).is_err());
    }

    #[test]
    fn large_field_and_duplicate_slots_are_lossless() {
        let field = "中文😀\0".repeat(100_000);
        let r = Relation::Field {
            key: field,
            visible: true,
        };
        let value = encode_relation(&r, 0).unwrap();
        assert_eq!(decode_reverse(&key(b'B', &[1, 5, 0]), &value).unwrap().1, r);
        for slot in [1, 2] {
            let v = encode_relation(&Relation::Flat { index: slot }, slot).unwrap();
            assert_eq!(
                decode_reverse(&key(b'B', &[1, 5, slot]), &v).unwrap().1,
                Relation::Flat { index: slot }
            );
        }
    }

    #[test]
    fn node_roundtrip_preserves_full_digest_uuid_and_integer_extremes() {
        for kind in 0..=9 {
            for number in [1, 127, 128, u32::MAX as u64, u64::MAX] {
                let n = NodeMeta {
                    id: number,
                    trajectory: number,
                    kind,
                    digest: [0x7f; 32],
                    location: Location {
                        file: Uuid::from_bytes([0xfe; 16]),
                        page: number,
                        slot: u32::MAX,
                    },
                };
                let bytes = encode_node(&n);
                let decoded = decode_node(n.id, &bytes).unwrap();
                assert_eq!(
                    serde_json::to_value(n).unwrap(),
                    serde_json::to_value(decoded).unwrap()
                );
            }
        }
    }

    #[test]
    fn malformed_values_and_keys_are_rejected_without_panics() {
        let edge = Edge {
            child: 1000,
            slot: 5,
            relation: Relation::Field {
                key: "中文😀".into(),
                visible: true,
            },
        };
        let k = key(b'P', &[1001, edge.slot]);
        let mut v = encode_forward(&edge).unwrap();
        for len in 0..v.len() {
            assert!(decode_forward(&k, &v[..len]).is_err());
        }
        v.push(0);
        assert!(decode_forward(&k, &v).is_err());
        assert!(decode_forward(&[], &[1, 2]).is_err());
        assert!(decode_reverse(&key(b'P', &[1, 2]), &[2]).is_err());
        let k = key(b'B', &[1, 2, 0]);
        for bytes in [
            vec![255],
            vec![1, 1, 255],
            vec![4, 0x80, 0],
            vec![4, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2],
            vec![3, 1, 1],
            vec![2, 0],
        ] {
            assert!(decode_reverse(&k, &bytes).is_err(), "{bytes:?}");
        }
        let n = NodeMeta {
            id: 1,
            trajectory: 1,
            kind: 4,
            digest: [7; 32],
            location: Location {
                file: Uuid::from_bytes([3; 16]),
                page: 0,
                slot: 0,
            },
        };
        let mut v = encode_node(&n);
        for len in 0..v.len() {
            assert!(decode_node(1, &v[..len]).is_err());
        }
        assert!(decode_node(0, &v).is_err());
        v.pop();
        put_uleb(u32::MAX as u64 + 1, &mut v);
        assert!(decode_node(1, &v).is_err());
        let mut v = encode_node(&n);
        v[1] = 255;
        assert!(decode_node(1, &v).is_err());
        let mut v = encode_node(&n);
        v.push(0);
        assert!(decode_node(1, &v).is_err());
    }
}
