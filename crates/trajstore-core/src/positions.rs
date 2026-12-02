//! Persistent local edge transforms. Occurrences remain distinct by parent slot.
use crate::{CallId, Result, node::Body};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Relation {
    Field { key: String, visible: bool },
    Leaf { index: u64 },
    Inner { base: u64, end: u64 },
    Array { len: u64 },
    Flat { index: u64 },
}
impl Relation {
    pub fn visible(&self) -> bool {
        !matches!(self, Self::Field { visible: false, .. })
    }
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Edge {
    pub child: u64,
    pub slot: u64,
    pub relation: Relation,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "table", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum IndexRecord {
    Node { id: u64, edges: Vec<Edge> },
    Root { call_id: CallId, root: u64 },
}
impl IndexRecord {
    pub fn key(&self) -> (u8, u64) {
        match self {
            Self::Node { id, .. } => (0, *id),
            Self::Root { call_id, .. } => (1, call_id.0),
        }
    }
}

pub(crate) fn edges(
    body: &Body,
    mut is_base64: impl FnMut(u64) -> Result<bool>,
) -> Result<Vec<Edge>> {
    let mut result = Vec::new();
    let mut add = |child, relation| {
        result.push(Edge {
            child,
            slot: result.len() as u64,
            relation,
        });
    };
    match body {
        Body::Object(fields) => {
            let hidden = match fields.iter().find(|(k, _)| k == "type") {
                Some((_, id)) => is_base64(*id)?,
                None => false,
            };
            for (key, id) in fields {
                add(
                    *id,
                    Relation::Field {
                        key: key.clone(),
                        visible: !(hidden && key == "data"),
                    },
                );
            }
        }
        Body::Array { root, len } => add(*root, Relation::Array { len: *len }),
        Body::Leaf(items) => {
            for (index, id) in items.iter().enumerate() {
                add(
                    *id,
                    Relation::Leaf {
                        index: index as u64,
                    },
                );
            }
        }
        Body::Flat(items) => {
            for (index, id) in items.iter().enumerate() {
                add(
                    *id,
                    Relation::Flat {
                        index: index as u64,
                    },
                );
            }
        }
        Body::Inner { children, .. } => {
            let mut base = 0;
            for (id, end) in children {
                add(*id, Relation::Inner { base, end: *end });
                base = *end;
            }
        }
        _ => {}
    }
    Ok(result)
}
