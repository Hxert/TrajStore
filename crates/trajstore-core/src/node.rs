use crate::{
    Result,
    codec::{Cursor, Value, put_bytes, put_uleb, sha},
    error::corrupt,
};

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Body {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Object(Vec<(String, u64)>),
    Array {
        root: u64,
        len: u64,
    },
    Leaf(Vec<u64>),
    Inner {
        height: u64,
        children: Vec<(u64, u64)>,
    },
    Flat(Vec<u64>),
}

impl Body {
    pub fn kind(&self) -> u8 {
        match self {
            Self::Null => 1,
            Self::Bool(_) => 2,
            Self::Number(_) => 3,
            Self::String(_) => 4,
            Self::Object(_) => 5,
            Self::Array { .. } => 6,
            Self::Leaf(_) => 7,
            Self::Inner { .. } => 8,
            Self::Flat(_) => 9,
        }
    }
    pub fn children(&self) -> Vec<u64> {
        match self {
            Self::Object(v) => v.iter().map(|(_, id)| *id).collect(),
            Self::Array { root, .. } => vec![*root],
            Self::Leaf(v) | Self::Flat(v) => v.clone(),
            Self::Inner { children, .. } => children.iter().map(|(id, _)| *id).collect(),
            _ => Vec::new(),
        }
    }
    fn encode_with(
        &self,
        mut child: impl FnMut(u64, &mut Vec<u8>) -> Result<()>,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        match self {
            Self::Null => {}
            Self::Bool(b) => out.push(u8::from(*b)),
            Self::Number(s) | Self::String(s) => put_bytes(s.as_bytes(), &mut out),
            Self::Object(fields) => {
                put_uleb(fields.len() as u64, &mut out);
                for (key, id) in fields {
                    put_bytes(key.as_bytes(), &mut out);
                    child(*id, &mut out)?;
                }
            }
            Self::Array { root, len } => {
                child(*root, &mut out)?;
                put_uleb(*len, &mut out);
            }
            Self::Leaf(items) | Self::Flat(items) => {
                put_uleb(items.len() as u64, &mut out);
                for id in items {
                    child(*id, &mut out)?;
                }
            }
            Self::Inner { height, children } => {
                put_uleb(*height, &mut out);
                put_uleb(children.len() as u64, &mut out);
                for (id, count) in children {
                    child(*id, &mut out)?;
                    put_uleb(*count, &mut out);
                }
            }
        }
        Ok(out)
    }
    pub fn encoded(&self) -> Vec<u8> {
        self.encode_with(|id, out| {
            out.extend_from_slice(&id.to_le_bytes());
            Ok(())
        })
        .expect("physical node encoding is infallible")
    }
    pub fn fingerprint(&self, mut digest: impl FnMut(u64) -> Result<[u8; 32]>) -> Result<[u8; 32]> {
        let body = self.encode_with(|id, out| {
            out.extend_from_slice(&digest(id)?);
            Ok(())
        })?;
        let mut bytes = Vec::with_capacity(17 + body.len());
        bytes.extend_from_slice(b"TSNODE1\0");
        bytes.push(self.kind());
        bytes.extend_from_slice(&(body.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&body);
        Ok(sha(&bytes))
    }
    fn decode(kind: u8, bytes: &[u8]) -> Result<Self> {
        let mut c = Cursor::new(bytes);
        let value = match kind {
            1 => Self::Null,
            2 => Self::Bool(match c.u8()? {
                0 => false,
                1 => true,
                _ => return Err(corrupt("boolean tag")),
            }),
            3 => {
                let n = c.string()?;
                if !matches!(Value::parse(n.as_bytes()), Ok(Value::Number(ref parsed)) if parsed == &n)
                {
                    return Err(corrupt("number token"));
                }
                Self::Number(n)
            }
            4 => Self::String(c.string()?),
            5 => {
                let count = checked_count(&mut c, 9)?;
                let mut fields: Vec<(String, u64)> = Vec::with_capacity(count);
                for _ in 0..count {
                    let key = c.string()?;
                    if fields.last().is_some_and(|(last, _)| last >= &key) {
                        return Err(corrupt("object fields not strictly sorted"));
                    }
                    fields.push((key, c.u64()?));
                }
                Self::Object(fields)
            }
            6 => Self::Array {
                root: c.u64()?,
                len: c.uleb()?,
            },
            7 | 9 => {
                let count = checked_count(&mut c, 8)?;
                if kind == 7 && count > 64 {
                    return Err(corrupt("sequence leaf fanout"));
                }
                let mut items = Vec::with_capacity(count);
                for _ in 0..count {
                    items.push(c.u64()?);
                }
                if kind == 7 {
                    Self::Leaf(items)
                } else {
                    Self::Flat(items)
                }
            }
            8 => {
                let height = c.uleb()?;
                let count = checked_count(&mut c, 9)?;
                if height == 0 || height > 64 || count == 0 || count > 64 {
                    return Err(corrupt("sequence height/fanout"));
                }
                let mut children = Vec::with_capacity(count);
                let mut last = 0;
                for _ in 0..count {
                    let id = c.u64()?;
                    let cumulative = c.uleb()?;
                    if cumulative <= last {
                        return Err(corrupt("sequence cumulative counts"));
                    }
                    children.push((id, cumulative));
                    last = cumulative;
                }
                Self::Inner { height, children }
            }
            _ => return Err(corrupt("unknown node kind")),
        };
        c.finish()?;
        Ok(value)
    }
}

fn checked_count(c: &mut Cursor<'_>, min_bytes: usize) -> Result<usize> {
    let n = usize::try_from(c.uleb()?).map_err(|_| corrupt("item count overflow"))?;
    if n > (c.bytes.len() - c.pos) / min_bytes {
        return Err(corrupt("item count exceeds record bounds"));
    }
    Ok(n)
}

#[derive(Debug, Clone)]
pub(crate) struct Node {
    pub id: u64,
    pub trajectory: u64,
    pub digest: [u8; 32],
    pub body: Body,
}
impl Node {
    pub(crate) fn memory_bytes(&self) -> usize {
        let heap = match &self.body {
            Body::String(s) | Body::Number(s) => s.capacity(),
            Body::Object(fields) => fields.iter().fold(
                fields
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(String, u64)>()),
                |bytes, (key, _)| bytes.saturating_add(key.capacity()),
            ),
            Body::Leaf(items) | Body::Flat(items) => items.capacity().saturating_mul(8),
            Body::Inner { children, .. } => children.capacity().saturating_mul(16),
            _ => 0,
        };
        std::mem::size_of::<Self>().saturating_add(heap)
    }

    pub fn encode(&self) -> Vec<u8> {
        let body = self.body.encoded();
        let mut bytes = Vec::with_capacity(59 + body.len());
        bytes.extend_from_slice(&self.id.to_le_bytes());
        bytes.extend_from_slice(&self.trajectory.to_le_bytes());
        bytes.push(self.body.kind());
        put_uleb(body.len() as u64, &mut bytes);
        bytes.extend_from_slice(&self.digest);
        bytes.extend_from_slice(&body);
        bytes
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut c = Cursor::new(bytes);
        let id = c.u64()?;
        let trajectory = c.u64()?;
        let kind = c.u8()?;
        let len = usize::try_from(c.uleb()?).map_err(|_| corrupt("node length overflow"))?;
        let digest = c.take(32)?.try_into().expect("digest size");
        let body = Body::decode(kind, c.take(len)?)?;
        c.finish()?;
        if id == 0
            || trajectory == 0
            || body
                .children()
                .iter()
                .any(|child| *child == 0 || *child >= id)
        {
            return Err(corrupt("non-topological node reference"));
        }
        Ok(Self {
            id,
            trajectory,
            digest,
            body,
        })
    }
}
