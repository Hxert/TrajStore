//! Content-derived Unicode trigrams, independent of the query workload.
//! Postings only propose candidates. Exact substring matching and input placement
//! expansion remain responsible for search semantics and complete output.
use super::*;
use crate::codec::{Cursor, put_uleb};

/// Three Unicode scalar values fit in 63 bits without hashing or collisions.
pub(super) fn grams(text: &str) -> Vec<u64> {
    let mut chars = text.chars().map(|c| c as u64);
    let (Some(mut a), Some(mut b)) = (chars.next(), chars.next()) else {
        return Vec::new();
    };
    let mut unique = HashSet::new();
    for c in chars {
        unique.insert((a << 42) | (b << 21) | c);
        a = b;
        b = c;
    }
    let mut result: Vec<_> = unique.into_iter().collect();
    result.sort_unstable();
    result
}

fn valid_gram(key: u64) -> bool {
    key >> 63 == 0
        && [42, 21, 0]
            .into_iter()
            .all(|shift| char::from_u32(((key >> shift) & 0x1f_ffff) as u32).is_some())
}

fn encode(id: u64, keys: &[u64]) -> Vec<u8> {
    let mut bytes = id.to_le_bytes().to_vec();
    put_uleb(keys.len() as u64, &mut bytes);
    let mut previous = 0;
    for &key in keys {
        put_uleb(key - previous, &mut bytes);
        previous = key;
    }
    bytes
}

pub(super) fn decode(bytes: &[u8]) -> Result<(u64, Vec<u64>)> {
    let mut cursor = Cursor::new(bytes);
    let id = cursor.u64()?;
    let count =
        usize::try_from(cursor.uleb()?).map_err(|_| corrupt("text index count overflow"))?;
    // Every delta needs at least one byte. Do not allocate from an unchecked count.
    if id == 0 || count > bytes.len() - cursor.pos {
        return Err(corrupt("text index row length/ID"));
    }
    let mut keys = Vec::with_capacity(count);
    let mut previous = 0u64;
    for i in 0..count {
        let delta = cursor.uleb()?;
        let key = previous
            .checked_add(delta)
            .ok_or_else(|| corrupt("trigram overflow"))?;
        if (i > 0 && delta == 0) || !valid_gram(key) {
            return Err(corrupt("invalid/unsorted trigram"));
        }
        keys.push(key);
        previous = key;
    }
    cursor.finish()?;
    Ok((id, keys))
}

impl Store {
    pub(super) fn persist_text_index(
        &self,
        manifest: &mut Manifest,
        batch: &mut Batch,
    ) -> Result<u64> {
        if !self.format.options.text_index {
            return Ok(0);
        }
        let mut added = 0;
        let records = batch.pending.prefix(b"N")?.filter_map(|r| {
            let result = (|| {
                let (_, v) = r?;
                let node = Node::decode(&v)?;
                if let Body::String(text) = node.body {
                    added += 1;
                    Ok(Some((node.id, encode(node.id, &grams(&text)))))
                } else {
                    Ok(None)
                }
            })();
            match result {
                Ok(Some(r)) => Some(Ok(r)),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            }
        });
        let files = format::write_records_stream(
            &self.root,
            self.format.uuid,
            manifest.generation,
            FileKind::TextIndex,
            records,
            self.format.options.page_bytes,
            |_, _| Ok(()),
        )?;
        let bytes = files.iter().map(|f| f.bytes).sum();
        manifest.files.extend(files);
        let index = manifest
            .text_index
            .as_mut()
            .ok_or_else(|| corrupt("text index coverage missing"))?;
        index.max_node = manifest.max_node;
        index.strings += added;
        Ok(bytes)
    }
    pub(super) fn verify_text_index(&mut self) -> Result<()> {
        if self.manifest.text_index.is_none() {
            return Ok(());
        }
        let view = self.catalog.view();
        let mut pairs = 0;
        let mut strings = 0;
        for id in 1..=self.manifest.max_node {
            if self.node_meta(id)?.kind != 4 {
                continue;
            }
            strings += 1;
            if view.get(&key(b'X', &[id]))?.is_none() {
                return Err(corrupt("text index string coverage"));
            }
            let node = self.node(id)?;
            let Body::String(ref text) = node.body else {
                return Err(corrupt("text index node type"));
            };
            for gram in grams(text) {
                if !catalog::posting_contains(&view, gram, id)? {
                    return Err(corrupt("text index disagrees with string"));
                }
                pairs += 1;
            }
        }
        if pairs != self.catalog.totals.postings || strings != self.catalog.totals.strings {
            return Err(corrupt("text index coverage count"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unicode_grams_round_trip_and_reject_malformed_rows() {
        for s in ["", "ab", "aaaa", "中😀a\0bc", "e\u{301} é\n", "\0\0\0"] {
            let keys = grams(s);
            assert!(keys.iter().all(|k| valid_gram(*k)));
            assert_eq!(decode(&encode(19, &keys)).unwrap(), (19, keys));
        }
        assert_ne!(grams("éab"), grams("e\u{301}ab"));
        assert!(decode(&encode(0, &[])).is_err());
        assert!(decode(&encode(1, &[u64::MAX])).is_err());
        assert!(decode(&encode(1, &[0, 0])).is_err());
        let row = encode(1, &grams("abcdef"));
        for n in 0..row.len() {
            assert!(decode(&row[..n]).is_err());
        }
    }
}
