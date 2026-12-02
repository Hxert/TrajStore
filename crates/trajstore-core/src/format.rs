//! Framed immutable files and checksummed commits; reads 1.0 and writes 1.1 pages.
use crate::{Error, Result, codec::sha, error::corrupt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::Arc,
};
use uuid::Uuid;

pub(crate) const FILE_HEADER: usize = 64;
pub(crate) const PAGE_HEADER: usize = 80;
pub(crate) const FOOTER: usize = 64;
pub(crate) const DIRECTORY_ENTRY: usize = 40;
pub(crate) const COMMIT_BYTES: usize = 128;
const SEGMENT_TARGET: u64 = 64 * 1024 * 1024;

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[repr(u16)]
pub(crate) enum FileKind {
    Content = 1,
    Structure = 2,
    Catalog = 3,
    Index = 4,
    Manifest = 5,
    TextIndex = 6,
}
impl FileKind {
    pub fn folder(self) -> &'static str {
        match self {
            Self::Content | Self::Structure => "segments",
            Self::Catalog => "catalogs",
            Self::Index => "indexes",
            Self::Manifest => "manifests",
            Self::TextIndex => "text_indexes",
        }
    }
    fn page_kind(self) -> u8 {
        match self {
            Self::Content => 1,
            Self::Structure => 2,
            Self::Catalog => 3,
            Self::Index => 5,
            Self::Manifest => 8,
            Self::TextIndex => 6,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileRef {
    pub uuid: Uuid,
    pub kind: FileKind,
    pub generation: u64,
    pub bytes: u64,
    pub sha256: [u8; 32],
}
impl FileRef {
    pub fn path(&self, root: &Path) -> PathBuf {
        file_path(root, self.kind, self.uuid)
    }
}
pub(crate) fn file_path(root: &Path, kind: FileKind, uuid: Uuid) -> PathBuf {
    root.join(kind.folder()).join(format!("{uuid}.tsf"))
}
pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}
pub(crate) fn hash_file(path: &Path) -> Result<[u8; 32]> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65536];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().into())
}
fn put16(buf: &mut [u8], at: usize, value: u16) {
    buf[at..at + 2].copy_from_slice(&value.to_le_bytes());
}
fn put32(buf: &mut [u8], at: usize, value: u32) {
    buf[at..at + 4].copy_from_slice(&value.to_le_bytes());
}
fn put64(buf: &mut [u8], at: usize, value: u64) {
    buf[at..at + 8].copy_from_slice(&value.to_le_bytes());
}
fn u16at(buf: &[u8], at: usize) -> u16 {
    u16::from_le_bytes(buf[at..at + 2].try_into().expect("fixed header field"))
}
fn u32at(buf: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(buf[at..at + 4].try_into().expect("fixed header field"))
}
fn u64at(buf: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(buf[at..at + 8].try_into().expect("fixed header field"))
}
fn set_crc(buf: &mut [u8], at: usize) {
    put32(buf, at, 0);
    let crc = crc32fast::hash(buf);
    put32(buf, at, crc);
}
fn check_crc(buf: &[u8], at: usize) -> Result<()> {
    let mut copy = buf.to_vec();
    put32(&mut copy, at, 0);
    if crc32fast::hash(&copy) != u32at(buf, at) {
        return Err(corrupt("header checksum"));
    }
    Ok(())
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Location {
    pub file: Uuid,
    pub page: u64,
    pub slot: u32,
}
#[derive(Clone)]
struct Entry {
    page: u64,
    offset: u64,
    raw: u64,
    stored: u64,
    kind: u16,
}
impl Entry {
    fn encode(&self) -> [u8; DIRECTORY_ENTRY] {
        let mut bytes = [0; DIRECTORY_ENTRY];
        put64(&mut bytes, 0, self.page);
        put64(&mut bytes, 8, self.offset);
        put64(&mut bytes, 16, self.raw);
        put64(&mut bytes, 24, self.stored);
        put16(&mut bytes, 32, self.kind);
        bytes
    }
}

struct FileWriter {
    file: File,
    temporary: PathBuf,
    final_path: PathBuf,
    descriptor: FileRef,
    offset: u64,
    directory: Vec<Entry>,
}
impl FileWriter {
    fn new(root: &Path, store: Uuid, generation: u64, kind: FileKind) -> Result<Self> {
        let uuid = Uuid::new_v4();
        let final_path = file_path(root, kind, uuid);
        let temporary = final_path.with_extension("tmp");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        let mut header = [0; FILE_HEADER];
        header[..8].copy_from_slice(b"TRJSTR01");
        put16(&mut header, 8, 1);
        put16(&mut header, 10, 1);
        put16(&mut header, 12, kind as u16);
        header[16..32].copy_from_slice(store.as_bytes());
        header[32..48].copy_from_slice(uuid.as_bytes());
        put64(&mut header, 48, generation);
        set_crc(&mut header, 56);
        file.write_all(&header)?;
        Ok(Self {
            file,
            temporary,
            final_path,
            descriptor: FileRef {
                uuid,
                kind,
                generation,
                bytes: 0,
                sha256: [0; 32],
            },
            offset: FILE_HEADER as u64,
            directory: Vec::new(),
        })
    }
    fn page(&mut self, records: &[Vec<u8>]) -> Result<Vec<Location>> {
        u32::try_from(records.len().saturating_sub(1))
            .map_err(|_| Error::ResourceLimit("record slot identifier overflow".into()))?;
        let table_bytes = records
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_mul(8))
            .ok_or_else(|| corrupt("offset count overflow"))?;
        let raw_bytes = records.iter().try_fold(table_bytes, |n, r| {
            n.checked_add(r.len())
                .ok_or_else(|| Error::ResourceLimit("page length overflow".into()))
        })?;
        let mut raw = Vec::with_capacity(raw_bytes);
        let mut end = 0usize;
        raw.extend_from_slice(&0u64.to_le_bytes());
        for record in records {
            end += record.len();
            raw.extend_from_slice(&(end as u64).to_le_bytes());
        }
        for record in records {
            raw.extend_from_slice(record);
        }
        let stored = zstd::bulk::compress(&raw, 3)?;
        let page = self.directory.len() as u64;
        let kind = self.descriptor.kind.page_kind();
        let mut header = [0; PAGE_HEADER];
        header[..4].copy_from_slice(b"TSP1");
        header[4] = kind;
        header[5] = 1;
        put16(&mut header, 6, 1); // 1.1 slot offsets are u64; legacy pages use flag 0/u32.
        put64(&mut header, 8, page);
        put64(&mut header, 16, raw.len() as u64);
        put64(&mut header, 24, stored.len() as u64);
        put64(&mut header, 32, records.len() as u64);
        header[40..72].copy_from_slice(&sha(&stored));
        set_crc(&mut header, 72);
        self.file.write_all(&header)?;
        self.file.write_all(&stored)?;
        self.directory.push(Entry {
            page,
            offset: self.offset,
            raw: raw.len() as u64,
            stored: stored.len() as u64,
            kind: u16::from(kind),
        });
        self.offset += (PAGE_HEADER + stored.len()) as u64;
        Ok((0..records.len())
            .map(|slot| Location {
                file: self.descriptor.uuid,
                page,
                slot: slot as u32,
            })
            .collect())
    }
    fn finish(mut self) -> Result<FileRef> {
        let mut directory = Vec::with_capacity(self.directory.len() * DIRECTORY_ENTRY);
        for entry in &self.directory {
            directory.extend_from_slice(&entry.encode());
        }
        let mut footer = [0; FOOTER];
        footer[..8].copy_from_slice(b"TSEND001");
        put64(&mut footer, 8, self.offset);
        put64(&mut footer, 16, directory.len() as u64);
        put64(&mut footer, 24, self.directory.len() as u64);
        footer[32..].copy_from_slice(&sha(&directory));
        self.file.write_all(&directory)?;
        self.file.write_all(&footer)?;
        self.file.sync_all()?;
        self.descriptor.bytes = self.offset + directory.len() as u64 + FOOTER as u64;
        // Atomic no-overwrite publication; the manifest is the visibility boundary.
        fs::hard_link(&self.temporary, &self.final_path)?;
        fs::remove_file(&self.temporary)?;
        sync_dir(self.final_path.parent().expect("file in store directory"))?;
        self.descriptor.sha256 = hash_file(&self.final_path)?;
        Ok(self.descriptor)
    }
}

pub(crate) fn write_records(
    root: &Path,
    store: Uuid,
    generation: u64,
    kind: FileKind,
    records: impl IntoIterator<Item = Vec<u8>>,
    page_target: usize,
) -> Result<(Vec<FileRef>, Vec<Location>)> {
    let mut files = Vec::new();
    let mut locations = Vec::new();
    let mut writer: Option<FileWriter> = None;
    let mut pending = Vec::new();
    let mut pending_bytes = 8usize;
    for record in records {
        let projected = pending_bytes
            .checked_add(record.len())
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| Error::ResourceLimit("page address-size overflow".into()))?;
        if !pending.is_empty() && projected > page_target {
            let w = writer.as_mut().expect("pending page has writer");
            locations.extend(w.page(&pending)?);
            pending.clear();
            pending_bytes = 8;
            if w.offset >= SEGMENT_TARGET {
                files.push(writer.take().expect("active writer").finish()?);
            }
        }
        if writer.is_none() {
            writer = Some(FileWriter::new(root, store, generation, kind)?);
        }
        pending_bytes = pending_bytes
            .checked_add(record.len())
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| Error::ResourceLimit("page address-size overflow".into()))?;
        pending.push(record);
    }
    if let Some(mut w) = writer {
        if !pending.is_empty() {
            locations.extend(w.page(&pending)?);
        }
        files.push(w.finish()?);
    }
    Ok((files, locations))
}

pub(crate) struct Page {
    bytes: Vec<u8>,
    offsets: Vec<usize>,
    start: usize,
}

/// Writes one page at a time and delivers locators without a batch-sized vector.
pub(crate) fn write_records_stream(
    root: &Path,
    store: Uuid,
    generation: u64,
    kind: FileKind,
    records: impl IntoIterator<Item = Result<(u64, Vec<u8>)>>,
    page_target: usize,
    mut located: impl FnMut(u64, Location) -> Result<()>,
) -> Result<Vec<FileRef>> {
    let mut files = Vec::new();
    let mut writer: Option<FileWriter> = None;
    let mut records_page = Vec::new();
    let mut ids = Vec::new();
    let mut pending_bytes = 8usize;
    for item in records {
        let (id, record) = item?;
        let projected = pending_bytes
            .checked_add(record.len())
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| corrupt("page address overflow"))?;
        if !records_page.is_empty() && projected > page_target {
            let w = writer.as_mut().expect("page writer");
            for (id, location) in ids.drain(..).zip(w.page(&records_page)?) {
                located(id, location)?;
            }
            records_page.clear();
            pending_bytes = 8;
            if w.offset >= SEGMENT_TARGET {
                files.push(writer.take().unwrap().finish()?);
            }
        }
        if writer.is_none() {
            writer = Some(FileWriter::new(root, store, generation, kind)?);
        }
        pending_bytes = pending_bytes
            .checked_add(record.len())
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| corrupt("page address overflow"))?;
        records_page.push(record);
        ids.push(id);
    }
    if let Some(mut w) = writer {
        if !records_page.is_empty() {
            for (id, location) in ids.into_iter().zip(w.page(&records_page)?) {
                located(id, location)?;
            }
        }
        files.push(w.finish()?);
    }
    Ok(files)
}
impl Page {
    pub fn record(&self, slot: u32) -> Result<&[u8]> {
        let i = slot as usize;
        if i + 1 >= self.offsets.len() {
            return Err(corrupt("slot out of range"));
        }
        Ok(&self.bytes[self.start + self.offsets[i]..self.start + self.offsets[i + 1]])
    }
    pub fn count(&self) -> usize {
        self.offsets.len() - 1
    }
    pub fn memory_bytes(&self) -> usize {
        self.bytes.capacity() + self.offsets.capacity() * 8 + 256
    }
}

pub(crate) struct FileReader {
    file: File,
    pub descriptor: FileRef,
    directory_offset: u64,
    directory_count: usize,
}
impl FileReader {
    pub fn open(root: &Path, store: Uuid, descriptor: FileRef) -> Result<Self> {
        let file = File::open(descriptor.path(root)).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                corrupt("committed file missing")
            } else {
                e.into()
            }
        })?;
        let len = file.metadata()?.len();
        if len != descriptor.bytes || len < (FILE_HEADER + FOOTER) as u64 {
            return Err(corrupt("immutable file length"));
        }
        let mut header = [0; FILE_HEADER];
        file.read_exact_at(&mut header, 0)?;
        check_crc(&header, 56)?;
        if &header[..8] != b"TRJSTR01"
            || u16at(&header, 8) != 1
            || u16at(&header, 10) > 1
            || u16at(&header, 12) != descriptor.kind as u16
            || u16at(&header, 14) != 0
            || header[16..32] != *store.as_bytes()
            || header[32..48] != *descriptor.uuid.as_bytes()
            || u64at(&header, 48) != descriptor.generation
            || u32at(&header, 60) != 0
        {
            return Err(corrupt("file identity/version/flags"));
        }
        let mut footer = [0; FOOTER];
        file.read_exact_at(&mut footer, len - FOOTER as u64)?;
        if &footer[..8] != b"TSEND001" {
            return Err(corrupt("file footer magic"));
        }
        let offset = u64at(&footer, 8);
        let bytes = u64at(&footer, 16);
        let count = u64at(&footer, 24);
        if count.checked_mul(DIRECTORY_ENTRY as u64) != Some(bytes)
            || offset < FILE_HEADER as u64
            || offset.checked_add(bytes) != Some(len - FOOTER as u64)
        {
            return Err(corrupt("directory extent"));
        }
        // Verify the directory with a fixed buffer; keep only its disk extent.
        let count = usize::try_from(count).map_err(|_| corrupt("directory count overflow"))?;
        let mut digest = Sha256::new();
        let mut block = vec![0; DIRECTORY_ENTRY * 1024];
        let mut next_offset = FILE_HEADER as u64;
        for first in (0..count).step_by(1024) {
            let n = (count - first).min(1024);
            let raw = &mut block[..n * DIRECTORY_ENTRY];
            file.read_exact_at(raw, offset + (first * DIRECTORY_ENTRY) as u64)?;
            digest.update(&*raw);
            for (relative, row) in raw.as_chunks::<DIRECTORY_ENTRY>().0.iter().enumerate() {
                let i = first + relative;
                let entry = Entry {
                    page: u64at(row, 0),
                    offset: u64at(row, 8),
                    raw: u64at(row, 16),
                    stored: u64at(row, 24),
                    kind: u16at(row, 32),
                };
                if entry.page != i as u64
                    || entry.offset != next_offset
                    || entry.raw < 4
                    || entry.kind != u16::from(descriptor.kind.page_kind())
                    || u16at(row, 34) != 0
                    || u32at(row, 36) != 0
                {
                    return Err(corrupt("invalid page directory entry"));
                }
                next_offset = entry
                    .offset
                    .checked_add(PAGE_HEADER as u64)
                    .and_then(|n| n.checked_add(entry.stored))
                    .ok_or_else(|| corrupt("page extent overflow"))?;
                if next_offset > offset {
                    return Err(corrupt("page overlaps directory"));
                }
            }
        }
        let actual: [u8; 32] = digest.finalize().into();
        if actual != footer[32..64] {
            return Err(corrupt("directory checksum"));
        }
        if next_offset != offset {
            return Err(corrupt("unaccounted file bytes"));
        }
        Ok(Self {
            file,
            descriptor,
            directory_offset: offset,
            directory_count: count,
        })
    }
    pub fn page_count(&self) -> usize {
        self.directory_count
    }
    fn entry(&self, number: u64) -> Result<Entry> {
        if number >= self.directory_count as u64 {
            return Err(corrupt("page out of range"));
        }
        let mut raw = [0; DIRECTORY_ENTRY];
        self.file.read_exact_at(
            &mut raw,
            self.directory_offset + number * DIRECTORY_ENTRY as u64,
        )?;
        if u64at(&raw, 0) != number
            || u16at(&raw, 32) != u16::from(self.descriptor.kind.page_kind())
            || u16at(&raw, 34) != 0
            || u32at(&raw, 36) != 0
        {
            return Err(corrupt("page directory entry"));
        }
        let entry = Entry {
            page: number,
            offset: u64at(&raw, 8),
            raw: u64at(&raw, 16),
            stored: u64at(&raw, 24),
            kind: u16at(&raw, 32),
        };
        if entry.offset < FILE_HEADER as u64
            || entry
                .offset
                .checked_add(PAGE_HEADER as u64)
                .and_then(|n| n.checked_add(entry.stored))
                .is_none_or(|n| n > self.directory_offset)
        {
            return Err(corrupt("page directory extent"));
        }
        Ok(entry)
    }
    pub fn page_sizes(&self, number: u64) -> Result<(u64, u64)> {
        let entry = self.entry(number)?;
        Ok((PAGE_HEADER as u64 + entry.stored, entry.raw))
    }
    pub fn page(&self, number: u64) -> Result<Arc<Page>> {
        let entry = self.entry(number)?;
        let mut header = [0; PAGE_HEADER];
        self.file.read_exact_at(&mut header, entry.offset)?;
        check_crc(&header, 72)?;
        if &header[..4] != b"TSP1"
            || u16::from(header[4]) != entry.kind
            || header[5] != 1
            || u16at(&header, 6) > 1
            || u64at(&header, 8) != number
            || u64at(&header, 16) != entry.raw
            || u64at(&header, 24) != entry.stored
            || u32at(&header, 76) != 0
        {
            return Err(corrupt("page header mismatch"));
        }
        let count = u64at(&header, 32);
        let offset_width = if u16at(&header, 6) == 0 { 4 } else { 8 };
        let table_bytes = count
            .checked_add(1)
            .and_then(|n| n.checked_mul(offset_width))
            .ok_or_else(|| corrupt("slot count overflow"))?;
        if table_bytes > entry.raw {
            return Err(corrupt("slot table exceeds page"));
        }
        let mut stored = vec![
            0;
            usize::try_from(entry.stored)
                .map_err(|_| corrupt("stored page address-size overflow"))?
        ];
        self.file
            .read_exact_at(&mut stored, entry.offset + PAGE_HEADER as u64)?;
        if sha(&stored) != header[40..72] {
            return Err(corrupt("page payload checksum"));
        }
        let decoded_len = usize::try_from(entry.raw)
            .map_err(|_| corrupt("decoded page address-size overflow"))?;
        let bytes = zstd::bulk::decompress(&stored, decoded_len)
            .map_err(|_| corrupt("page decompression failed"))?;
        if bytes.len() != decoded_len {
            return Err(corrupt("decompressed length"));
        }
        let start = table_bytes as usize;
        let offsets: Vec<usize> = if offset_width == 4 {
            bytes[..start]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|b| u32::from_le_bytes(*b) as usize)
                .collect()
        } else {
            bytes[..start]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|b| {
                    usize::try_from(u64::from_le_bytes(*b))
                        .map_err(|_| corrupt("slot offset address-size overflow"))
                })
                .collect::<Result<_>>()?
        };
        if offsets.first() != Some(&0)
            || offsets.last() != Some(&(bytes.len() - start))
            || offsets.windows(2).any(|p| p[0] > p[1])
        {
            return Err(corrupt("invalid slot offsets"));
        }
        Ok(Arc::new(Page {
            bytes,
            offsets,
            start,
        }))
    }
}

pub(crate) struct Commit {
    pub generation: u64,
    pub previous_generation: u64,
    pub store: Uuid,
    pub manifest: Uuid,
    pub manifest_sha: [u8; 32],
    pub previous_sha: [u8; 32],
}
impl Commit {
    pub fn encode(&self) -> [u8; COMMIT_BYTES] {
        let mut b = [0; COMMIT_BYTES];
        b[..8].copy_from_slice(b"TSCMT001");
        put64(&mut b, 8, self.generation);
        put64(&mut b, 16, self.previous_generation);
        b[24..40].copy_from_slice(self.store.as_bytes());
        b[40..56].copy_from_slice(self.manifest.as_bytes());
        b[56..88].copy_from_slice(&self.manifest_sha);
        b[88..120].copy_from_slice(&self.previous_sha);
        set_crc(&mut b, 120);
        b
    }
    pub fn decode(b: &[u8]) -> Result<Self> {
        if b.len() != COMMIT_BYTES || &b[..8] != b"TSCMT001" || b[124..128] != [0; 4] {
            return Err(corrupt("commit frame"));
        }
        check_crc(b, 120)?;
        Ok(Self {
            generation: u64at(b, 8),
            previous_generation: u64at(b, 16),
            store: Uuid::from_bytes(b[24..40].try_into().expect("UUID width")),
            manifest: Uuid::from_bytes(b[40..56].try_into().expect("UUID width")),
            manifest_sha: b[56..88].try_into().expect("digest width"),
            previous_sha: b[88..120].try_into().expect("digest width"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn framing_random_access_and_corruption() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("segments")).unwrap();
        let store = Uuid::new_v4();
        let rows = vec![vec![5; 400], vec![7; 1200], vec![1; 32]];
        let (files, locations) =
            write_records(root.path(), store, 2, FileKind::Content, rows.clone(), 512).unwrap();
        assert_eq!(files.len(), 1);
        let reader = FileReader::open(root.path(), store, files[0].clone()).unwrap();
        for (expected, loc) in rows.iter().zip(locations) {
            assert_eq!(
                reader.page(loc.page).unwrap().record(loc.slot).unwrap(),
                expected
            );
        }
        let mut bytes = fs::read(files[0].path(root.path())).unwrap();
        bytes[FILE_HEADER + PAGE_HEADER] ^= 0x20;
        fs::write(files[0].path(root.path()), bytes).unwrap();
        assert!(reader.page(0).is_err());
    }
    #[test]
    fn commit_checksum_includes_padding() {
        let commit = Commit {
            generation: 2,
            previous_generation: 1,
            store: Uuid::new_v4(),
            manifest: Uuid::new_v4(),
            manifest_sha: [3; 32],
            previous_sha: [4; 32],
        };
        let mut bytes = commit.encode();
        assert_eq!(Commit::decode(&bytes).unwrap().generation, 2);
        bytes[124] = 1;
        assert!(Commit::decode(&bytes).is_err());
        bytes = commit.encode();
        bytes[19] ^= 1;
        assert!(Commit::decode(&bytes).is_err());
    }
}
