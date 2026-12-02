//! Format-preserving, explicit offline maintenance of the derived lookup index.
use super::lookup_codec::FILE_NAME;
use crate::{IndexRepackReceipt, Result, error::corrupt, format, journal, paged::DATA};
use redb::{Database, ReadableDatabase, ReadableTable};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::Path,
    time::Instant,
};

fn error(e: impl std::fmt::Display) -> crate::Error {
    corrupt(format!("index repack: {e}"))
}

/// Caller retains the Store lock; no source file is modified until the atomic rename.
pub(super) fn run(
    root: &Path,
    generation: u64,
    uuid: String,
    budget: usize,
) -> Result<IndexRepackReceipt> {
    let started = Instant::now();
    let path = root.join(FILE_NAME);
    let original = fs::metadata(&path)?;
    let scratch = tempfile::Builder::new()
        .prefix(".index-repack-")
        .tempdir_in(root)?;
    let next = scratch.path().join(FILE_NAME);
    let source = Database::builder()
        .set_cache_size(budget)
        .open_read_only(&path)
        .map_err(error)?;
    let read = source.begin_read().map_err(error)?;
    let table = read.open_table(DATA).map_err(error)?;
    let mut target = Database::builder()
        .set_cache_size(budget)
        .create(&next)
        .map_err(error)?;
    let mut digest = Sha256::new();
    let mut entries = 0u64;
    let write = target.begin_write().map_err(error)?;
    {
        let mut output = write.open_table(DATA).map_err(error)?;
        for row in table.iter().map_err(error)? {
            let (key, value) = row.map_err(error)?;
            let key = key.value();
            let value = value.value();
            output.insert(key, value).map_err(error)?;
            digest.update((key.len() as u64).to_be_bytes());
            digest.update(key);
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value);
            entries += 1;
        }
    }
    write.commit().map_err(error)?;
    journal::fault("index_repack_after_copy_commit");
    target.compact().map_err(error)?;
    let copy_and_compact_seconds = started.elapsed().as_secs_f64();

    // Verify the actual compacted database, including key order, every value byte,
    // and both EOFs. No sampling, output truncation or in-memory full-index copy.
    let verify_started = Instant::now();
    {
        let check = target.begin_read().map_err(error)?;
        let output = check.open_table(DATA).map_err(error)?;
        let mut a = table.iter().map_err(error)?;
        let mut b = output.iter().map_err(error)?;
        let mut verified = 0;
        loop {
            match (a.next(), b.next()) {
                (None, None) => break,
                (Some(a), Some(b)) => {
                    let (ak, av) = a.map_err(error)?;
                    let (bk, bv) = b.map_err(error)?;
                    if ak.value() != bk.value() || av.value() != bv.value() {
                        return Err(corrupt("index repack changed an entry"));
                    }
                    verified += 1;
                }
                _ => return Err(corrupt("index repack changed entry count")),
            }
        }
        if verified != entries {
            return Err(corrupt("index repack verification count"));
        }
    }
    let validation_seconds = verify_started.elapsed().as_secs_f64();
    journal::fault("index_repack_after_verify");
    drop((table, read, source));
    drop(target);
    // Preserve the source's access permissions and persist the completed file
    // before it becomes the only lookup path. Immutable authority stays intact.
    fs::set_permissions(&next, original.permissions())?;
    File::open(&next)?.sync_all()?;
    let completed = fs::metadata(&next)?;
    let publish_started = Instant::now();
    let published = completed.len() < original.len();
    if published {
        journal::fault("index_repack_before_publish");
        fs::rename(&next, &path)?;
        journal::fault("index_repack_after_publish");
        format::sync_dir(root)?;
        format::sync_dir(scratch.path())?;
        journal::fault("index_repack_after_directory_sync");
    }
    // A non-shrinking rewrite is discarded without replacing the old index.
    // Process crashes may leave an owned scratch directory. It is never used as
    // authoritative state; normal recovery continues with the old/new full index.
    drop(scratch);
    format::sync_dir(root)?;
    let after = fs::metadata(&path)?;
    Ok(IndexRepackReceipt {
        operation: "repack_index".into(),
        store_uuid: uuid,
        generation,
        published,
        entries_verified: entries,
        kv_sha256: format!("{:x}", digest.finalize()),
        before_bytes: original.len(),
        after_bytes: after.len(),
        before_allocated_bytes: original.blocks() * 512,
        after_allocated_bytes: after.blocks() * 512,
        source_cache_budget_bytes: budget,
        destination_cache_budget_bytes: budget,
        copy_and_compact_seconds,
        validation_seconds,
        publish_seconds: publish_started.elapsed().as_secs_f64(),
        elapsed_seconds: started.elapsed().as_secs_f64(),
    })
}
