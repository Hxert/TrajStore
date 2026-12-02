use crate::{
    Error, Result,
    api::Options,
    codec::sha,
    error::corrupt,
    format::{self, COMMIT_BYTES, Commit, FileKind, FileReader, FileRef},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::Path,
};
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoreFormat {
    pub major: u16,
    pub minor: u16,
    pub uuid: Uuid,
    pub options: Options,
    pub node_encoding: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FormatEnvelope {
    format: StoreFormat,
    sha256: [u8; 32],
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    pub generation: u64,
    pub store_uuid: Uuid,
    pub format_sha256: [u8; 32],
    pub files: Vec<FileRef>,
    pub max_node: u64,
    pub max_call: u64,
    pub max_trajectory: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_index: Option<IndexState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_index: Option<TextIndexState>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TextIndexState {
    pub version: u32,
    pub max_node: u64,
    pub strings: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IndexState {
    pub version: u32,
    pub max_node: u64,
    pub max_call: u64,
}
pub(crate) fn json<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|e| Error::InvalidInput(e.to_string()))
}
pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|e| corrupt(format!("metadata record: {e}")))
}
pub(crate) fn create_format(root: &Path, options: Options) -> Result<(StoreFormat, [u8; 32])> {
    let format = StoreFormat {
        major: 1,
        minor: 3,
        uuid: Uuid::new_v4(),
        options,
        node_encoding: "TSNODE1/TSSEQ1;min=8,target=32,max=64;zstd=3".into(),
    };
    let digest = sha(&json(&format)?);
    let bytes = json(&FormatEnvelope {
        format: format.clone(),
        sha256: digest,
    })?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join("FORMAT"))?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    Ok((format, digest))
}
pub(crate) fn read_format(root: &Path) -> Result<(StoreFormat, [u8; 32])> {
    let path = root.join("FORMAT");
    let envelope: FormatEnvelope = decode(&fs::read(path)?)?;
    let f = &envelope.format;
    if f.major != 1
        || f.minor > 3
        || f.options.text_index && f.minor < 2
        || f.node_encoding != "TSNODE1/TSSEQ1;min=8,target=32,max=64;zstd=3"
        || sha(&json(f)?) != envelope.sha256
    {
        return Err(corrupt("FORMAT version, configuration or checksum"));
    }
    f.options
        .validate()
        .map_err(|_| corrupt("FORMAT resource configuration"))?;
    Ok((envelope.format, envelope.sha256))
}

pub(crate) struct Recovered {
    pub manifest: Manifest,
    pub last_commit_sha: [u8; 32],
    pub complete_bytes: u64,
}
/// Visit verified generation manifests with constant history memory. Format 1.3
/// manifests contain only the new files; the commit chain retains earlier ones.
pub(crate) fn recover_with(
    root: &Path,
    format: &StoreFormat,
    format_sha: [u8; 32],
    mut visit: impl FnMut(&Manifest, [u8; 32]) -> Result<()>,
) -> Result<Recovered> {
    let mut file = File::open(root.join("commit.log"))?;
    let size = file.metadata()?.len();
    let mut last_sha = [0; 32];
    let mut generation = 0;
    let mut latest = None;
    let mut buffer = [0; COMMIT_BYTES];
    for _ in 0..size / COMMIT_BYTES as u64 {
        file.read_exact(&mut buffer)?;
        let frame = &buffer;
        let commit = Commit::decode(frame)?;
        if commit.store != format.uuid
            || commit.previous_generation != generation
            || generation.checked_add(1) != Some(commit.generation)
            || commit.previous_sha != last_sha
        {
            return Err(corrupt("commit chain"));
        }
        let path = format::file_path(root, FileKind::Manifest, commit.manifest);
        let length = fs::metadata(&path)
            .map_err(|_| corrupt("committed manifest missing"))?
            .len();
        if format::hash_file(&path)? != commit.manifest_sha {
            return Err(corrupt("manifest checksum"));
        }
        let desc = FileRef {
            uuid: commit.manifest,
            kind: FileKind::Manifest,
            generation: commit.generation,
            bytes: length,
            sha256: commit.manifest_sha,
        };
        let reader = FileReader::open(root, format.uuid, desc)?;
        if reader.page_count() != 1 {
            return Err(corrupt("manifest page count"));
        }
        let page = reader.page(0)?;
        if page.count() != 1 {
            return Err(corrupt("manifest record count"));
        }
        let manifest: Manifest = decode(page.record(0)?)?;
        if manifest.generation != commit.generation
            || manifest.store_uuid != format.uuid
            || manifest.format_sha256 != format_sha
        {
            return Err(corrupt("manifest generation/configuration"));
        }
        if let Some(index) = &manifest.search_index
            && (index.version != 1
                || index.max_node != manifest.max_node
                || index.max_call != manifest.max_call)
        {
            return Err(corrupt("incomplete or unsupported search index"));
        }
        if let Some(ref previous) = latest {
            let previous: &Manifest = previous;
            if manifest.max_call < previous.max_call
                || manifest.max_node < previous.max_node
                || manifest.max_trajectory < previous.max_trajectory
                || previous.search_index.is_some() && manifest.search_index.is_none()
                || format.minor < 3
                    && (manifest.files.len() < previous.files.len()
                        || !manifest.files.iter().zip(&previous.files).all(|(a, b)| {
                            a.uuid == b.uuid
                                && a.kind == b.kind
                                && a.sha256 == b.sha256
                                && a.bytes == b.bytes
                                && a.generation == b.generation
                        }))
            {
                return Err(corrupt("committed state lost a retained dependency"));
            }
        }
        match &manifest.text_index {
            Some(index)
                if format.options.text_index
                    && index.version == 1
                    && index.max_node == manifest.max_node
                    && index.strings <= manifest.max_node => {}
            None if !format.options.text_index => {}
            _ => return Err(corrupt("incomplete or unsupported text index")),
        }
        if let Some(previous) = latest
            .as_ref()
            .and_then(|m: &Manifest| m.text_index.as_ref())
            && manifest
                .text_index
                .as_ref()
                .is_none_or(|i| i.strings < previous.strings)
        {
            return Err(corrupt("committed text index regressed"));
        }
        generation = commit.generation;
        last_sha = sha(frame);
        if format.minor >= 3 && manifest.files.iter().any(|f| f.generation != generation) {
            return Err(corrupt("delta manifest contains an old generation"));
        }
        visit(&manifest, last_sha)?;
        latest = Some(manifest);
    }
    let manifest = latest.ok_or_else(|| corrupt("no complete initial commit"))?;
    Ok(Recovered {
        manifest,
        last_commit_sha: last_sha,
        complete_bytes: size / COMMIT_BYTES as u64 * COMMIT_BYTES as u64,
    })
}

pub(crate) fn publish(
    root: &Path,
    format: &StoreFormat,
    manifest: &Manifest,
    previous_sha: [u8; 32],
    log: &mut File,
) -> Result<([u8; 32], u64)> {
    let record = json(manifest)?;
    let (files, _) = format::write_records(
        root,
        format.uuid,
        manifest.generation,
        FileKind::Manifest,
        [record],
        format.options.page_bytes,
    )?;
    let descriptor = files
        .first()
        .ok_or_else(|| corrupt("missing new manifest"))?;
    fault("after_manifest_sync");
    let commit = Commit {
        generation: manifest.generation,
        previous_generation: manifest.generation - 1,
        store: format.uuid,
        manifest: descriptor.uuid,
        manifest_sha: descriptor.sha256,
        previous_sha,
    };
    let bytes = commit.encode();
    #[cfg(feature = "fault-injection")]
    if std::env::var("TRAJSTORE_FAILPOINT").as_deref() == Ok("partial_commit") {
        log.write_all(&bytes[..64])?;
        log.sync_all()?;
        std::process::exit(86);
    }
    log.write_all(&bytes)?;
    log.sync_all()?;
    fault("after_commit_sync");
    Ok((sha(&bytes), descriptor.bytes + COMMIT_BYTES as u64))
}
pub(crate) fn fault(_point: &str) {
    #[cfg(feature = "fault-injection")]
    if std::env::var("TRAJSTORE_FAILPOINT").as_deref() == Ok(_point) {
        std::process::exit(86);
    }
}
