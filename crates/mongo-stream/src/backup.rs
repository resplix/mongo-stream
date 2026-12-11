use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use mongo_stream_state::Journal;
use mongodb::bson::{Binary, spec::BinarySubtype};
use serde::{Deserialize, Serialize};

const CHUNK_BYTES: usize = 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Artifact {
    size: u64,
    digest: String,
    destination: String,
}

#[derive(Serialize, Deserialize)]
enum Record {
    Artifact(Artifact),
    Bytes { offset: u64, data: Binary },
}

fn fingerprint(file: &mut File) -> Result<(u64, String)> {
    let mut hasher = blake3::Hasher::new();
    let size = io::copy(file, &mut hasher)?;
    Ok((size, hasher.finalize().to_hex().to_string()))
}

/// Transfer a completed snapshot archive via a journal and atomically publish the result.
pub fn transfer(source: &Path, state_dir: &Path, output: &Path) -> Result<()> {
    let source_path = source
        .canonicalize()
        .context("resolve physical backup archive")?;
    let mut source = File::open(&source_path).context("open consistent MongoDB backup archive")?;
    ensure!(
        source.metadata()?.is_file(),
        "backup source must be a regular file"
    );
    let output_name = output.file_name().context("output must have a filename")?;
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = parent
        .canonicalize()
        .context("resolve backup destination directory")?;
    let output = parent.join(output_name);
    let destination = output
        .to_str()
        .context("backup destination must be valid UTF-8")?
        .to_owned();
    let (size, digest) = fingerprint(&mut source)?;
    ensure!(size > 0, "backup archive is empty");
    let artifact = Artifact {
        size,
        digest,
        destination,
    };
    let mut journal = Journal::<Record>::open(state_dir)?;

    let state_path = state_dir.canonicalize()?;
    let state_key = blake3::hash(state_path.as_os_str().as_encoded_bytes());
    let stage = parent.join(format!(".mongo-stream-{}.partial", state_key.to_hex()));
    ensure!(
        stage != output,
        "destination conflicts with transfer staging path"
    );

    let has_header = {
        let mut records = journal.replay();
        match records.next().transpose()? {
            Some((_, Record::Artifact(saved))) => {
                ensure!(
                    saved == artifact,
                    "backup archive or destination differs from the journal"
                );
                true
            }
            Some(_) => anyhow::bail!("missing backup journal header"),
            None => false,
        }
    };
    if !has_header {
        journal.append(&Record::Artifact(Artifact {
            size: artifact.size,
            digest: artifact.digest.clone(),
            destination: artifact.destination,
        }))?;
    }

    if output.exists() {
        let (size, digest) = fingerprint(&mut File::open(&output)?)?;
        ensure!(
            size == artifact.size && digest == artifact.digest,
            "destination already exists with different contents"
        );
        sync_directory(&parent)?;
        if stage.exists() {
            fs::remove_file(&stage)?;
        }
        return Ok(());
    }

    if let Ok(metadata) = fs::symlink_metadata(&stage) {
        ensure!(metadata.is_file(), "backup staging path is occupied");
        fs::remove_file(&stage)?;
    }
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut staged = options.open(&stage)?;
    let mut digest = blake3::Hasher::new();
    let mut offset = 0;
    for entry in journal.replay().skip(1) {
        let (_, record) = entry?;
        let Record::Bytes {
            offset: saved,
            data,
        } = record
        else {
            anyhow::bail!("unexpected backup journal header");
        };
        let length = data.bytes.len();
        ensure!(
            saved == offset
                && length > 0
                && length <= CHUNK_BYTES
                && length as u64 <= artifact.size - offset
                && data.subtype == BinarySubtype::Generic,
            "invalid backup journal offset or length"
        );
        staged.write_all(&data.bytes)?;
        digest.update(&data.bytes);
        offset += length as u64;
    }
    source.seek(SeekFrom::Start(offset))?;
    tracing::info!(offset, size = artifact.size, "Transferring backup archive");
    let mut buffer = vec![0; CHUNK_BYTES];
    while offset < artifact.size {
        let length = (artifact.size - offset).min(CHUNK_BYTES as u64) as usize;
        let bytes = &mut buffer[..length];
        source.read_exact(bytes)?;
        journal.append(&Record::Bytes {
            offset,
            data: Binary {
                subtype: BinarySubtype::Generic,
                bytes: bytes.to_vec(),
            },
        })?;
        staged.write_all(bytes)?;
        digest.update(bytes);
        offset += length as u64;
    }

    ensure!(
        source.read(&mut [0])? == 0 && digest.finalize().to_hex().as_str() == artifact.digest,
        "source archive changed during transfer"
    );
    staged.sync_all()?;
    drop(staged);
    fs::hard_link(&stage, &output)
        .context("publish backup archive without overwriting destination")?;
    sync_directory(&parent)?;
    fs::remove_file(&stage)?;
    tracing::info!(size = artifact.size, blake3 = %artifact.digest, "Backup archive published");
    Ok(())
}

#[cfg(unix)]
fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_directory: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebuilds_destination_from_confirmed_prefix() -> Result<()> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("source.tar");
        let dest = root.path().join("dest.tar");
        let state_dir = root.path().join("state");
        let bytes = vec![7; CHUNK_BYTES + 913];
        fs::write(&source, &bytes)?;
        let mut journal = Journal::open(&state_dir)?;
        journal.append(&Record::Artifact(Artifact {
            size: bytes.len() as u64,
            digest: blake3::hash(&bytes).to_hex().to_string(),
            destination: dest.to_str().unwrap().to_owned(),
        }))?;
        journal.append(&Record::Bytes {
            offset: 0,
            data: Binary {
                subtype: BinarySubtype::Generic,
                bytes: bytes[..CHUNK_BYTES].to_vec(),
            },
        })?;
        drop(journal);

        transfer(&source, &state_dir, &dest)?;
        assert_eq!(fs::read(&dest)?, bytes);
        transfer(&source, &state_dir, &dest)?;
        fs::write(&dest, b"destination must survive")?;
        assert!(transfer(&source, &state_dir, &dest).is_err());
        assert_eq!(fs::read(&dest)?, b"destination must survive");
        Ok(())
    }
}
