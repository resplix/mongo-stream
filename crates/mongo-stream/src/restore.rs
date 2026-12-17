use std::{
    fs::{self, File},
    io,
    path::Path,
};

use anyhow::{Context, Result, ensure};
use resplix_backup_relay::{BackupIdentity, Config, RestoreFile, relay_backup};

/// Relay an immutable physical archive to a private file, verify it, then unpack
/// it into a new data directory. The MongoDB process must not use this directory
/// until the caller activates the completed restore.
pub fn restore_archive(
    source: &Path,
    target_dir: &Path,
    relay_dir: &Path,
    destination_dir: &Path,
    config: Config,
) -> Result<BackupIdentity> {
    ensure!(source.is_file(), "source archive must be a regular file");
    match fs::symlink_metadata(target_dir) {
        Ok(_) => anyhow::bail!("restore target already exists"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let parent = target_dir.parent().unwrap_or(Path::new("."));
    ensure!(parent.is_dir(), "restore target parent must exist");
    let name = target_dir
        .file_name()
        .context("restore target must have a directory name")?
        .to_string_lossy();
    let archive_path = parent.join(format!(".{name}.resplix-restore.partial.tar"));

    let mut sink = RestoreFile::open(&archive_path)?;
    let identity = relay_backup(
        source,
        relay_dir,
        destination_dir,
        config,
        &mut sink,
    )?;
    drop(sink);

    let staging = tempfile::Builder::new()
        .prefix(".resplix-restore-")
        .tempdir_in(parent)
        .context("create private restore staging directory")?;
    tar::Archive::new(File::open(&archive_path)?)
        .unpack(staging.path())
        .context("unpack verified physical archive")?;
    ensure!(
        staging.path().join("WiredTiger").is_file()
            && staging.path().join("WiredTiger.wt").is_file(),
        "archive does not contain a MongoDB WiredTiger data directory"
    );
    sync_tree(staging.path())?;
    fs::rename(staging.path(), target_dir).context("publish restored data directory")?;
    File::open(parent)?.sync_all()?;
    fs::remove_file(&archive_path).context("remove verified temporary archive")?;
    File::open(parent)?.sync_all()?;
    Ok(identity)
}

fn sync_tree(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_dir() {
        for entry in fs::read_dir(path)? {
            sync_tree(&entry?.path())?;
        }
        File::open(path)?.sync_all()?;
    } else if metadata.file_type().is_file() {
        File::open(path)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn relay_restores_archive_and_publishes_only_verified_tree() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("snapshot.tar");
        let mut builder = tar::Builder::new(File::create(&source).unwrap());
        for (name, payload) in [("WiredTiger", b"catalog".as_slice()), ("WiredTiger.wt", b"WiredTiger data".as_slice())] {
            let mut header = tar::Header::new_gnu();
            header.set_size(payload.len() as u64);
            header.set_mode(0o600);
            header.set_cksum();
            builder.append_data(&mut header, name, Cursor::new(payload)).unwrap();
        }
        builder.finish().unwrap();

        let target = root.path().join("restored-dbpath");
        let config = Config {
            chunk_bytes: 1024,
            relay_bytes: 8192,
            destination_bytes: 8192,
            minimum_free_bytes: 0,
        };
        let result = restore_archive(
            &source,
            &target,
            &root.path().join("relay"),
            &root.path().join("destination"),
            config,
        )
        .unwrap();

        assert!(result.bytes > 20);
        assert_eq!(fs::read(target.join("WiredTiger.wt")).unwrap(), b"WiredTiger data");
        assert!(!root.path().join(".restored-dbpath.resplix-restore.partial.tar").exists());
    }
}
