use std::{
    fs::{self, File},
    io,
    path::Path,
};

use anyhow::{Context, Result, ensure};
use resplix_backup_relay::{BackupFile, BackupIdentity, Config, RestoreFile, relay_backup};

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
    ensure!(
        fs::symlink_metadata(target_dir).is_err(),
        "restore target already exists"
    );
    let parent = target_dir.parent().unwrap_or(Path::new("."));
    ensure!(parent.is_dir(), "restore target parent must exist");
    let name = target_dir
        .file_name()
        .context("restore target must have a directory name")?
        .to_string_lossy();
    let archive_path = parent.join(format!(".{name}.resplix-restore.partial.tar"));

    let mut sink = RestoreFile::open(&archive_path)?;
    let identity = relay_backup(
        &BackupFile(source),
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
