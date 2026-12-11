use resplix_backup_relay::{BackupIdentity, RestoreFile, RestoreSink};
use std::io;

pub(crate) struct CrashSink(pub(crate) RestoreFile);

impl RestoreSink for CrashSink {
    fn job_key(&self) -> &[u8] {
        self.0.job_key()
    }

    fn begin(&mut self) -> io::Result<()> {
        self.0.begin()
    }

    fn resume(&mut self, durable_bytes: u64) -> io::Result<()> {
        self.0.resume(durable_bytes)
    }

    fn write_durable(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        barrier("relay_after_receive")?;
        self.0.write_durable(offset, bytes)?;
        barrier("relay_after_restore_write")
    }

    fn finish(&mut self, backup: BackupIdentity) -> io::Result<()> {
        self.0.finish(backup)
    }
}

fn barrier(phase: &str) -> io::Result<()> {
    use std::io::Write;

    if std::env::var("MONGO_STREAM_RELAY_BARRIER").as_deref() == Ok(phase) {
        {
            let mut stdout = io::stdout().lock();
            writeln!(stdout, "barrier={phase}")?;
            stdout.flush()?;
        }
        io::stdin().read_line(&mut String::new())?;
        return Err(io::Error::other(
            "relay crash barrier released without a crash",
        ));
    }
    Ok(())
}
