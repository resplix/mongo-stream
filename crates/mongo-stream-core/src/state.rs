use std::{marker::PhantomData, path::Path, time::Duration};

use anyhow::{Result, bail};
use mongodb::bson;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tracing::warn;
use wal_rs::{
    AppendOutcome, Writer, WriterOptions,
    sentinel::{ShutdownSignals, StorageProbe},
};

const SLOW_SYNC_THRESHOLD: Duration = Duration::from_millis(250);

#[derive(Serialize, Deserialize)]
struct Entry<T> {
    record: T,
}

/// A typed journal. Acknowledgement follows publication of the durable prefix.
pub struct Journal<T> {
    writer: Writer,
    probe: StorageProbe,
    kind: PhantomData<T>,
}

impl<T: Serialize + DeserializeOwned> Journal<T> {
    pub fn open(path: &Path) -> Result<Self> {
        Self::finish_open(Writer::open(path)?)
    }

    pub fn open_bounded(path: &Path, options: WriterOptions, max_retained_bytes: u64) -> Result<Self> {
        Self::finish_open(Writer::open_bounded(path, options, max_retained_bytes)?)
    }

    fn finish_open(writer: Writer) -> Result<Self> {
        let mut total = 0;
        for record in writer.replay() {
            record?;
            total += 1;
        }
        let mut journal = Self {
            writer,
            probe: StorageProbe::new(SLOW_SYNC_THRESHOLD),
            kind: PhantomData,
        };
        let complete = journal.writer.next_sequence_id();
        if complete > total {
            if complete - total != 1 {
                bail!("more than one pending journal record");
            }
            // Each caller appends only one validated record before syncing.
            journal.sync()?;
        }
        Ok(journal)
    }

    pub fn watch_shutdown(&mut self, signals: ShutdownSignals) {
        self.writer.watch_shutdown(signals);
    }

    pub fn replay(&self) -> impl Iterator<Item = Result<(u64, T)>> + '_ {
        self.writer.replay().map(|frame| {
            let frame = frame?;
            Ok((
                frame.sequence_id,
                bson::from_slice::<Entry<T>>(&frame.payload)?.record,
            ))
        })
    }

    pub fn append(&mut self, record: &T) -> Result<u64> {
        let payload = bson::to_vec(&Entry { record })?;
        let sequence = self.writer.next_sequence_id();
        let result = self.writer.append(payload)?;
        if !matches!(result, AppendOutcome::WrittenNotSynced) {
            bail!("journal append did not complete: {result:?}");
        }
        self.sync()?;
        Ok(sequence)
    }

    pub fn reclaim_before(&mut self, acknowledged: u64) -> Result<u64> {
        Ok(self.writer.reclaim_before(acknowledged)?)
    }

    fn sync(&mut self) -> Result<()> {
        let observation = self.writer.sync_observed(&self.probe)?;
        if let Some(event) = observation.event {
            warn!(event = ?event, "WAL storage sync telemetry event");
        }
        if !matches!(observation.outcome, AppendOutcome::Durable) {
            bail!("journal sync did not complete: {:?}", observation.outcome);
        }
        Ok(())
    }
}
