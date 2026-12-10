use std::{marker::PhantomData, path::Path};

use anyhow::{Result, bail};
use mongodb::bson;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use wal_rs::{AppendOutcome, Writer};

#[derive(Serialize, Deserialize)]
struct Entry<T> {
    record: T,
}

/// A typed journal. Acknowledgement follows publication of the durable prefix.
pub struct Journal<T> {
    writer: Writer,
    kind: PhantomData<T>,
}

impl<T: Serialize + DeserializeOwned> Journal<T> {
    pub fn open(path: &Path) -> Result<Self> {
        let writer = Writer::open(path)?;
        let mut total = 0;
        for record in writer.replay() {
            record?;
            total += 1;
        }
        let mut journal = Self {
            writer,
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

    fn sync(&mut self) -> Result<()> {
        let result = self.writer.sync()?;
        if !matches!(result, AppendOutcome::Durable) {
            bail!("journal sync did not complete: {result:?}");
        }
        Ok(())
    }
}
