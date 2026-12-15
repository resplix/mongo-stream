use std::{
    fs::{self, OpenOptions},
    io::Write,
};

use tempfile::tempdir;
use wal_rs::{AppendOutcome, Writer, WriterOptions};

#[test]
fn bounded_oplog_checkpoint_repairs_torn_tail_and_resumes(
) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempdir()?;
    let options = WriterOptions {
        max_segment_bytes: 128,
        max_payload_bytes: 64,
    };

    let retained_from = {
        let mut writer = Writer::open_bounded(dir.path(), options, 256)?;
        for seq in 0..4u64 {
            assert!(matches!(
                writer.append(format!("resume-tok-{seq:02}").into_bytes())?,
                AppendOutcome::WrittenNotSynced
            ));
        }
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        writer.reclaim_before(2)?;
        let retained = writer.first_sequence_id();
        writer.append(b"resume-tok-04".to_vec())?;
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        retained
    };

    let mut segs: Vec<_> = fs::read_dir(dir.path())?
        .filter_map(|e| e.ok().map(|entry| entry.path()))
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("wal"))
        .collect();
    segs.sort();
    let tail = segs.last().expect("expected active wal segment");
    let mut file = OpenOptions::new().append(true).open(tail)?;
    file.write_all(&[0xB0, 0x05, 0xFF, 0x01])?;
    file.sync_all()?;
    drop(file);

    let mut reopened = Writer::open_bounded(dir.path(), options, 256)?;
    assert_eq!(reopened.first_sequence_id(), retained_from);
    let seqs: Vec<u64> = reopened
        .replay()
        .map(|r| r.map(|f| f.sequence_id))
        .collect::<Result<_, _>>()?;
    assert_eq!(seqs, (retained_from..=4).collect::<Vec<_>>());
    Ok(())
}
