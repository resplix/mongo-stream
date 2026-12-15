//! Parallel size-targeted "Resplix Commerce Ledger" BSON dataset seeder.

use std::str::FromStr;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Instant;

use anyhow::Result;
use mongodb::{
    Client,
    bson::{self, Bson, DateTime, Document, doc},
};
use tokio::sync::{Mutex, mpsc};

/// Row shape profile used when seeding synthetic chaotic datasets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DatasetProfile {
    #[default]
    Ledger,
    WideBlob,
    Skewed,
}

impl FromStr for DatasetProfile {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ledger" => Ok(Self::Ledger),
            "wide" | "wide-blob" | "overflow" => Ok(Self::WideBlob),
            "skew" | "skewed" => Ok(Self::Skewed),
            other => {
                anyhow::bail!("unknown dataset profile '{other}' (expected ledger|wide|skewed)")
            }
        }
    }
}

/// Target size or document count for seeding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeedTarget {
    Rows(usize),
    Bytes(u64),
}

/// Summary statistics from a parallel MongoDB seeding run.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SeedStats {
    pub docs_inserted: u64,
    pub approx_bytes: u64,
    pub elapsed_secs: f64,
}

/// Parses human byte sizes such as `16MB`, `2GiB`, `512K`, or plain integer byte counts.
pub fn parse_byte_size(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    anyhow::ensure!(!trimmed.is_empty(), "size string cannot be empty");
    let split_idx = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (num_part, unit_part) = trimmed.split_at(split_idx);
    let value: u64 = num_part
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid numeric prefix in size '{raw}'"))?;
    let unit = unit_part.trim().to_ascii_uppercase();
    let mult: u64 = match unit.as_str() {
        "" | "B" => 1,
        "K" | "KB" => 1_000,
        "KI" | "KIB" => 1_024,
        "M" | "MB" => 1_000_000,
        "MI" | "MIB" => 1_048_576,
        "G" | "GB" => 1_000_000_000,
        "GI" | "GIB" => 1_073_741_824,
        "T" | "TB" => 1_000_000_000_000,
        "TI" | "TIB" => 1_099_511_627_776,
        _ => anyhow::bail!("unknown byte suffix '{unit_part}' in '{raw}'"),
    };
    value
        .checked_mul(mult)
        .ok_or_else(|| anyhow::anyhow!("byte size '{raw}' overflows u64"))
}

/// Generates one deterministic chaotic BSON document at index `seq` from `seed` and `profile`.
pub fn generate_order_at(seed: u64, doc_id: i64, seq: usize, profile: DatasetProfile) -> Document {
    let statuses = ["PENDING", "SETTLED", "DISPUTED", "CANCELLED"];
    let currencies = ["USD", "EUR", "KES", "JPY"];
    let notes = [
        Some("Standard settlement — José García 📦"),
        None,
        Some("Quote \"test\" \\ slash\nmultiline entry — 東京物流"),
        Some("Łukasz Żółć priority wire"),
    ];

    let state = splitmix64(
        seed ^ (seq as u64)
            .wrapping_add(1)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15),
    );
    let customer_num = match profile {
        DatasetProfile::Skewed => {
            if seq % 4 < 3 {
                0
            } else {
                (state % 64) + 1
            }
        }
        _ => {
            if seq % 5 < 2 {
                0
            } else {
                (state % 64) + 1
            }
        }
    };
    let status = statuses[(state as usize) % statuses.len()];
    let currency = currencies[((state >> 8) as usize) % currencies.len()];
    let note = notes[((state >> 16) as usize) % notes.len()];
    let amount_cents = match seq % 7 {
        0 => 0_i64,
        1 => -((state % 50_000) as i64 + 1),
        _ => (state % 10_000_000) as i64 + 100,
    };
    let payload_len = match profile {
        DatasetProfile::WideBlob => {
            if seq % 8 == 0 {
                32_768
            } else {
                4_096
            }
        }
        _ => {
            if seq % 13 == 0 {
                4_096
            } else {
                24
            }
        }
    };
    let payload = "x".repeat(payload_len);
    let note_bson = match note {
        Some(text) => Bson::String(text.to_owned()),
        None => Bson::Null,
    };
    let meta = doc! {
        "source": "resplix-sim",
        "seq": seq as i64,
        "tags": ["ledger", status.to_lowercase(), "📦"],
        "nested": { "skew_bucket": customer_num == 0, "attempt": (seq % 3 + 1) as i32 },
    };

    let mut d = Document::new();
    if seq % 2 == 1 {
        d.insert("kind", "ledger-order");
    }
    d.insert("_id", doc_id);
    if seq % 2 == 0 {
        d.insert("kind", "ledger-order");
    }
    d.insert("customer_id", format!("cust-{customer_num:03}"));
    d.insert("status", status);
    d.insert("amount_cents", amount_cents);
    d.insert("currency", currency);
    d.insert("note", note_bson);
    d.insert("metadata", meta);
    d.insert("payload", payload);
    d.insert(
        "created_at",
        DateTime::from_millis(1_735_689_600_000 + (seq as i64) * 1000),
    );
    d
}

/// Computes exact encoded BSON document byte length.
pub fn estimate_bson_bytes(doc: &Document) -> u64 {
    bson::to_vec(doc).map(|buf| buf.len() as u64).unwrap_or(256)
}

/// Generates deterministic BSON documents until cumulative wire bytes reach `target_bytes`.
pub fn generate_orders_for_bytes(
    seed: u64,
    target_bytes: u64,
    profile: DatasetProfile,
) -> Vec<Document> {
    let mut docs = Vec::new();
    let mut total = 0u64;
    let mut seq = 0usize;
    while total < target_bytes {
        let doc = generate_order_at(seed, seq as i64 + 1, seq, profile);
        total = total.saturating_add(estimate_bson_bytes(&doc));
        docs.push(doc);
        seq += 1;
    }
    docs
}

/// Drops (if `reset`) and seeds documents into `db.collection` using bounded parallel `insert_many` workers.
pub async fn seed_orders_batched(
    client: &Client,
    db: &str,
    collection: &str,
    seed: u64,
    target: SeedTarget,
    workers: usize,
    reset: bool,
    profile: DatasetProfile,
) -> Result<SeedStats> {
    let started = Instant::now();
    let workers = workers.max(1);
    let coll = client.database(db).collection::<Document>(collection);
    if reset {
        coll.drop().await?;
    }
    let base_id = if reset {
        0_i64
    } else {
        coll.count_documents(doc! {}).await? as i64 + 10_000
    };

    let (tx, rx) = mpsc::channel::<Vec<Document>>(workers * 2);
    let rx = Arc::new(Mutex::new(rx));
    let inserted_docs = Arc::new(AtomicU64::new(0));
    let inserted_bytes = Arc::new(AtomicU64::new(0));

    let docs_counter = Arc::clone(&inserted_docs);
    let bytes_counter = Arc::clone(&inserted_bytes);
    let producer = tokio::spawn(async move {
        let mut seq = 0usize;
        let mut total_bytes = 0u64;
        let mut batch = Vec::with_capacity(512);
        let mut batch_bytes = 0u64;
        const MAX_BATCH_DOCS: usize = 500;
        const MAX_BATCH_BYTES: u64 = 2 * 1024 * 1024;

        loop {
            let done = match target {
                SeedTarget::Rows(max_rows) => seq >= max_rows,
                SeedTarget::Bytes(max_bytes) => total_bytes >= max_bytes,
            };
            if done {
                break;
            }
            let doc = generate_order_at(seed, base_id + seq as i64 + 1, seq, profile);
            let est = estimate_bson_bytes(&doc);
            total_bytes = total_bytes.saturating_add(est);
            batch_bytes = batch_bytes.saturating_add(est);
            batch.push(doc);
            seq += 1;

            if batch.len() >= MAX_BATCH_DOCS || batch_bytes >= MAX_BATCH_BYTES {
                docs_counter.fetch_add(batch.len() as u64, Ordering::Relaxed);
                bytes_counter.fetch_add(batch_bytes, Ordering::Relaxed);
                batch_bytes = 0;
                let chunk = std::mem::replace(&mut batch, Vec::with_capacity(512));
                if tx.send(chunk).await.is_err() {
                    break;
                }
            }
        }
        if !batch.is_empty() {
            docs_counter.fetch_add(batch.len() as u64, Ordering::Relaxed);
            bytes_counter.fetch_add(batch_bytes, Ordering::Relaxed);
            let _ = tx.send(batch).await;
        }
    });

    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let rx = Arc::clone(&rx);
        let worker_coll = coll.clone();
        handles.push(tokio::spawn(async move {
            loop {
                let maybe_batch = {
                    let mut guard = rx.lock().await;
                    guard.recv().await
                };
                let Some(batch) = maybe_batch else {
                    break;
                };
                worker_coll.insert_many(batch).ordered(false).await?;
            }
            Ok::<_, anyhow::Error>(())
        }));
    }

    producer.await?;
    for handle in handles {
        handle.await??;
    }

    Ok(SeedStats {
        docs_inserted: inserted_docs.load(Ordering::Relaxed),
        approx_bytes: inserted_bytes.load(Ordering::Relaxed),
        elapsed_secs: started.elapsed().as_secs_f64(),
    })
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_byte_sizes_and_hits_bson_target() {
        assert_eq!(parse_byte_size("32MB").unwrap(), 32_000_000);
        assert_eq!(parse_byte_size("4MiB").unwrap(), 4 * 1024 * 1024);
        assert!(parse_byte_size("0KB").is_ok());
        assert!(parse_byte_size("nope").is_err());

        let docs = generate_orders_for_bytes(42, 64 * 1024, DatasetProfile::WideBlob);
        let bytes: u64 = docs.iter().map(estimate_bson_bytes).sum();
        assert!(bytes >= 64 * 1024);
        assert!(!docs.is_empty());
    }
}
