//! Deterministic, human-readable "Resplix Commerce Ledger" BSON dataset and
//! live CDC mutation generator for MongoDB testing without external scripts.

use anyhow::Result;
use mongodb::{
    Client,
    bson::{Bson, DateTime, Document, doc},
};

/// Generates deterministic chaotic ledger BSON documents from `seed`.
/// Intentionally places `"kind"` before `"_id"` on half the documents to test
/// BSON canonicalization when MongoDB promotes `_id` to the first field on insert.
pub fn generate_orders(seed: u64, count: usize) -> Vec<Document> {
    let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
    let statuses = ["PENDING", "SETTLED", "DISPUTED", "CANCELLED"];
    let currencies = ["USD", "EUR", "KES", "JPY"];
    let notes = [
        Some("Standard settlement — José García 📦"),
        None,
        Some("Quote \"test\" \\ slash\nmultiline entry — 東京物流"),
        Some("Łukasz Żółć priority wire"),
    ];

    let mut docs = Vec::with_capacity(count);
    for idx in 0..count {
        state = splitmix64(state);
        let customer_num = if idx % 5 < 2 { 0 } else { (state % 64) + 1 };
        let status = statuses[(state as usize) % statuses.len()];
        let currency = currencies[((state >> 8) as usize) % currencies.len()];
        let note = notes[((state >> 16) as usize) % notes.len()];
        let amount_cents = match idx % 7 {
            0 => 0_i64,
            1 => -((state % 50_000) as i64 + 1),
            _ => (state % 10_000_000) as i64 + 100,
        };
        let payload_len = if idx % 13 == 0 { 4096 } else { 24 };
        let payload = "x".repeat(payload_len);
        let note_bson = match note {
            Some(text) => Bson::String(text.to_owned()),
            None => Bson::Null,
        };
        let meta = doc! {
            "source": "resplix-sim",
            "seq": idx as i64,
            "tags": ["ledger", status.to_lowercase(), "📦"],
            "nested": { "skew_bucket": customer_num == 0, "attempt": (idx % 3 + 1) as i32 },
        };

        let mut d = Document::new();
        if idx % 2 == 1 {
            d.insert("kind", "ledger-order");
        }
        d.insert("_id", idx as i64 + 1);
        if idx % 2 == 0 {
            d.insert("kind", "ledger-order");
        }
        d.insert("customer_id", format!("cust-{customer_num:03}"));
        d.insert("status", status);
        d.insert("amount_cents", amount_cents);
        d.insert("currency", currency);
        d.insert("note", note_bson);
        d.insert("metadata", meta);
        d.insert("payload", payload);
        d.insert("created_at", DateTime::from_millis(1_735_689_600_000 + (idx as i64) * 1000));
        docs.push(d);
    }
    docs
}

/// Drops (if `reset`) and seeds `count` deterministic chaotic documents into `db.collection`.
pub async fn seed_orders(
    client: &Client,
    db: &str,
    collection: &str,
    seed: u64,
    count: usize,
    reset: bool,
) -> Result<usize> {
    let coll = client.database(db).collection::<Document>(collection);
    if reset {
        coll.drop().await?;
    }
    let docs = generate_orders(seed, count);
    for batch in docs.chunks(1000) {
        coll.insert_many(batch.to_vec()).await?;
    }
    Ok(docs.len())
}

/// Runs a deterministic mix of insertOne, updateOne ($set/$unset), replaceOne, and deleteOne
/// mutations on `db.collection` to simulate live CDC activity.
pub async fn run_cdc_mutations(
    client: &Client,
    db: &str,
    collection: &str,
    seed: u64,
    rounds: usize,
) -> Result<(usize, usize, usize, usize)> {
    let coll = client.database(db).collection::<Document>(collection);
    let baseline = coll.count_documents(doc! {}).await?;
    let mut state = seed ^ 0xD1B5_4A32_D192_ED03;
    let (mut inserts, mut updates, mut replaces, mut deletes) = (0usize, 0usize, 0usize, 0usize);
    let mut next_id = baseline as i64 + 10_000;

    for step in 0..rounds {
        state = splitmix64(state);
        match step % 4 {
            0 => {
                coll.insert_one(doc! {
                    "_id": next_id,
                    "kind": "cdc-insert",
                    "customer_id": "cust-cdc",
                    "status": "PENDING",
                    "amount_cents": (state % 50_000) as i64 + 1,
                    "note": format!("CDC insert #{step} — café 🚀"),
                })
                .await?;
                next_id += 1;
                inserts += 1;
            }
            1 if baseline > 0 => {
                let target_id = ((state % baseline) as i64) + 1;
                coll.update_one(
                    doc! { "_id": target_id },
                    doc! {
                        "$set": { "status": "SETTLED", "metadata.cdc_step": step as i64 },
                        "$unset": { "note": "" }
                    },
                )
                .await?;
                updates += 1;
            }
            2 if baseline > 1 => {
                let target_id = ((state % baseline) as i64) + 1;
                coll.replace_one(
                    doc! { "_id": target_id },
                    doc! {
                        "_id": target_id,
                        "kind": "cdc-replace",
                        "customer_id": "cust-000",
                        "status": "DISPUTED",
                        "amount_cents": 4242_i64,
                    },
                )
                .await?;
                replaces += 1;
            }
            _ if next_id > baseline as i64 + 10_000 => {
                let del_id = next_id - 1;
                coll.delete_one(doc! { "_id": del_id }).await?;
                deletes += 1;
            }
            _ => {}
        }
    }
    Ok((inserts, updates, replaces, deletes))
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
    fn generates_deterministic_chaotic_bson_orders() {
        let a = generate_orders(42, 32);
        let b = generate_orders(42, 32);
        assert_eq!(a, b);
        assert_ne!(a, generate_orders(43, 32));
        assert!(a.iter().any(|d| matches!(d.get("note"), Some(Bson::Null))));
        assert!(a.iter().any(|d| d.keys().next().map(String::as_str) == Some("kind")));
        assert!(a.iter().any(|d| d.get_str("payload").is_ok_and(|p| p.len() == 4096)));
    }
}
