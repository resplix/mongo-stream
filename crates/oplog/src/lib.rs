//! Change Data Capture (CDC) stream decoder, oplog tailer, and resume token manager.
//!
//! Provides verifiable, low-latency change data capture by combining:
//! 1. MongoDB Change Streams (`$changeStream`) with `startAtOperationTime` anchored
//!    to the initial snapshot cluster time, with resume token (`resumeAfter`) checkpointing.
//! 2. Direct Oplog (`local.oplog.rs`) tailable awaitData cursor for low-level mutation streaming.
//! 3. Idempotent CDC event applier for live replication and Point-In-Time Recovery (PITR).

use futures::stream::Stream;
use futures::StreamExt;
use mongodb::bson::{doc, Document, Timestamp};
use mongodb::change_stream::event::ChangeStreamEvent;
use mongodb::options::{
    ChangeStreamOptions, CursorType, FindOptions, FullDocumentBeforeChange, FullDocumentType,
};
use mongodb::Client;
use serde::{Deserialize, Serialize};
use std::pin::Pin;
use std::task::{Context, Poll};
use thiserror::Error;
use tracing::{debug, error, info, warn};

#[derive(Error, Debug)]
pub enum OplogError {
    #[error("MongoDB driver error: {0}")]
    Mongo(#[from] mongodb::error::Error),
    #[error("Invalid oplog format: {0}")]
    InvalidFormat(String),
    #[error("Change stream closed unexpectedly")]
    StreamClosed,
}

/// Operation type for a CDC mutation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum CdcOpType {
    Insert,
    Update,
    Replace,
    Delete,
    Drop,
    DropDatabase,
    Rename,
    Other(String),
}

/// A structured change event captured from MongoDB.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CdcEvent {
    /// Opaque resume token document used to restart change streams precisely.
    pub resume_token: Option<Document>,
    /// Cluster timestamp when this mutation occurred.
    pub cluster_time: Timestamp,
    /// Target database name.
    pub db: String,
    /// Target collection name.
    pub collection: String,
    /// Mutation type.
    pub op_type: CdcOpType,
    /// Document identifier (`_id` field).
    pub document_key: Option<Document>,
    /// Full document payload (for inserts, replaces, or full-lookup updates).
    pub full_document: Option<Document>,
    /// Field delta descriptions for updates (fields updated / fields removed).
    pub update_description: Option<Document>,
}

/// High-level CDC streaming client.
pub struct CdcStreamer {
    client: Client,
    db_name: String,
    collection_name: Option<String>,
}

impl CdcStreamer {
    pub fn new(client: Client, db_name: String, collection_name: Option<String>) -> Self {
        Self {
            client,
            db_name,
            collection_name,
        }
    }

    /// Open a change stream starting from an exact cluster time or resume token.
    pub async fn open_change_stream(
        &self,
        start_cluster_time: Option<Timestamp>,
        resume_after: Option<Document>,
    ) -> Result<CdcChangeStream, OplogError> {
        let mut opts = ChangeStreamOptions::default();
        opts.full_document = Some(FullDocumentType::UpdateLookup);

        if let Some(token) = resume_after {
            info!("Resuming change stream using resume token");
            opts.resume_after = Some(token);
        } else if let Some(ts) = start_cluster_time {
            info!(
                cluster_time = %format!("Timestamp({}, {})", ts.time, ts.increment),
                "Opening change stream starting at cluster time"
            );
            opts.start_at_operation_time = Some(ts);
        }

        let db = self.client.database(&self.db_name);
        let stream = match &self.collection_name {
            Some(coll) => {
                let collection = db.collection::<Document>(coll);
                collection.watch().with_options(opts).await?
            }
            None => db.watch().with_options(opts).await?,
        };

        Ok(CdcChangeStream { inner: stream })
    }

    /// Direct Oplog tailing (`local.oplog.rs`) starting from a cluster time.
    /// Used when change streams are unsupported or direct oplog replication is preferred.
    pub async fn tail_oplog(
        &self,
        start_cluster_time: Timestamp,
    ) -> Result<OplogTailStream, OplogError> {
        let local_db = self.client.database("local");
        let oplog = local_db.collection::<Document>("oplog.rs");

        let mut filter = doc! {
            "ts": { "$gte": start_cluster_time }
        };

        if let Some(coll) = &self.collection_name {
            filter.insert("ns", format!("{}.{}", self.db_name, coll));
        } else {
            filter.insert("ns", doc! { "$regex": format!("^{}\\.", regex_escape(&self.db_name)) });
        }

        let opts = FindOptions::builder()
            .cursor_type(CursorType::TailableAwait)
            .no_cursor_timeout(true)
            .build();

        info!(
            db = %self.db_name,
            start_ts = %format!("Timestamp({}, {})", start_cluster_time.time, start_cluster_time.increment),
            "Started tailable cursor over local.oplog.rs"
        );

        let cursor = oplog.find(filter).with_options(opts).await?;
        Ok(OplogTailStream { cursor })
    }
}

/// Async stream wrapper around MongoDB's native `ChangeStream`.
pub struct CdcChangeStream {
    inner: mongodb::change_stream::ChangeStream<ChangeStreamEvent<Document>>,
}

impl Stream for CdcChangeStream {
    type Item = Result<CdcEvent, OplogError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(event))) => {
                let cluster_time = event.cluster_time.unwrap_or(Timestamp {
                    time: 0,
                    increment: 0,
                });
                let resume_token = event.id;

                let op_type = match event.operation_type {
                    mongodb::change_stream::event::OperationType::Insert => CdcOpType::Insert,
                    mongodb::change_stream::event::OperationType::Update => CdcOpType::Update,
                    mongodb::change_stream::event::OperationType::Replace => CdcOpType::Replace,
                    mongodb::change_stream::event::OperationType::Delete => CdcOpType::Delete,
                    mongodb::change_stream::event::OperationType::Drop => CdcOpType::Drop,
                    mongodb::change_stream::event::OperationType::DropDatabase => {
                        CdcOpType::DropDatabase
                    }
                    mongodb::change_stream::event::OperationType::Rename => CdcOpType::Rename,
                    other => CdcOpType::Other(format!("{:?}", other)),
                };

                let ns = event.ns.unwrap_or_else(|| mongodb::Namespace {
                    db: "unknown".into(),
                    coll: "unknown".into(),
                });

                let update_desc = event.update_description.map(|ud| {
                    let mut d = Document::new();
                    if let Some(uf) = ud.updated_fields {
                        d.insert("updatedFields", uf);
                    }
                    if !ud.removed_fields.is_empty() {
                        d.insert("removedFields", ud.removed_fields);
                    }
                    d
                });

                let cdc_event = CdcEvent {
                    resume_token: Some(resume_token),
                    cluster_time,
                    db: ns.db,
                    collection: ns.coll,
                    op_type,
                    document_key: event.document_key,
                    full_document: event.full_document,
                    update_description: update_desc,
                };

                Poll::Ready(Some(Ok(cdc_event)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(OplogError::Mongo(e)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Async stream wrapper for raw `local.oplog.rs` cursor.
pub struct OplogTailStream {
    cursor: mongodb::Cursor<Document>,
}

impl Stream for OplogTailStream {
    type Item = Result<CdcEvent, OplogError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.cursor).poll_next(cx) {
            Poll::Ready(Some(Ok(raw_op))) => {
                let ts = raw_op.get_timestamp("ts").unwrap_or(Timestamp {
                    time: 0,
                    increment: 0,
                });
                let op = raw_op.get_str("op").unwrap_or("");
                let ns = raw_op.get_str("ns").unwrap_or("");

                let (db_name, coll_name) = match ns.split_once('.') {
                    Some((d, c)) => (d.to_string(), c.to_string()),
                    None => (ns.to_string(), "".to_string()),
                };

                let op_type = match op {
                    "i" => CdcOpType::Insert,
                    "u" => CdcOpType::Update,
                    "d" => CdcOpType::Delete,
                    "c" => CdcOpType::Other("command".to_string()),
                    other => CdcOpType::Other(other.to_string()),
                };

                let doc_key = raw_op.get_document("o2").ok().cloned();
                let full_doc = raw_op.get_document("o").ok().cloned();

                let cdc_event = CdcEvent {
                    resume_token: None,
                    cluster_time: ts,
                    db: db_name,
                    collection: coll_name,
                    op_type,
                    document_key: doc_key,
                    full_document: full_doc,
                    update_description: None,
                };

                Poll::Ready(Some(Ok(cdc_event)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(OplogError::Mongo(e)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Idempotent event applier that replicates mutations to target database.
pub struct CdcApplier {
    client: Client,
}

impl CdcApplier {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    /// Apply a single CDC mutation to the target MongoDB instance idempotently.
    pub async fn apply(&self, event: &CdcEvent) -> Result<(), OplogError> {
        if event.collection.is_empty() {
            return Ok(());
        }

        let coll = self
            .client
            .database(&event.db)
            .collection::<Document>(&event.collection);

        match &event.op_type {
            CdcOpType::Insert => {
                if let Some(doc) = &event.full_document {
                    if let Some(id) = doc.get("_id") {
                        // Upsert by _id so duplicate oplog events are completely idempotent
                        let filter = doc! { "_id": id.clone() };
                        let update = doc! { "$set": doc.clone() };
                        let opts = mongodb::options::UpdateOptions::builder()
                            .upsert(true)
                            .build();
                        coll.update_one(filter, update).with_options(opts).await?;
                    } else {
                        coll.insert_one(doc.clone()).await?;
                    }
                }
            }
            CdcOpType::Replace => {
                if let (Some(filter), Some(doc)) = (&event.document_key, &event.full_document) {
                    let opts = mongodb::options::ReplaceOptions::builder()
                        .upsert(true)
                        .build();
                    coll.replace_one(filter.clone(), doc.clone())
                        .with_options(opts)
                        .await?;
                }
            }
            CdcOpType::Update => {
                if let Some(filter) = &event.document_key {
                    if let Some(full_doc) = &event.full_document {
                        // If full document is available from updateLookup, upsert it
                        let update = doc! { "$set": full_doc.clone() };
                        let opts = mongodb::options::UpdateOptions::builder()
                            .upsert(true)
                            .build();
                        coll.update_one(filter.clone(), update)
                            .with_options(opts)
                            .await?;
                    } else if let Some(desc) = &event.update_description {
                        let mut update_doc = Document::new();
                        if let Ok(updated) = desc.get_document("updatedFields") {
                            update_doc.insert("$set", updated.clone());
                        }
                        if let Ok(removed) = desc.get_array("removedFields") {
                            let mut unset_doc = Document::new();
                            for item in removed {
                                if let Some(field) = item.as_str() {
                                    unset_doc.insert(field, "");
                                }
                            }
                            if !unset_doc.is_empty() {
                                update_doc.insert("$unset", unset_doc);
                            }
                        }
                        if !update_doc.is_empty() {
                            coll.update_one(filter.clone(), update_doc).await?;
                        }
                    }
                }
            }
            CdcOpType::Delete => {
                if let Some(filter) = &event.document_key {
                    coll.delete_one(filter.clone()).await?;
                }
            }
            CdcOpType::Drop => {
                coll.drop().await?;
            }
            CdcOpType::DropDatabase => {
                self.client.database(&event.db).drop().await?;
            }
            CdcOpType::Rename | CdcOpType::Other(_) => {
                debug!("Skipping unhandled or DDL mutation: {:?}", event.op_type);
            }
        }

        Ok(())
    }
}

fn regex_escape(s: &str) -> String {
    let mut escaped = String::new();
    for c in s.chars() {
        if "^$.*+?()[]{}|\\".contains(c) {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_regex_escape() {
        assert_eq!(regex_escape("test.db"), "test\\.db");
        assert_eq!(regex_escape("normal"), "normal");
    }

    #[test]
    fn test_cdc_event_serialization() {
        let event = CdcEvent {
            resume_token: Some(doc! { "_data": "token123" }),
            cluster_time: Timestamp {
                time: 1729900000,
                increment: 1,
            },
            db: "mydb".into(),
            collection: "users".into(),
            op_type: CdcOpType::Insert,
            document_key: Some(doc! { "_id": 123 }),
            full_document: Some(doc! { "_id": 123, "name": "Alice" }),
            update_description: None,
        };

        let json = serde_json::to_string(&event).unwrap();
        let decoded: CdcEvent = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.db, "mydb");
        assert_eq!(decoded.op_type, CdcOpType::Insert);
    }
}
