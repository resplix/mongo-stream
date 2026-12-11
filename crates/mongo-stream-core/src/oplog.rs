//! Change Data Capture (CDC) stream decoder, oplog tailer, and resume token manager.
//!
//! Provides verifiable, low-latency change data capture by combining:
//! 1. MongoDB Change Streams (`$changeStream`) with `startAtOperationTime` anchored
//!    to the initial snapshot cluster time, with resume token (`resumeAfter`) checkpointing.
//! 2. Direct Oplog (`local.oplog.rs`) tailable awaitData cursor for low-level mutation streaming.
//! 3. Idempotent CDC event applier for live replication and Point-In-Time Recovery (PITR).

use futures::stream::Stream;
use mongodb::Client;
use mongodb::bson::{Document, Timestamp, doc};
use mongodb::change_stream::event::{ChangeStreamEvent, ResumeToken};
use mongodb::options::{
    ChangeStreamOptions, CursorType, FindOptions, FullDocumentType, WriteConcern,
};
use serde::{Deserialize, Serialize};
use std::pin::Pin;
use std::task::{Context, Poll};
use thiserror::Error;
use tracing::{debug, info};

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
    pub resume_token: Option<ResumeToken>,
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
        resume_after: Option<ResumeToken>,
    ) -> Result<CdcChangeStream, OplogError> {
        self.open_stream(start_cluster_time, resume_after, false)
            .await
    }

    pub(crate) async fn open_journal_stream(
        &self,
        start_cluster_time: Timestamp,
        resume_after: Option<ResumeToken>,
    ) -> Result<CdcChangeStream, OplogError> {
        self.open_stream(Some(start_cluster_time), resume_after, true)
            .await
    }

    async fn open_stream(
        &self,
        start_cluster_time: Option<Timestamp>,
        resume_after: Option<ResumeToken>,
        journal: bool,
    ) -> Result<CdcChangeStream, OplogError> {
        let mut opts = ChangeStreamOptions::default();
        if journal {
            opts.show_expanded_events = Some(true);
        } else {
            opts.full_document = Some(FullDocumentType::UpdateLookup);
        }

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
            filter.insert(
                "ns",
                doc! { "$regex": format!("^{}\\.", regex_escape(&self.db_name)) },
            );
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

                let (db_name, coll_name) = match event.ns {
                    Some(ns) => (ns.db, ns.coll.unwrap_or_default()),
                    None => ("unknown".into(), "".into()),
                };

                let update_desc = match event.update_description {
                    Some(description) => match mongodb::bson::to_document(&description) {
                        Ok(document) => Some(document),
                        Err(err) => {
                            return Poll::Ready(Some(Err(OplogError::InvalidFormat(
                                err.to_string(),
                            ))));
                        }
                    },
                    None => None,
                };

                let cdc_event = CdcEvent {
                    resume_token: Some(resume_token),
                    cluster_time,
                    db: db_name,
                    collection: coll_name,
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

pub(crate) const RECEIPT_COLLECTION: &str = "_mongo_stream_receipts";

/// Idempotent event applier that replicates mutations to target database.
pub struct CdcApplier {
    client: Client,
}

impl CdcApplier {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    /// Atomically apply a change and record its source token on the destination.
    pub(crate) async fn apply_with_receipt(
        &self,
        identity: &str,
        event: &CdcEvent,
    ) -> Result<(), OplogError> {
        let invalid = |message: &str| OplogError::InvalidFormat(message.to_owned());
        let token = event
            .resume_token
            .as_ref()
            .ok_or_else(|| invalid("missing resume token"))?;
        let token = mongodb::bson::to_bson(token)
            .map_err(|err| OplogError::InvalidFormat(err.to_string()))?;
        let key = doc! { "job": identity, "token": token };
        let filter = event
            .document_key
            .as_ref()
            .ok_or_else(|| invalid("missing document key"))?;
        let db = self.client.database(&event.db);
        let receipts = db.collection::<Document>(RECEIPT_COLLECTION);
        let collection = db.collection::<Document>(&event.collection);
        let mut session = self.client.start_session().await?;
        session
            .start_transaction()
            .write_concern(WriteConcern::majority())
            .await?;

        if receipts
            .find_one(doc! {"_id": &key})
            .session(&mut session)
            .await?
            .is_some()
        {
            session.abort_transaction().await?;
            return Ok(());
        }

        match event.op_type {
            CdcOpType::Insert | CdcOpType::Replace => {
                let document = event
                    .full_document
                    .as_ref()
                    .ok_or_else(|| invalid("missing insert or replacement document"))?;
                collection
                    .replace_one(filter.clone(), document)
                    .upsert(true)
                    .session(&mut session)
                    .await?;
            }
            CdcOpType::Update => {
                let delta = event
                    .update_description
                    .as_ref()
                    .ok_or_else(|| invalid("missing update description"))?;
                if delta
                    .get_array("truncatedArrays")
                    .is_ok_and(|array| !array.is_empty())
                    || delta
                        .get_document("disambiguatedPaths")
                        .is_ok_and(|paths| !paths.is_empty())
                {
                    return Err(invalid(
                        "array truncation or ambiguous update path requires a new baseline",
                    ));
                }
                let mut update = Document::new();
                if let Ok(fields) = delta.get_document("updatedFields") {
                    if !fields.is_empty() {
                        update.insert("$set", fields.clone());
                    }
                }
                if let Ok(fields) = delta.get_array("removedFields") {
                    let mut unset = Document::new();
                    for field in fields {
                        unset.insert(
                            field
                                .as_str()
                                .ok_or_else(|| invalid("invalid removed field"))?,
                            "",
                        );
                    }
                    if !unset.is_empty() {
                        update.insert("$unset", unset);
                    }
                }
                if !update.is_empty() {
                    let result = collection
                        .update_one(filter.clone(), update)
                        .session(&mut session)
                        .await?;
                    if result.matched_count != 1 {
                        return Err(invalid(
                            "update target is missing; restore the source baseline first",
                        ));
                    }
                }
            }
            CdcOpType::Delete => {
                collection
                    .delete_one(filter.clone())
                    .session(&mut session)
                    .await?;
            }
            _ => return Err(invalid("unsupported change-stream operation")),
        }
        receipts
            .insert_one(doc! { "_id": key })
            .session(&mut session)
            .await?;
        session.commit_transaction().await?;
        Ok(())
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
            resume_token: None,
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
