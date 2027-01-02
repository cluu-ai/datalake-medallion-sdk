//! Listing and batched deletion below one S3 directory, for table maintenance.
//!
//! `PyArrow` deletes one object per request and, after each one, writes an
//! empty object named like the parent directory to keep it visible. On a table
//! that is a write per deleted file, many of them to the same key, which S3
//! throttles; with Iceberg's object storage layout each deleted file also
//! leaves an empty object behind for good. `DeleteObjects` takes 1,000 keys
//! per request and writes nothing.
//!
//! The requests use the TLS stack of this crate, which offers the hybrid
//! post-quantum key exchange (`X25519MLKEM768`) whatever `OpenSSL` the host
//! process has.

use std::time::Duration;

use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::types::{Delete, ObjectIdentifier};
use aws_sdk_s3::Client;

use super::s3::{build_client, S3Options};
use crate::error::DatalakeError;

/// Keys per `DeleteObjects` request (the limit of S3).
pub const DELETE_BATCH: usize = 1_000;
/// Times the keys S3 throttles inside a successful response are sent.
const ROUNDS: u32 = 5;
const REQUEST_ATTEMPTS: u32 = 10;

/// One object of a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    /// Full key.
    pub key: String,
    /// Size in bytes.
    pub size: u64,
}

impl ListedObject {
    /// Whether this is the empty object some clients write for a directory.
    #[must_use]
    pub fn is_directory_marker(&self) -> bool {
        self.size == 0 && self.key.ends_with('/')
    }
}

/// Lists and deletes objects for maintenance jobs. Ingestion never uses it:
/// its role needs no `s3:DeleteObject`.
#[derive(Debug, Clone)]
pub struct S3Sweep {
    client: Client,
}

impl S3Sweep {
    /// Builds a client from `options`, with the credentials of `profile` when
    /// given. Throttled requests are retried at an adaptive rate.
    pub async fn connect(options: S3Options, profile: Option<String>) -> Self {
        let retry = RetryConfig::adaptive().with_max_attempts(REQUEST_ATTEMPTS);
        Self {
            client: build_client(options, profile, Some(retry)).await,
        }
    }

    /// Objects below `directory` last modified before `before` (seconds since
    /// the epoch). The prefix ends in `/`: a sibling whose name only starts
    /// the same (`app_logs_quarantine` next to `app_logs`) is never listed.
    ///
    /// # Errors
    ///
    /// [`DatalakeError::Configuration`] for an empty directory (it would list
    /// the whole bucket); [`DatalakeError::Storage`] when S3 refuses.
    pub async fn list_before(
        &self,
        bucket: &str,
        directory: &str,
        before: f64,
    ) -> Result<Vec<ListedObject>, DatalakeError> {
        let directory = directory.trim_matches('/');
        if directory.is_empty() {
            return Err(DatalakeError::config(
                "refusing to list a whole bucket as one table",
            ));
        }
        let mut pages = self
            .client
            .list_objects_v2()
            .bucket(bucket)
            .prefix(format!("{directory}/"))
            .into_paginator()
            .send();
        let mut found = Vec::new();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| sweep_error("ListObjectsV2", bucket, &e))?;
            for object in page.contents.unwrap_or_default() {
                let old = object
                    .last_modified
                    .is_some_and(|modified| modified.as_secs_f64() < before);
                if let (Some(key), true) = (object.key, old) {
                    let size = object.size.and_then(|s| u64::try_from(s).ok());
                    found.push(ListedObject {
                        key,
                        size: size.unwrap_or_default(),
                    });
                }
            }
        }
        Ok(found)
    }

    /// Deletes `keys`, up to [`DELETE_BATCH`] per request. Keys S3 throttles
    /// are sent again. Every batch is tried even when one has failures.
    ///
    /// # Errors
    ///
    /// [`DatalakeError::Storage`] when a request fails, or at the end with the
    /// number of keys that were not deleted and the first of them.
    pub async fn delete(&self, bucket: &str, keys: &[String]) -> Result<(), DatalakeError> {
        let mut failed: Vec<(String, String)> = Vec::new();
        for batch in keys.chunks(DELETE_BATCH) {
            let mut pending = batch.to_vec();
            for round in 0..ROUNDS {
                if round > 0 {
                    tokio::time::sleep(Duration::from_millis(200 << (round - 1))).await;
                }
                let mut throttled = Vec::new();
                for (key, code) in self.delete_batch(bucket, &pending).await? {
                    if is_transient(&code) {
                        throttled.push((key, code));
                    } else {
                        failed.push((key, code));
                    }
                }
                if round + 1 == ROUNDS {
                    failed.append(&mut throttled);
                }
                pending = throttled.into_iter().map(|(key, _)| key).collect();
                if pending.is_empty() {
                    break;
                }
            }
        }
        match failed.first() {
            None => Ok(()),
            Some((key, code)) => Err(DatalakeError::storage(
                "s3",
                format!(
                    "{} objects of {bucket} were not deleted (first: {key}, {code})",
                    failed.len()
                ),
            )),
        }
    }

    /// One request; returns the keys S3 did not delete, with its error code.
    async fn delete_batch(
        &self,
        bucket: &str,
        keys: &[String],
    ) -> Result<Vec<(String, String)>, DatalakeError> {
        let objects = keys
            .iter()
            .map(|key| ObjectIdentifier::builder().key(key).build())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| sweep_error("DeleteObjects", bucket, &e))?;
        let delete = Delete::builder()
            .set_objects(Some(objects))
            .quiet(true)
            .build()
            .map_err(|e| sweep_error("DeleteObjects", bucket, &e))?;
        let response = self
            .client
            .delete_objects()
            .bucket(bucket)
            .delete(delete)
            .send()
            .await
            .map_err(|e| sweep_error("DeleteObjects", bucket, &e))?;
        Ok(response
            .errors
            .unwrap_or_default()
            .into_iter()
            .map(|e| (e.key.unwrap_or_default(), e.code.unwrap_or_default()))
            .collect())
    }
}

/// Codes S3 reports for a key inside a successful `DeleteObjects` response
/// that are worth sending again.
fn is_transient(code: &str) -> bool {
    matches!(
        code,
        "SlowDown" | "InternalError" | "ServiceUnavailable" | "RequestTimeout"
    )
}

fn sweep_error(op: &str, bucket: &str, e: &dyn std::error::Error) -> DatalakeError {
    DatalakeError::storage(
        "s3",
        format!(
            "{op} {bucket} failed: {}",
            aws_sdk_s3::error::DisplayErrorContext(e)
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_empty_objects_with_a_directory_name_are_markers() {
        let object = |key: &str, size| ListedObject {
            key: key.into(),
            size,
        };
        assert!(object("t/metadata/", 0).is_directory_marker());
        assert!(!object("t/metadata/", 1).is_directory_marker());
        assert!(!object("t/data/empty.parquet", 0).is_directory_marker());
    }

    #[test]
    fn a_denied_key_is_not_sent_again() {
        assert!(is_transient("SlowDown"));
        assert!(!is_transient("AccessDenied"));
    }

    #[tokio::test]
    async fn a_whole_bucket_is_never_listed() {
        let sweep = S3Sweep::connect(
            S3Options {
                region: Some("us-east-1".into()),
                endpoint_url: Some("http://127.0.0.1:9".into()),
                ..S3Options::default()
            },
            None,
        )
        .await;
        for directory in ["", "/", "//"] {
            let refused = sweep.list_before("bucket", directory, 0.0).await;
            assert!(matches!(refused, Err(DatalakeError::Configuration { .. })));
        }
    }
}
