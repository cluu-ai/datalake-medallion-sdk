use pyo3::prelude::*;
use pyo3_async_runtimes::tokio::get_runtime;

use crate::error::DatalakeError;
use crate::storage::{S3Options, S3Sweep, StaticCredentials};

/// Blocking S3 listing and deletion for `LakeMaintenance`. The GIL is released
/// while the requests run.
#[pyclass(name = "S3Sweep", module = "datalake_medallion_sdk._core", frozen)]
pub(crate) struct PyS3Sweep {
    inner: S3Sweep,
}

#[pymethods]
impl PyS3Sweep {
    #[new]
    #[pyo3(signature = (*, region=None, endpoint_url=None, force_path_style=None, profile=None,
                        access_key_id=None, secret_access_key=None, session_token=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        region: Option<String>,
        endpoint_url: Option<String>,
        force_path_style: Option<bool>,
        profile: Option<String>,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        session_token: Option<String>,
    ) -> PyResult<Self> {
        let credentials = match (access_key_id, secret_access_key) {
            (Some(access_key_id), Some(secret_access_key)) => Some(StaticCredentials {
                access_key_id,
                secret_access_key,
                session_token,
            }),
            (None, None) => None,
            _ => {
                return Err(DatalakeError::config(
                    "access_key_id and secret_access_key must be given together",
                )
                .into())
            }
        };
        let options = S3Options {
            region,
            endpoint_url,
            force_path_style,
            credentials,
        };
        let inner = py.detach(|| get_runtime().block_on(S3Sweep::connect(options, profile)));
        Ok(Self { inner })
    }

    /// `(key, size, is_directory_marker)` of every object below `directory`
    /// last modified before `before` (seconds since the epoch).
    fn list_before(
        &self,
        py: Python<'_>,
        bucket: &str,
        directory: &str,
        before: f64,
    ) -> PyResult<Vec<(String, u64, bool)>> {
        let found = py
            .detach(|| get_runtime().block_on(self.inner.list_before(bucket, directory, before)))?;
        Ok(found
            .into_iter()
            .map(|o| {
                let marker = o.is_directory_marker();
                (o.key, o.size, marker)
            })
            .collect())
    }

    /// Deletes `keys`, 1,000 per request.
    fn delete(&self, py: Python<'_>, bucket: &str, keys: Vec<String>) -> PyResult<()> {
        Ok(py.detach(|| get_runtime().block_on(self.inner.delete(bucket, &keys)))?)
    }

    #[allow(clippy::unused_self)]
    fn __repr__(&self) -> &'static str {
        "S3Sweep()"
    }
}
