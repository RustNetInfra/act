//! Shared worker authentication with single-flight re-registration on 401.
//!
//! The scheduler persists only hashed worker tokens and can revoke or rotate
//! them. Worker operations therefore fetch the current token through one
//! shared [`WorkerAuth`]; when a request is rejected with 401, one caller
//! re-registers the same worker identity, while concurrent callers wait on
//! the refresh lock and reuse the new token.

use std::sync::Arc;

use act_protocol::{
    HeartbeatResponse, JobCompletion, JobLease, LogBatchResponse, RenewResponse,
    WorkerRegistration, WorkerRegistrationResponse,
};
use reqwest::StatusCode;
use thiserror::Error;
use tokio::sync::{Mutex, RwLock};

use crate::client::{SchedulerClient, WorkerClientError};

/// Outcome of attempting to recover from a rejected worker token.
#[derive(Debug, Error)]
pub(crate) enum WorkerAuthError {
    /// The scheduler revoked this worker identity; no retry is allowed.
    #[error("worker revoked: {0}")]
    Revoked(String),
    /// Re-registration failed transiently; the caller may retry later.
    #[error("worker re-registration failed: {0}")]
    Transient(String),
}

/// Errors returned by authenticated worker session operations.
#[derive(Debug, Error)]
pub(crate) enum WorkerSessionError {
    /// The scheduler revoked this worker identity.
    #[error("worker revoked: {0}")]
    Revoked(String),
    /// Scheduler transport, protocol, or rejection error.
    #[error(transparent)]
    Client(#[from] WorkerClientError),
}

struct WorkerAuthInner {
    client: SchedulerClient,
    enrollment_token: String,
    registration: WorkerRegistration,
    token: RwLock<String>,
    refresh: Mutex<()>,
}

/// Shared worker credential state.
#[derive(Clone)]
pub(crate) struct WorkerAuth {
    inner: Arc<WorkerAuthInner>,
}

impl WorkerAuth {
    /// Registers the worker using the enrollment token and returns shared auth
    /// state plus the initial registration response.
    pub(crate) async fn register(
        client: SchedulerClient,
        enrollment_token: String,
        registration: WorkerRegistration,
    ) -> Result<(Self, WorkerRegistrationResponse), WorkerClientError> {
        let registered = client.register(&enrollment_token, &registration).await?;
        let auth = Self {
            inner: Arc::new(WorkerAuthInner {
                client,
                enrollment_token,
                registration,
                token: RwLock::new(registered.worker_token.clone()),
                refresh: Mutex::new(()),
            }),
        };
        Ok((auth, registered))
    }

    /// Returns a clone of the currently active bearer token.
    pub(crate) async fn token(&self) -> String {
        self.inner.token.read().await.clone()
    }

    /// Re-registers once if the rejected token is still current.
    ///
    /// Concurrent callers serialized behind the refresh lock observe that the
    /// token has already changed and reuse it without registering again.
    pub(crate) async fn refresh_after_unauthorized(
        &self,
        rejected: &str,
    ) -> Result<String, WorkerAuthError> {
        let _guard = self.inner.refresh.lock().await;
        let current = self.inner.token.read().await.clone();
        if current != rejected {
            return Ok(current);
        }
        match self
            .inner
            .client
            .register(&self.inner.enrollment_token, &self.inner.registration)
            .await
        {
            Ok(registered) => {
                *self.inner.token.write().await = registered.worker_token.clone();
                Ok(registered.worker_token)
            }
            Err(WorkerClientError::Rejected { status, message })
                if status == StatusCode::FORBIDDEN
                    || status == StatusCode::UNAUTHORIZED
                    || message.to_ascii_lowercase().contains("revoked") =>
            {
                Err(WorkerAuthError::Revoked(message))
            }
            Err(error) => Err(WorkerAuthError::Transient(error.to_string())),
        }
    }
}

/// Scheduler client wrapper that authenticates requests and transparently
/// re-registers once after a 401 response.
#[derive(Clone)]
pub(crate) struct SessionClient {
    auth: WorkerAuth,
}

impl SessionClient {
    pub(crate) fn new(auth: WorkerAuth) -> Self {
        Self { auth }
    }

    async fn refreshed_token(&self, rejected: &str) -> Result<String, WorkerSessionError> {
        match self.auth.refresh_after_unauthorized(rejected).await {
            Ok(token) => Ok(token),
            Err(WorkerAuthError::Revoked(message)) => Err(WorkerSessionError::Revoked(message)),
            Err(WorkerAuthError::Transient(message)) => Err(WorkerSessionError::Client(
                WorkerClientError::Transport(message),
            )),
        }
    }

    fn is_unauthorized(error: &WorkerClientError) -> bool {
        matches!(
            error,
            WorkerClientError::Rejected { status, .. } if *status == StatusCode::UNAUTHORIZED
        )
    }

    pub(crate) async fn lease(
        &self,
        timeout_ms: u64,
    ) -> Result<Option<JobLease>, WorkerSessionError> {
        let client = self.auth.inner.client.clone();
        let token = self.auth.token().await;
        match client.lease(&token, timeout_ms).await {
            Ok(lease) => Ok(lease),
            Err(error) if Self::is_unauthorized(&error) => {
                let token = self.refreshed_token(&token).await?;
                client
                    .lease(&token, timeout_ms)
                    .await
                    .map_err(WorkerSessionError::Client)
            }
            Err(error) => Err(WorkerSessionError::Client(error)),
        }
    }

    pub(crate) async fn renew(&self, lease_id: &str) -> Result<RenewResponse, WorkerSessionError> {
        let client = self.auth.inner.client.clone();
        let token = self.auth.token().await;
        match client.renew(&token, lease_id).await {
            Ok(response) => Ok(response),
            Err(error) if Self::is_unauthorized(&error) => {
                let token = self.refreshed_token(&token).await?;
                client
                    .renew(&token, lease_id)
                    .await
                    .map_err(WorkerSessionError::Client)
            }
            Err(error) => Err(WorkerSessionError::Client(error)),
        }
    }

    pub(crate) async fn heartbeat(
        &self,
        worker_id: &str,
    ) -> Result<HeartbeatResponse, WorkerSessionError> {
        let client = self.auth.inner.client.clone();
        let token = self.auth.token().await;
        match client.heartbeat(&token, worker_id).await {
            Ok(response) => Ok(response),
            Err(error) if Self::is_unauthorized(&error) => {
                let token = self.refreshed_token(&token).await?;
                client
                    .heartbeat(&token, worker_id)
                    .await
                    .map_err(WorkerSessionError::Client)
            }
            Err(error) => Err(WorkerSessionError::Client(error)),
        }
    }

    pub(crate) async fn send_logs(
        &self,
        lease_id: &str,
        records: Vec<act_protocol::LogRecord>,
    ) -> Result<LogBatchResponse, WorkerSessionError> {
        let client = self.auth.inner.client.clone();
        let token = self.auth.token().await;
        match client.send_logs(&token, lease_id, records.clone()).await {
            Ok(response) => Ok(response),
            Err(error) if Self::is_unauthorized(&error) => {
                let token = self.refreshed_token(&token).await?;
                client
                    .send_logs(&token, lease_id, records)
                    .await
                    .map_err(WorkerSessionError::Client)
            }
            Err(error) => Err(WorkerSessionError::Client(error)),
        }
    }

    pub(crate) async fn complete(
        &self,
        lease_id: &str,
        completion: &JobCompletion,
    ) -> Result<(), WorkerSessionError> {
        let client = self.auth.inner.client.clone();
        let token = self.auth.token().await;
        match client.complete(&token, lease_id, completion).await {
            Ok(()) => Ok(()),
            Err(error) if Self::is_unauthorized(&error) => {
                let token = self.refreshed_token(&token).await?;
                client
                    .complete(&token, lease_id, completion)
                    .await
                    .map_err(WorkerSessionError::Client)
            }
            Err(error) => Err(WorkerSessionError::Client(error)),
        }
    }
}
