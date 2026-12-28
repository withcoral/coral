//! A provisioning mode that is no real protocol, for tests of the contract and
//! of core.
//!
//! Its mode name is `"test-directory"`. It rejects any extra settings beyond
//! core's fields, records the [`ProvisioningEnvironment`] and [`started`]
//! timestamp it received, exposes a live toggle for [`ProvisioningMode::is_enabled`],
//! and mounts `GET /test-directory/v1/status` on `[listeners.auth]` checking
//! `is_enabled()` (403 when disabled) and bearer credentials (401 when
//! unauthorized, 200 when authorized).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing::get;
use coral_db::UnixNanos;

use crate::{
    DirectoryLinkAttribute, ProvisioningCredentials, ProvisioningEnvironment, ProvisioningMode,
    ProvisioningModeFactory, ProvisioningModeName, ProvisioningSettings, ProvisioningSignInTarget,
    SettingError,
};

/// The mode name registered by [`TestProvisioningModeFactory`].
pub const TEST_MODE_NAME: ProvisioningModeName = match ProvisioningModeName::new("test-directory") {
    Ok(name) => name,
    Err(_) => panic!("valid test provisioning mode name"),
};

/// The HTTP route mounted by the test provisioning mode on `[listeners.auth]`.
pub const TEST_STATUS_PATH: &str = "/test-directory/v1/status";

/// Snapshot of the non-secret environment fields handed to
/// [`TestProvisioningModeFactory::build`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedEnvironment {
    /// `listeners.auth.public_url`.
    pub coral_url: String,
    /// Number of bearer tokens resolved from `token_env`.
    pub token_count: usize,
    /// Configured `link_by`, if any.
    pub link_by: Option<DirectoryLinkAttribute>,
    /// Configured `allow_owner_invitations`.
    pub allow_owner_invitations: bool,
}

#[derive(Default)]
struct SharedState {
    enabled: AtomicBool,
    started_calls: AtomicUsize,
    started_at: Mutex<Option<UnixNanos>>,
    environment: Mutex<Option<CapturedEnvironment>>,
    sign_in_target: Mutex<Option<ProvisioningSignInTarget>>,
}

/// Builds the test provisioning mode (`mode = "test-directory"`), letting tests
/// inspect startup hooks and toggle runtime enablement live.
#[derive(Clone)]
pub struct TestProvisioningModeFactory {
    name: ProvisioningModeName,
    state: Arc<SharedState>,
}

impl Default for TestProvisioningModeFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl TestProvisioningModeFactory {
    /// Creates a test factory named [`TEST_MODE_NAME`], initially enabled.
    #[must_use]
    pub fn new() -> Self {
        Self::named(TEST_MODE_NAME)
    }

    /// Creates a test factory under `name`, initially enabled.
    #[must_use]
    pub fn named(name: ProvisioningModeName) -> Self {
        Self {
            name,
            state: Arc::new(SharedState {
                enabled: AtomicBool::new(true),
                started_calls: AtomicUsize::new(0),
                started_at: Mutex::new(None),
                environment: Mutex::new(None),
                sign_in_target: Mutex::new(None),
            }),
        }
    }

    /// Sets what [`ProvisioningMode::is_enabled`] answers from now on.
    pub fn set_enabled(&self, enabled: bool) {
        self.state.enabled.store(enabled, Ordering::SeqCst);
    }

    /// The instant passed to [`ProvisioningMode::started`], if called.
    #[must_use]
    pub fn started_at(&self) -> Option<UnixNanos> {
        *self
            .state
            .started_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// How many times [`ProvisioningMode::started`] has been called.
    #[must_use]
    pub fn started_calls(&self) -> usize {
        self.state.started_calls.load(Ordering::SeqCst)
    }

    /// The non-secret environment snapshot passed to [`Self::build`], if called.
    #[must_use]
    pub fn captured_environment(&self) -> Option<CapturedEnvironment> {
        self.state
            .environment
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The sign-in target passed to [`Self::build`], or `None` if not yet
    /// built or built under Built-in Sign-in.
    #[must_use]
    pub fn captured_sign_in_target(&self) -> Option<ProvisioningSignInTarget> {
        self.state
            .sign_in_target
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl ProvisioningModeFactory for TestProvisioningModeFactory {
    fn name(&self) -> ProvisioningModeName {
        self.name
    }

    fn build(
        &self,
        settings: &ProvisioningSettings,
        environment: ProvisioningEnvironment,
    ) -> Result<Arc<dyn ProvisioningMode>, SettingError> {
        self.validate(settings)?;
        *self
            .state
            .environment
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(CapturedEnvironment {
            coral_url: environment.coral_url.to_string(),
            token_count: environment.credentials.len(),
            link_by: environment.link_by,
            allow_owner_invitations: environment.allow_owner_invitations,
        });
        *self
            .state
            .sign_in_target
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = environment.sign_in_target;
        Ok(Arc::new(TestProvisioningMode {
            credentials: environment.credentials,
            state: Arc::clone(&self.state),
        }))
    }
}

#[derive(Clone)]
struct TestProvisioningMode {
    credentials: ProvisioningCredentials,
    state: Arc<SharedState>,
}

impl ProvisioningMode for TestProvisioningMode {
    fn router(&self) -> Router {
        Router::new()
            .route(TEST_STATUS_PATH, get(status))
            .with_state(self.clone())
    }

    fn started(&self, now: UnixNanos) {
        self.state.started_calls.fetch_add(1, Ordering::SeqCst);
        *self
            .state
            .started_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(now);
    }

    fn is_enabled(&self) -> bool {
        self.state.enabled.load(Ordering::SeqCst)
    }
}

async fn status(State(mode): State<TestProvisioningMode>, headers: HeaderMap) -> StatusCode {
    if !mode.is_enabled() {
        return StatusCode::FORBIDDEN;
    }
    let mut auth_values = headers.get_all(header::AUTHORIZATION).iter();
    let presented = match (auth_values.next(), auth_values.next()) {
        (Some(value), None) => value.to_str().ok(),
        _ => None,
    };
    if !mode.credentials.admits(presented) {
        return StatusCode::UNAUTHORIZED;
    }
    StatusCode::OK
}
