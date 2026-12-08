use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use dbflux_core::auth::{AuthProviderCapabilities, UrlCallback};
use dbflux_core::{
    AuthEditSnapshot, AuthFormDef, AuthProfile, AuthSaveOutcome, AuthSession, AuthSessionState,
    CompositeValueResolver, DbError, DynAuthProvider, FetchOptionsError, FetchOptionsRequest,
    FetchOptionsResponse, ResolvedCredentials,
};

/// Wraps an auth provider so `login` fails at once instead of starting a flow.
///
/// The pipeline publishes `WaitingForLogin` and polls `login` in the same
/// step, so a provider whose `login` blocks the thread (an RPC provider)
/// would finish the login before anything could cancel it. Every other call
/// goes to the wrapped provider.
pub(super) struct NoLoginProvider {
    inner: Box<dyn DynAuthProvider>,
    refused: Arc<AtomicBool>,
}

impl NoLoginProvider {
    pub(super) fn boxed(
        inner: Box<dyn DynAuthProvider>,
        refused: Arc<AtomicBool>,
    ) -> Box<dyn DynAuthProvider> {
        Box::new(Self { inner, refused })
    }
}

#[async_trait]
impl DynAuthProvider for NoLoginProvider {
    fn provider_id(&self) -> &str {
        self.inner.provider_id()
    }

    fn display_name(&self) -> &str {
        self.inner.display_name()
    }

    fn form_def(&self) -> &AuthFormDef {
        self.inner.form_def()
    }

    fn capabilities(&self) -> &AuthProviderCapabilities {
        self.inner.capabilities()
    }

    async fn validate_session(&self, profile: &AuthProfile) -> Result<AuthSessionState, DbError> {
        self.inner.validate_session(profile).await
    }

    async fn login(
        &self,
        _profile: &AuthProfile,
        _url_callback: UrlCallback,
    ) -> Result<AuthSession, DbError> {
        self.refused.store(true, Ordering::SeqCst);
        Err(DbError::connection_failed(
            "The provider needs an interactive login, which a non-interactive run cannot start",
        ))
    }

    async fn resolve_credentials(
        &self,
        profile: &AuthProfile,
    ) -> Result<ResolvedCredentials, DbError> {
        self.inner.resolve_credentials(profile).await
    }

    fn register_value_providers(
        &self,
        profile: &AuthProfile,
        session: Option<&AuthSession>,
        resolver: &mut CompositeValueResolver,
    ) -> Result<(), DbError> {
        self.inner
            .register_value_providers(profile, session, resolver)
    }

    fn detect_importable_profiles(&self) -> Vec<dbflux_core::ImportableProfile> {
        self.inner.detect_importable_profiles()
    }

    fn reflect_profiles(&self) -> Vec<AuthProfile> {
        self.inner.reflect_profiles()
    }

    fn after_profile_saved(&self, profile: &AuthProfile) {
        self.inner.after_profile_saved(profile);
    }

    fn write_new_profile_to_config(&self, profile: &AuthProfile) -> Option<Result<(), String>> {
        self.inner.write_new_profile_to_config(profile)
    }

    fn abort_login(&self, profile: &AuthProfile) -> bool {
        self.inner.abort_login(profile)
    }

    async fn fetch_dynamic_options(
        &self,
        profile: &AuthProfile,
        request: FetchOptionsRequest,
    ) -> Result<FetchOptionsResponse, FetchOptionsError> {
        self.inner.fetch_dynamic_options(profile, request).await
    }

    fn open_edit_snapshot(&self, name: &str) -> AuthEditSnapshot {
        self.inner.open_edit_snapshot(name)
    }

    fn save_edit(
        &self,
        name: &str,
        fields: &HashMap<String, String>,
        snapshot: &AuthEditSnapshot,
    ) -> AuthSaveOutcome {
        self.inner.save_edit(name, fields, snapshot)
    }
}
