//! Sign-in state sealed into the browser instead of kept on the server.
//!
//! Coral stores nothing for a sign-in until the person has signed in at the
//! identity provider. What a later step needs travels with the browser, sealed
//! with AES-256-GCM under a key every Coral process derives from the session
//! signing key. Any process can open what another one sealed, and an anonymous
//! request costs the server no storage.
//!
//! The associated data binds each sealed value to what it belongs to: a
//! pending approval and a pending Workspace choice to the browser's approval
//! cookie, and a sign-in session to the sign-in's value. A value moved to another browser or sign-in does not open.
//! The PKCE verifier and the nonce Coral sends to the identity provider are
//! derived from the OIDC `state`, so they are never carried at all.
//!
//! Rotating the session signing key changes these keys too, so sign-ins in
//! progress at that moment must start again.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::rand::{SecureRandom as _, SystemRandom};
use ring::{aead, hkdf, hmac};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use coral_auth::authorization_codes::AuthorizationGrant;
use coral_db::UnixNanos;
use coral_sign_in::{PersonIdentifier, ProvenPerson};
use coral_workspace::{UserId, WorkspaceId};

const ENVELOPE_VERSION: u8 = 1;
const SIGN_IN_SESSION_AAD: &[u8] = b"coral-oauth-sign-in-session-v1\0";
const PENDING_APPROVAL_AAD: &[u8] = b"coral-oauth-pending-approval-v1\0";
const WORKSPACE_CHOICE_AAD: &[u8] = b"coral-oauth-workspace-choice-v1\0";
const FIRST_OWNER_CLAIM_AAD: &[u8] = b"coral-first-owner-claim-v1\0";
const PASSWORD_CHANGE_TICKET_AAD: &[u8] = b"coral-oauth-password-change-ticket-v1\0";
const PENDING_PASSWORD_CHANGE_AAD: &[u8] = b"coral-oauth-pending-password-change-v1\0";
const PASSWORD_JOIN_AAD: &[u8] = b"coral-oauth-password-join-v1\0";
const CREDENTIAL_LINK_AAD: &[u8] = b"coral-credential-link-v1\0";

/// Keys derived from the session signing key for sealing sign-in state.
pub(crate) struct HandshakeKeys {
    seal: aead::LessSafeKey,
    pkce: hmac::Key,
    nonce: hmac::Key,
}

impl fmt::Debug for HandshakeKeys {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("HandshakeKeys(<redacted>)")
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(crate) enum SealError {
    #[error("sign-in state could not be sealed")]
    Seal,
    #[error("sign-in state exceeds what can be sealed")]
    TooLarge,
}

impl HandshakeKeys {
    /// Derives independent keys for sealing, PKCE and nonces from the
    /// session signing key, so every process holding that key derives the
    /// same ones.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::Seal`] if HKDF refuses an expansion, which it does
    /// only for output lengths these key types never request.
    pub(crate) fn derive(signing_key: &[u8]) -> Result<Self, SealError> {
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, &[]).extract(signing_key);
        let seal = prk
            .expand(&[b"coral-oauth-handshake-v1/seal"], &aead::AES_256_GCM)
            .map(aead::UnboundKey::from)
            .map_err(|_unspecified| SealError::Seal)?;
        let pkce = prk
            .expand(&[b"coral-oauth-handshake-v1/pkce"], hmac::HMAC_SHA256)
            .map(hmac::Key::from)
            .map_err(|_unspecified| SealError::Seal)?;
        let nonce = prk
            .expand(&[b"coral-oauth-handshake-v1/nonce"], hmac::HMAC_SHA256)
            .map(hmac::Key::from)
            .map_err(|_unspecified| SealError::Seal)?;
        Ok(Self {
            seal: aead::LessSafeKey::new(seal),
            pkce,
            nonce,
        })
    }

    /// The PKCE verifier Coral presents for the sign-in named by `oidc_state`.
    pub(crate) fn pkce_verifier(&self, oidc_state: &str) -> Zeroizing<String> {
        Zeroizing::new(URL_SAFE_NO_PAD.encode(hmac::sign(&self.pkce, oidc_state.as_bytes())))
    }

    /// The ID token nonce Coral expects for the sign-in named by `oidc_state`.
    pub(crate) fn nonce(&self, oidc_state: &str) -> String {
        URL_SAFE_NO_PAD.encode(hmac::sign(&self.nonce, oidc_state.as_bytes()))
    }

    /// Seals `plaintext` as `version ‖ nonce ‖ ciphertext ‖ tag`, base64url.
    fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<String, SealError> {
        let mut nonce = [0_u8; aead::NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_unspecified| SealError::Seal)?;
        let mut ciphertext = Zeroizing::new(plaintext.to_vec());
        self.seal
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(aad),
                &mut *ciphertext,
            )
            .map_err(|_unspecified| SealError::Seal)?;
        let mut envelope = Vec::with_capacity(1 + nonce.len() + ciphertext.len());
        envelope.push(ENVELOPE_VERSION);
        envelope.extend_from_slice(&nonce);
        envelope.extend_from_slice(&ciphertext);
        Ok(URL_SAFE_NO_PAD.encode(envelope))
    }

    /// Opens what [`Self::seal`] produced under the same `aad`.
    fn open(&self, aad: &[u8], sealed: &[u8]) -> Option<Zeroizing<Vec<u8>>> {
        let envelope = URL_SAFE_NO_PAD.decode(sealed).ok()?;
        let (&version, rest) = envelope.split_first()?;
        if version != ENVELOPE_VERSION {
            return None;
        }
        let (nonce, ciphertext) = rest.split_at_checked(aead::NONCE_LEN)?;
        let nonce = aead::Nonce::try_assume_unique_for_key(nonce).ok()?;
        let mut buffer = Zeroizing::new(ciphertext.to_vec());
        let plaintext = self
            .seal
            .open_in_place(nonce, aead::Aad::from(aad), &mut buffer)
            .ok()?;
        Some(Zeroizing::new(plaintext.to_vec()))
    }
}

/// What a client's authorization request asked for. It travels unchanged
/// from `/oauth/authorize` to the code issued for it, inside whichever value
/// is sealed at each step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClientRequest {
    pub(crate) client_id: String,
    pub(crate) redirect_uri: String,
    pub(crate) client_state: Option<String>,
    pub(crate) code_challenge: String,
    pub(crate) resource: String,
    /// Whether the client's validated registration declared the
    /// `refresh_token` grant.
    pub(crate) refresh_eligible: bool,
}

impl ClientRequest {
    /// What the code issued for this request to `user_id` grants.
    /// `workspace` is the Workspace picked at the Organization MCP Endpoint.
    pub(crate) fn grant(
        &self,
        user_id: &UserId,
        workspace: Option<WorkspaceId>,
    ) -> AuthorizationGrant {
        AuthorizationGrant {
            user_id: user_id.to_string(),
            client_id: self.client_id.clone(),
            redirect_uri: self.redirect_uri.clone(),
            code_challenge: self.code_challenge.clone(),
            resource: self.resource.clone(),
            workspace_id: workspace,
            refresh_eligible: self.refresh_eligible,
        }
    }

    fn put(&self, frame: &mut Frame) -> Result<(), SealError> {
        frame.put_str(&self.client_id)?;
        frame.put_str(&self.redirect_uri)?;
        frame.put_optional_str(self.client_state.as_deref())?;
        frame.put_str(&self.code_challenge)?;
        frame.put_str(&self.resource)?;
        frame.put_u64(u64::from(self.refresh_eligible));
        Ok(())
    }

    fn read(reader: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            client_id: reader.str()?,
            redirect_uri: reader.str()?,
            client_state: reader.optional_str().ok()?,
            code_challenge: reader.str()?,
            resource: reader.str()?,
            refresh_eligible: match reader.u64()? {
                0 => false,
                1 => true,
                _ => return None,
            },
        })
    }
}

/// What core needs to finish a sign-in, sealed into its cookie for the
/// sign-in's value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SignInSession {
    pub(crate) request: ClientRequest,
    /// The client's self-asserted name, carried for a sign-in mode's page or
    /// the Workspace picker of an Organization MCP Endpoint sign-in. Omitted
    /// for Coral's own web login.
    pub(crate) client_name: Option<String>,
}

impl SignInSession {
    /// Seals this session for the sign-in named by `sign_in`, to be opened
    /// before `expires_at_unix_secs`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when a field is too long to frame or randomness
    /// is unavailable.
    pub(crate) fn seal(
        &self,
        keys: &HandshakeKeys,
        sign_in: &str,
        expires_at_unix_secs: u64,
    ) -> Result<String, SealError> {
        let aad = aad(SIGN_IN_SESSION_AAD, sign_in.as_bytes());
        keys.seal(&aad, &self.frame(expires_at_unix_secs)?.0)
    }

    /// The length of what [`Self::seal`] returns for this session.
    ///
    /// # Errors
    ///
    /// Returns [`SealError::TooLarge`] when a field is too long to frame.
    pub(crate) fn sealed_len(&self) -> Result<usize, SealError> {
        let envelope = 1 + aead::NONCE_LEN + self.frame(0)?.0.len() + aead::AES_256_GCM.tag_len();
        Ok((4 * envelope).div_ceil(3))
    }

    fn frame(&self, expires_at_unix_secs: u64) -> Result<Frame, SealError> {
        Frame::sealing(expires_at_unix_secs, |frame| {
            self.request.put(frame)?;
            frame.put_optional_str(self.client_name.as_deref())
        })
    }

    /// Opens the session sealed for `sign_in`, if it is intact, belongs to
    /// that sign-in, and has not expired at `now_unix_secs`.
    pub(crate) fn open(
        keys: &HandshakeKeys,
        sign_in: &str,
        sealed: &[u8],
        now_unix_secs: u64,
    ) -> Option<Self> {
        let aad = aad(SIGN_IN_SESSION_AAD, sign_in.as_bytes());
        open(keys, &aad, sealed, now_unix_secs, |reader| {
            Some(Self {
                request: ClientRequest::read(reader)?,
                client_name: reader.optional_str().ok()?,
            })
        })
    }
}

/// An authorization awaiting the person's decision, sealed into the consent form.
///
/// Nothing is stored while the page waits, so rendering consent for an
/// anonymous request costs the server no storage. The seal is bound to the
/// browser's approval cookie, so only the browser shown the page can submit it.
/// Submitting the same page twice starts the provider sign-in twice in that
/// browser, which grants nothing the first submission did not.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingApproval {
    pub(crate) request: ClientRequest,
    pub(crate) client_name: String,
}

impl PendingApproval {
    /// Seals this approval for the browser holding `browser_binding`, to be
    /// submitted before `expires_at_unix_secs`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when a field is too long to frame or randomness
    /// is unavailable.
    pub(crate) fn seal(
        &self,
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        expires_at_unix_secs: u64,
    ) -> Result<String, SealError> {
        let frame = Frame::sealing(expires_at_unix_secs, |frame| {
            self.request.put(frame)?;
            frame.put_str(&self.client_name)
        })?;
        keys.seal(&aad(PENDING_APPROVAL_AAD, browser_binding), &frame.0)
    }

    /// Opens the approval sealed for `browser_binding`, if it is intact,
    /// belongs to that browser, and has not expired at `now_unix_secs`.
    pub(crate) fn open(
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        sealed: &[u8],
        now_unix_secs: u64,
    ) -> Option<Self> {
        let aad = aad(PENDING_APPROVAL_AAD, browser_binding);
        open(keys, &aad, sealed, now_unix_secs, |reader| {
            Some(Self {
                request: ClientRequest::read(reader)?,
                client_name: reader.str()?,
            })
        })
    }

    /// The sign-in this approval starts once the person allows it. Non-web
    /// clients keep their name so a sign-in mode's page or the Workspace
    /// picker can name them; Coral's web login omits it.
    pub(crate) fn into_sign_in(self, keep_client_name: bool) -> SignInSession {
        SignInSession {
            request: self.request,
            client_name: keep_client_name.then_some(self.client_name),
        }
    }
}

/// A finished sign-in at the Organization MCP Endpoint awaiting its User's
/// Workspace choice, sealed into the picker form.
///
/// The seal is bound to the browser's approval cookie, so only the browser
/// that signed in can submit it. It keeps the sign-in's value, so the
/// one-code-per-sign-in guard still holds when the choice issues the code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingWorkspaceChoice {
    pub(crate) user_id: UserId,
    pub(crate) sign_in: String,
    pub(crate) request: ClientRequest,
}

impl PendingWorkspaceChoice {
    /// Seals this choice for the browser holding `browser_binding`, to be
    /// submitted before `expires_at_unix_secs`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when a field is too long to frame or randomness
    /// is unavailable.
    pub(crate) fn seal(
        &self,
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        expires_at_unix_secs: u64,
    ) -> Result<String, SealError> {
        let frame = Frame::sealing(expires_at_unix_secs, |frame| {
            frame.put_str(self.user_id.as_str())?;
            frame.put_str(&self.sign_in)?;
            self.request.put(frame)
        })?;
        keys.seal(&aad(WORKSPACE_CHOICE_AAD, browser_binding), &frame.0)
    }

    /// Opens the choice sealed for `browser_binding`, if it is intact,
    /// belongs to that browser, and has not expired at `now_unix_secs`.
    pub(crate) fn open(
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        sealed: &[u8],
        now_unix_secs: u64,
    ) -> Option<Self> {
        let aad = aad(WORKSPACE_CHOICE_AAD, browser_binding);
        open(keys, &aad, sealed, now_unix_secs, |reader| {
            Some(Self {
                user_id: UserId::parse(&reader.str()?).ok()?,
                sign_in: reader.str()?,
                request: ClientRequest::read(reader)?,
            })
        })
    }
}

/// A first-owner claim form awaiting submission, sealed into the form.
///
/// The seal is bound to the browser's approval cookie so only the browser shown
/// the claim page can submit it, and carries this Coral Instance's claim value
/// so the submission checks it against the running instance.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PendingFirstOwnerClaim {
    pub(crate) claim_value: Zeroizing<String>,
}

impl fmt::Debug for PendingFirstOwnerClaim {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PendingFirstOwnerClaim(<redacted>)")
    }
}

impl PendingFirstOwnerClaim {
    /// Seals this claim for the browser holding `browser_binding`, to be
    /// submitted before `expires_at_unix_secs`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when the value is too long to frame or randomness
    /// is unavailable.
    pub(crate) fn seal(
        &self,
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        expires_at_unix_secs: u64,
    ) -> Result<String, SealError> {
        let frame = Frame::sealing(expires_at_unix_secs, |frame| {
            frame.put_str(self.claim_value.as_str())
        })?;
        keys.seal(&aad(FIRST_OWNER_CLAIM_AAD, browser_binding), &frame.0)
    }

    /// Opens the claim sealed for `browser_binding`, if it is intact, belongs
    /// to that browser, and has not expired at `now_unix_secs`.
    pub(crate) fn open(
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        sealed: &[u8],
        now_unix_secs: u64,
    ) -> Option<Self> {
        let aad = aad(FIRST_OWNER_CLAIM_AAD, browser_binding);
        open(keys, &aad, sealed, now_unix_secs, |reader| {
            Some(Self {
                claim_value: Zeroizing::new(reader.str()?),
            })
        })
    }
}

/// A short-lived password-change ticket issued to Reef for one Web Session,
/// carried in `/change-password?ticket=...`.
///
/// Only the SHA-256 digest of the Web Session handle and the SHA-256
/// fingerprint of the User's current Sign-in Credential hash are sealed inside
/// it, never the raw session handle or password hash.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PasswordChangeTicket {
    pub(crate) binding: coral_auth::user_tokens::WebSessionPasswordTicket,
    pub(crate) expires_at: coral_db::UnixNanos,
}

impl fmt::Debug for PasswordChangeTicket {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PasswordChangeTicket(<redacted>)")
    }
}

impl PasswordChangeTicket {
    /// Seals this ticket for `/change-password?ticket=...`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when a field is too long to frame or randomness
    /// is unavailable.
    pub(crate) fn seal(&self, keys: &HandshakeKeys) -> Result<String, SealError> {
        let frame = seal_password_change_frame(&self.binding, self.expires_at)?;
        keys.seal(&aad(PASSWORD_CHANGE_TICKET_AAD, b""), &frame.0)
    }

    /// Opens a ticket from `/change-password?ticket=...`, if it is intact and
    /// `now < expires_at`.
    pub(crate) fn open(
        keys: &HandshakeKeys,
        sealed: &[u8],
        now: coral_db::UnixNanos,
    ) -> Option<Self> {
        let aad = aad(PASSWORD_CHANGE_TICKET_AAD, b"");
        let (binding, expires_at) = open_password_change_frame(keys, &aad, sealed)?;
        (now < expires_at).then_some(Self {
            binding,
            expires_at,
        })
    }
}

/// A password-change form ticket bound to the browser's approval cookie,
/// preserving the original [`PasswordChangeTicket`]'s deadline so re-rendering
/// on validation errors never extends the ticket's short life.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PendingPasswordChange {
    pub(crate) binding: coral_auth::user_tokens::WebSessionPasswordTicket,
    pub(crate) expires_at: coral_db::UnixNanos,
}

/// What opening a browser-bound [`PendingPasswordChange`] found when the
/// ciphertext was authentic for that browser.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum OpenedPendingPasswordChange {
    /// Intact and `now < expires_at`.
    Live(PendingPasswordChange),
    /// Intact for that browser, and `now >= expires_at`.
    Expired,
}

impl fmt::Debug for PendingPasswordChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PendingPasswordChange(<redacted>)")
    }
}

impl PendingPasswordChange {
    /// Seals this form ticket for the browser holding `browser_binding`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when a field is too long to frame or randomness
    /// is unavailable.
    pub(crate) fn seal(
        &self,
        keys: &HandshakeKeys,
        browser_binding: &[u8],
    ) -> Result<String, SealError> {
        let frame = seal_password_change_frame(&self.binding, self.expires_at)?;
        keys.seal(&aad(PENDING_PASSWORD_CHANGE_AAD, browser_binding), &frame.0)
    }

    /// Opens a form ticket sealed for `browser_binding`, distinguishing an
    /// authentic expired ticket from a tampered or cross-browser ciphertext.
    pub(crate) fn open(
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        sealed: &[u8],
        now: coral_db::UnixNanos,
    ) -> Option<OpenedPendingPasswordChange> {
        let aad = aad(PENDING_PASSWORD_CHANGE_AAD, browser_binding);
        let (binding, expires_at) = open_password_change_frame(keys, &aad, sealed)?;
        if now < expires_at {
            Some(OpenedPendingPasswordChange::Live(Self {
                binding,
                expires_at,
            }))
        } else {
            Some(OpenedPendingPasswordChange::Expired)
        }
    }
}

fn seal_password_change_frame(
    binding: &coral_auth::user_tokens::WebSessionPasswordTicket,
    expires_at: coral_db::UnixNanos,
) -> Result<Frame, SealError> {
    let nanos = u64::try_from(expires_at.get()).map_err(|_negative| SealError::Seal)?;
    let ceil_secs = (nanos / 1_000_000_000).saturating_add(u64::from(nanos % 1_000_000_000 != 0));
    Frame::sealing(ceil_secs, |frame| {
        frame.put_str(binding.session_digest())?;
        frame.put_bytes(binding.credential_fingerprint());
        frame.put_u64(nanos);
        Ok(())
    })
}

fn open_password_change_frame(
    keys: &HandshakeKeys,
    aad: &[u8],
    sealed: &[u8],
) -> Option<(
    coral_auth::user_tokens::WebSessionPasswordTicket,
    coral_db::UnixNanos,
)> {
    let plaintext = keys.open(aad, sealed)?;
    let mut reader = Reader(plaintext.as_slice());
    let session_digest = reader.str()?;
    let fingerprint: [u8; 32] = reader.take(32)?.try_into().ok()?;
    let expires_at_nanos = i64::try_from(reader.u64()?).ok()?;
    let _expires_at_secs = reader.u64()?;
    if !reader.0.is_empty() {
        return None;
    }
    let binding = coral_auth::user_tokens::WebSessionPasswordTicket::try_from_parts(
        session_digest,
        fingerprint,
    )?;
    Some((binding, coral_db::UnixNanos::new(expires_at_nanos)))
}

/// An identity-provider sign-in awaiting the person's password join or
/// new-User choice, sealed into the join form.
///
/// The seal is bound to the browser's approval cookie, so only the browser
/// that finished the identity-provider step can submit it, and keeps the
/// sign-in's value so at most one authorization code can be issued.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PendingPasswordJoin {
    pub(crate) sign_in: String,
    pub(crate) session: SignInSession,
    pub(crate) person: ProvenPerson,
}

impl fmt::Debug for PendingPasswordJoin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingPasswordJoin")
            .field("sign_in", &"<redacted>")
            .field("session", &self.session)
            .field("person", &self.person)
            .finish()
    }
}

impl PendingPasswordJoin {
    /// Seals this join state for the browser holding `browser_binding`, to be
    /// submitted before `expires_at_unix_secs`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when the proven person is not from an identity
    /// provider, a field is too long to frame, or randomness is unavailable.
    pub(crate) fn seal(
        &self,
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        expires_at_unix_secs: u64,
    ) -> Result<String, SealError> {
        let frame = Frame::sealing(expires_at_unix_secs, |frame| {
            frame.put_str(&self.sign_in)?;
            self.session.request.put(frame)?;
            frame.put_optional_str(self.session.client_name.as_deref())?;
            put_proven_person(frame, &self.person)
        })?;
        keys.seal(&aad(PASSWORD_JOIN_AAD, browser_binding), &frame.0)
    }

    /// Opens the join state sealed for `browser_binding`, if it is intact,
    /// belongs to that browser, and has not expired at `now_unix_secs`.
    pub(crate) fn open(
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        sealed: &[u8],
        now_unix_secs: u64,
    ) -> Option<Self> {
        let aad = aad(PASSWORD_JOIN_AAD, browser_binding);
        open(keys, &aad, sealed, now_unix_secs, |reader| {
            let sign_in = reader.str()?;
            let request = ClientRequest::read(reader)?;
            let client_name = reader.optional_str().ok()?;
            let person = read_proven_person(reader)?;
            Some(Self {
                sign_in,
                session: SignInSession {
                    request,
                    client_name,
                },
                person,
            })
        })
    }
}

fn put_proven_person(frame: &mut Frame, person: &ProvenPerson) -> Result<(), SealError> {
    match person.identifier() {
        PersonIdentifier::Subject { issuer, subject } => {
            frame.0.push(0);
            frame.put_str(issuer)?;
            frame.put_str(subject)?;
        }
        PersonIdentifier::NameId(value) => {
            frame.0.push(1);
            frame.put_str(value)?;
        }
        PersonIdentifier::UserId(_) => return Err(SealError::Seal),
    }
    frame.put_optional_str(person.display_name())?;
    frame.put_optional_str(person.name())?;
    frame.put_optional_str(person.email())?;
    frame.0.push(match person.email_verified() {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    });
    frame.put_optional_str(person.hosted_domain())?;
    match person.observed_at() {
        None => frame.0.push(0),
        Some(observed_at) => {
            frame.0.push(1);
            frame.0.extend_from_slice(&observed_at.get().to_be_bytes());
        }
    }
    Ok(())
}

fn read_proven_person(reader: &mut Reader<'_>) -> Option<ProvenPerson> {
    let person = match reader.take(1)? {
        [0] => ProvenPerson::subject(reader.str()?, reader.str()?),
        [1] => ProvenPerson::name_id(reader.str()?),
        _ => return None,
    };
    let display_name = reader.optional_str().ok()?;
    let name = reader.optional_str().ok()?;
    let email = reader.optional_str().ok()?;
    let email_verified = match reader.take(1)? {
        [0] => None,
        [1] => Some(false),
        [2] => Some(true),
        _ => return None,
    };
    let hosted_domain = reader.optional_str().ok()?;
    let observed_at = match reader.take(1)? {
        [0] => None,
        [1] => Some(UnixNanos::new(i64::from_be_bytes(
            reader.take(8)?.try_into().ok()?,
        ))),
        _ => return None,
    };
    let person = person.with_display_name(display_name).with_profile(
        name,
        email,
        email_verified,
        hosted_domain,
    );
    Some(match observed_at {
        Some(observed_at) => person.with_observed_at(observed_at),
        None => person,
    })
}

/// A Credential Link awaiting the person's name and password, sealed into
/// the form and bound to the browser's approval cookie.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct PendingCredentialLink {
    link_value: Zeroizing<String>,
}

impl fmt::Debug for PendingCredentialLink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PendingCredentialLink(<redacted>)")
    }
}

impl PendingCredentialLink {
    pub(crate) const fn new(link_value: Zeroizing<String>) -> Self {
        Self { link_value }
    }

    pub(crate) fn link_value(&self) -> &str {
        &self.link_value
    }

    /// Seals this link for the browser holding `browser_binding`, to be
    /// submitted before `expires_at_unix_secs`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] when the value is too long to frame or randomness
    /// is unavailable.
    pub(crate) fn seal(
        &self,
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        expires_at_unix_secs: u64,
    ) -> Result<String, SealError> {
        let frame = Frame::sealing(expires_at_unix_secs, |frame| {
            frame.put_str(&self.link_value)
        })?;
        keys.seal(&aad(CREDENTIAL_LINK_AAD, browser_binding), &frame.0)
    }

    /// Opens the link sealed for `browser_binding`, if it is intact, belongs to
    /// that browser, and has not expired at `now_unix_secs`.
    pub(crate) fn open(
        keys: &HandshakeKeys,
        browser_binding: &[u8],
        sealed: &[u8],
        now_unix_secs: u64,
    ) -> Option<Self> {
        let aad = aad(CREDENTIAL_LINK_AAD, browser_binding);
        open(keys, &aad, sealed, now_unix_secs, |reader| {
            Some(Self {
                link_value: Zeroizing::new(reader.str()?),
            })
        })
    }
}

/// Binds a seal to `purpose` and to what it belongs to: a sign-in's value or
/// a browser binding.
fn aad(purpose: &[u8], binding: &[u8]) -> Vec<u8> {
    let mut aad = purpose.to_vec();
    aad.extend_from_slice(&Sha256::digest(binding));
    aad
}

/// Opens a value `read` decodes from a frame sealed under `aad`, if it is
/// intact, nothing follows it, and it has not expired at `now_unix_secs`.
fn open<T>(
    keys: &HandshakeKeys,
    aad: &[u8],
    sealed: &[u8],
    now_unix_secs: u64,
    read: impl FnOnce(&mut Reader<'_>) -> Option<T>,
) -> Option<T> {
    let plaintext = keys.open(aad, sealed)?;
    let mut reader = Reader(plaintext.as_slice());
    let value = read(&mut reader)?;
    let expires_at = reader.u64()?;
    (reader.0.is_empty() && now_unix_secs < expires_at).then_some(value)
}

/// Length-prefixed fields. Unlike a text encoding, framing never expands what
/// an app sent, so the byte budget an app is held to is what it gets sealed.
#[derive(Default)]
struct Frame(Zeroizing<Vec<u8>>);

impl Frame {
    /// The fields `put` writes, then the expiry [`open`] checks.
    fn sealing(
        expires_at_unix_secs: u64,
        put: impl FnOnce(&mut Self) -> Result<(), SealError>,
    ) -> Result<Self, SealError> {
        let mut frame = Self::default();
        put(&mut frame)?;
        frame.put_u64(expires_at_unix_secs);
        Ok(frame)
    }

    fn put_str(&mut self, value: &str) -> Result<(), SealError> {
        let length = u16::try_from(value.len()).map_err(|_overflow| SealError::TooLarge)?;
        self.0.extend_from_slice(&length.to_be_bytes());
        self.0.extend_from_slice(value.as_bytes());
        Ok(())
    }

    fn put_optional_str(&mut self, value: Option<&str>) -> Result<(), SealError> {
        self.0.push(u8::from(value.is_some()));
        value.map_or(Ok(()), |value| self.put_str(value))
    }

    fn put_u64(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_be_bytes());
    }

    fn put_bytes(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
}

struct Reader<'a>(&'a [u8]);

/// A sealed value whose frame does not decode.
struct Malformed;

impl Reader<'_> {
    fn take(&mut self, length: usize) -> Option<&[u8]> {
        let (taken, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(taken)
    }

    fn str(&mut self) -> Option<String> {
        let length = u16::from_be_bytes(self.take(2)?.try_into().ok()?);
        String::from_utf8(self.take(usize::from(length))?.to_vec()).ok()
    }

    fn optional_str(&mut self) -> Result<Option<String>, Malformed> {
        match self.take(1).ok_or(Malformed)? {
            [0] => Ok(None),
            [1] => self.str().map(Some).ok_or(Malformed),
            _ => Err(Malformed),
        }
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATE: &str = "oidc-state";
    const NOW: u64 = 1_800_000_000;

    fn keys() -> HandshakeKeys {
        HandshakeKeys::derive(b"session signing key").expect("keys")
    }

    fn request(resource: &str) -> ClientRequest {
        ClientRequest {
            client_id: "dcr_0123456789abcdef0123456789abcdef".into(),
            redirect_uri: "http://127.0.0.1:54213/callback".into(),
            client_state: Some("client-state".into()),
            code_challenge: "client-challenge".into(),
            resource: resource.into(),
            refresh_eligible: true,
        }
    }

    fn session() -> SignInSession {
        SignInSession {
            request: request("https://mcp.example.test/workspaces/w/mcp"),
            client_name: None,
        }
    }

    #[test]
    fn a_sealed_session_opens_in_any_process_holding_the_same_signing_key() {
        let sealed = session().seal(&keys(), STATE, NOW + 300).expect("sealed");
        let other_process = keys();
        assert_eq!(
            SignInSession::open(&other_process, STATE, sealed.as_bytes(), NOW),
            Some(session())
        );
        let without_state = SignInSession {
            request: ClientRequest {
                client_state: None,
                ..session().request
            },
            client_name: Some("Client".into()),
        };
        let sealed = without_state
            .seal(&keys(), STATE, NOW + 300)
            .expect("sealed");
        assert_eq!(
            SignInSession::open(&keys(), STATE, sealed.as_bytes(), NOW),
            Some(without_state)
        );
    }

    #[test]
    fn sealed_len_is_the_length_seal_produces() {
        for client_state in [
            None,
            Some("s"),
            Some("st"),
            Some("sta"),
            Some("a longer client state"),
        ] {
            let session = SignInSession {
                request: ClientRequest {
                    client_state: client_state.map(str::to_owned),
                    ..session().request
                },
                ..session()
            };
            let sealed = session.seal(&keys(), STATE, NOW).expect("sealed");
            assert_eq!(session.sealed_len(), Ok(sealed.len()), "{client_state:?}");
        }
    }

    #[test]
    fn a_session_opens_only_for_its_sign_in_key_and_lifetime_and_intact() {
        let sealed = session().seal(&keys(), STATE, NOW + 300).expect("sealed");
        let mut altered = sealed.clone().into_bytes();
        let middle = altered.len() / 2;
        if let Some(byte) = altered.get_mut(middle) {
            *byte = if *byte == b'A' { b'B' } else { b'A' };
        }
        let rotated = HandshakeKeys::derive(b"rotated signing key").expect("keys");
        for (case, keys, state, sealed, now) in [
            (
                "another sign-in",
                keys(),
                "other-state",
                sealed.as_bytes().to_vec(),
                NOW,
            ),
            (
                "a rotated key",
                rotated,
                STATE,
                sealed.as_bytes().to_vec(),
                NOW,
            ),
            (
                "at expiry",
                keys(),
                STATE,
                sealed.as_bytes().to_vec(),
                NOW + 300,
            ),
            ("altered", keys(), STATE, altered, NOW),
            ("not base64url", keys(), STATE, b"!!".to_vec(), NOW),
            ("empty", keys(), STATE, Vec::new(), NOW),
        ] {
            assert_eq!(
                SignInSession::open(&keys, state, &sealed, now),
                None,
                "{case}"
            );
        }
    }

    fn approval() -> PendingApproval {
        PendingApproval {
            request: ClientRequest {
                client_state: None,
                ..request("https://mcp.example.test/workspaces/w/mcp")
            },
            client_name: "Client <b>".into(),
        }
    }

    #[test]
    fn an_approval_opens_only_in_its_browser_within_its_lifetime() {
        const BROWSER: [u8; 32] = [0x42; 32];
        let sealed = approval()
            .seal(&keys(), &BROWSER, NOW + 300)
            .expect("sealed");
        assert_eq!(
            PendingApproval::open(&keys(), &BROWSER, sealed.as_bytes(), NOW),
            Some(approval())
        );
        for (case, browser, now) in [
            ("another browser", [0x43; 32], NOW),
            ("at expiry", BROWSER, NOW + 300),
        ] {
            assert_eq!(
                PendingApproval::open(&keys(), &browser, sealed.as_bytes(), now),
                None,
                "{case}"
            );
        }
        let session = session().seal(&keys(), STATE, NOW + 300).expect("sealed");
        assert_eq!(
            PendingApproval::open(&keys(), STATE.as_bytes(), session.as_bytes(), NOW),
            None,
            "a sealed sign-in session is not an approval"
        );
    }

    fn choice() -> PendingWorkspaceChoice {
        PendingWorkspaceChoice {
            user_id: UserId::parse("user-1").unwrap(),
            sign_in: STATE.into(),
            request: request("https://mcp.example.test/mcp"),
        }
    }

    #[test]
    fn a_workspace_choice_opens_only_in_its_browser_within_its_lifetime() {
        const BROWSER: [u8; 32] = [0x42; 32];
        let sealed = choice().seal(&keys(), &BROWSER, NOW + 300).expect("sealed");
        assert_eq!(
            PendingWorkspaceChoice::open(&keys(), &BROWSER, sealed.as_bytes(), NOW),
            Some(choice())
        );
        let approval = approval()
            .seal(&keys(), &BROWSER, NOW + 300)
            .expect("sealed");
        for (case, browser, sealed, now) in [
            ("another browser", [0x43; 32], sealed.as_bytes(), NOW),
            ("at expiry", BROWSER, sealed.as_bytes(), NOW + 300),
            ("an approval", BROWSER, approval.as_bytes(), NOW),
        ] {
            assert_eq!(
                PendingWorkspaceChoice::open(&keys(), &browser, sealed, now),
                None,
                "{case}"
            );
        }
    }

    fn join_subject() -> PendingPasswordJoin {
        PendingPasswordJoin {
            sign_in: STATE.into(),
            session: SignInSession {
                request: request("https://mcp.example.test/mcp"),
                client_name: Some("Claude Code".into()),
            },
            person: coral_sign_in::ProvenPerson::subject(
                "https://idp.example.test".into(),
                "sub-123".into(),
            )
            .with_display_name(Some("Ada Lovelace".into()))
            .with_profile(
                Some("Ada".into()),
                Some("ada@idp.example.test".into()),
                Some(true),
                Some("example.test".into()),
            )
            .with_observed_at(coral_db::UnixNanos::new(1_700_000_000_123_456_789)),
        }
    }

    #[test]
    fn a_password_join_opens_only_in_its_browser_within_its_lifetime() {
        const BROWSER: [u8; 32] = [0x42; 32];
        let debug = format!("{:?}", join_subject());
        assert!(!debug.contains(STATE), "Debug leaked sign_in: {debug}");
        assert!(
            !debug.contains("ada@example.test") && !debug.contains("sub-ada"),
            "Debug leaked person identity: {debug}"
        );
        let name_id_join = PendingPasswordJoin {
            sign_in: STATE.into(),
            session: session(),
            person: coral_sign_in::ProvenPerson::name_id("ada@saml.example.test".into())
                .with_profile(
                    None,
                    Some("ada@saml.example.test".into()),
                    Some(false),
                    None,
                ),
        };
        let minimal_join = PendingPasswordJoin {
            sign_in: STATE.into(),
            session: session(),
            person: coral_sign_in::ProvenPerson::name_id("bare-name-id".into()),
        };
        for candidate in [join_subject(), name_id_join, minimal_join] {
            let sealed = candidate
                .seal(&keys(), &BROWSER, NOW + 300)
                .expect("sealed");
            assert_eq!(
                PendingPasswordJoin::open(&keys(), &BROWSER, sealed.as_bytes(), NOW),
                Some(candidate)
            );
        }

        let sealed = join_subject()
            .seal(&keys(), &BROWSER, NOW + 300)
            .expect("sealed");
        let approval = approval()
            .seal(&keys(), &BROWSER, NOW + 300)
            .expect("sealed");
        let choice = choice().seal(&keys(), &BROWSER, NOW + 300).expect("sealed");
        for (case, browser, token, now) in [
            ("another browser", [0x43; 32], sealed.as_bytes(), NOW),
            ("at expiry", BROWSER, sealed.as_bytes(), NOW + 300),
            ("an approval", BROWSER, approval.as_bytes(), NOW),
            ("a workspace choice", BROWSER, choice.as_bytes(), NOW),
        ] {
            assert_eq!(
                PendingPasswordJoin::open(&keys(), &browser, token, now),
                None,
                "{case}"
            );
        }
    }

    #[test]
    fn a_first_owner_claim_opens_only_in_its_browser_within_its_lifetime_and_redacts_debug() {
        const BROWSER: [u8; 32] = [0x42; 32];
        const SECRET: &str = "claim-secret-value-never-in-debug";
        let claim = PendingFirstOwnerClaim {
            claim_value: Zeroizing::new(SECRET.to_owned()),
        };
        assert!(!format!("{claim:?}").contains(SECRET));
        let sealed = claim
            .seal(&keys(), &BROWSER, NOW + 300)
            .expect("sealed claim");
        assert_eq!(
            PendingFirstOwnerClaim::open(&keys(), &BROWSER, sealed.as_bytes(), NOW),
            Some(claim)
        );
        let approval = approval()
            .seal(&keys(), &BROWSER, NOW + 300)
            .expect("sealed approval");
        let choice = choice()
            .seal(&keys(), &BROWSER, NOW + 300)
            .expect("sealed choice");
        let session = session()
            .seal(&keys(), STATE, NOW + 300)
            .expect("sealed session");
        let rotated = HandshakeKeys::derive(b"rotated signing key").expect("keys");
        for (case, keys, browser, sealed, now) in [
            (
                "another browser",
                keys(),
                [0x43; 32],
                sealed.as_bytes(),
                NOW,
            ),
            ("at expiry", keys(), BROWSER, sealed.as_bytes(), NOW + 300),
            ("a rotated key", rotated, BROWSER, sealed.as_bytes(), NOW),
            ("an approval", keys(), BROWSER, approval.as_bytes(), NOW),
            ("a choice", keys(), BROWSER, choice.as_bytes(), NOW),
            ("a sign-in", keys(), BROWSER, session.as_bytes(), NOW),
        ] {
            assert_eq!(
                PendingFirstOwnerClaim::open(&keys, &browser, sealed, now),
                None,
                "{case}"
            );
        }
    }

    #[test]
    fn derived_secrets_are_valid_pkce_and_distinct_per_sign_in_and_purpose() {
        let keys = keys();
        let verifier = keys.pkce_verifier(STATE);
        let nonce = keys.nonce(STATE);
        assert_eq!(verifier.len(), 43);
        assert!(
            verifier
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        );
        assert_ne!(verifier.as_str(), nonce);
        assert_ne!(*verifier, *keys.pkce_verifier("other-state"));
        assert_eq!(
            *verifier,
            *HandshakeKeys::derive(b"session signing key")
                .expect("keys")
                .pkce_verifier(STATE)
        );
    }

    #[test]
    fn password_change_tickets_preserve_nanosecond_expiry_separate_purposes_and_redact_debug() {
        const BROWSER: [u8; 32] = [0x42; 32];
        let now = coral_db::UnixNanos::new(1_800_000_000_500_000_000);
        let expires_at = coral_db::UnixNanos::new(1_800_000_300_500_000_000);
        let binding = coral_auth::user_tokens::WebSessionPasswordTicket::try_from_parts(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
            [0x11; 32],
        )
        .expect("43-char canonical 32-byte base64url digest");
        let url_ticket = PasswordChangeTicket {
            binding: binding.clone(),
            expires_at,
        };
        let form_ticket = PendingPasswordChange {
            binding,
            expires_at,
        };
        assert_eq!(
            format!("{url_ticket:?}"),
            "PasswordChangeTicket(<redacted>)"
        );
        assert_eq!(
            format!("{form_ticket:?}"),
            "PendingPasswordChange(<redacted>)"
        );

        let sealed_url = url_ticket.seal(&keys()).expect("sealed url ticket");
        let sealed_form = form_ticket
            .seal(&keys(), &BROWSER)
            .expect("sealed form ticket");

        let just_before = coral_db::UnixNanos::new(expires_at.get() - 1);
        assert_eq!(
            PasswordChangeTicket::open(&keys(), sealed_url.as_bytes(), just_before),
            Some(url_ticket.clone())
        );
        assert_eq!(
            PasswordChangeTicket::open(&keys(), sealed_url.as_bytes(), expires_at),
            None,
            "expired at exact deadline"
        );
        assert_eq!(
            PendingPasswordChange::open(&keys(), &BROWSER, sealed_form.as_bytes(), just_before),
            Some(super::OpenedPendingPasswordChange::Live(form_ticket))
        );
        assert_eq!(
            PendingPasswordChange::open(&keys(), &BROWSER, sealed_form.as_bytes(), expires_at),
            Some(super::OpenedPendingPasswordChange::Expired),
            "expired form ticket reports Expired when authentic"
        );
        for (case, browser, sealed, at) in [
            ("wrong browser", [0x43; 32], sealed_form.as_bytes(), now),
            (
                "url ticket presented as form ticket",
                BROWSER,
                sealed_url.as_bytes(),
                now,
            ),
        ] {
            assert_eq!(
                PendingPasswordChange::open(&keys(), &browser, sealed, at),
                None,
                "{case}"
            );
        }
        assert_eq!(
            PasswordChangeTicket::open(&keys(), sealed_form.as_bytes(), now),
            None,
            "form ticket cannot open as url ticket"
        );
    }

    #[test]
    fn a_credential_link_ticket_opens_only_in_its_browser_within_its_lifetime_and_redacts_debug() {
        const BROWSER: [u8; 32] = [0x42; 32];
        const SECRET: &str = "coral_cl_secret-link-value";
        let pending = PendingCredentialLink::new(Zeroizing::new(SECRET.to_owned()));
        assert!(!format!("{pending:?}").contains(SECRET));
        let sealed = pending.seal(&keys(), &BROWSER, NOW + 300).expect("sealed");
        assert!(!sealed.contains(SECRET));
        let opened =
            PendingCredentialLink::open(&keys(), &BROWSER, sealed.as_bytes(), NOW).expect("opened");
        assert_eq!(opened.link_value(), SECRET);

        let approval = approval()
            .seal(&keys(), &BROWSER, NOW + 300)
            .expect("sealed");
        let rotated = HandshakeKeys::derive(b"rotated signing key").expect("keys");
        for (case, keys, browser, sealed, now) in [
            (
                "another browser",
                keys(),
                [0x43; 32],
                sealed.as_bytes(),
                NOW,
            ),
            ("at expiry", keys(), BROWSER, sealed.as_bytes(), NOW + 300),
            ("rotated key", rotated, BROWSER, sealed.as_bytes(), NOW),
            ("an approval", keys(), BROWSER, approval.as_bytes(), NOW),
        ] {
            assert_eq!(
                PendingCredentialLink::open(&keys, &browser, sealed, now),
                None,
                "{case}"
            );
        }
    }
}
