// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! A certificate that the operator pasted, which signs the Identity
//! Provider's responses.

use std::time::Duration;

use coral_db::UnixNanos;
use x509_cert::der::Decode as _;

use crate::key::{Method, PublicKey};

/// One X.509 certificate, parsed, with the key it holds.
pub(crate) struct Certificate {
    /// The first instant the certificate is valid at, its `notBefore`.
    first_instant: UnixNanos,
    /// The first instant past the certificate's dates: one second after its
    /// `notAfter`, since X.509 dates are whole seconds and the second of
    /// `notAfter` holds to its end.
    end: UnixNanos,
    /// The key that checks the signatures it made.
    key: PublicKey,
}

/// Why a certificate that does not parse is refused, as the settings say.
const NOT_A_CERTIFICATE: &str = "must be one PEM certificate";

/// Why a certificate whose key Coral cannot use is refused.
const UNUSABLE_KEY: &str =
    "must hold an RSA key of 2048 to 8192 bits, or an EC key on P-256, P-384 or P-521";

impl Certificate {
    /// The certificate in `pem`: one PEM block that holds one certificate
    /// and nothing after it (ignoring surrounding whitespace), whose key
    /// [`PublicKey::read`] accepts. The decoder skips text before the block,
    /// as RFC 7468 allows, and refuses a second block.
    ///
    /// # Errors
    /// Why the certificate is refused.
    pub(crate) fn parse(pem: &str) -> Result<Self, &'static str> {
        // The label is not checked: a block that holds no certificate, such
        // as a key, fails `from_der`.
        let (_label, der) = x509_cert::der::pem::decode_vec(pem.trim().as_bytes())
            .map_err(|_error| NOT_A_CERTIFICATE)?;
        // Unlike `from_pem`, `from_der` refuses bytes after the certificate.
        let certificate =
            x509_cert::Certificate::from_der(&der).map_err(|_error| NOT_A_CERTIFICATE)?;
        let certificate = certificate.tbs_certificate();
        let key = PublicKey::read(certificate.subject_public_key_info()).ok_or(UNUSABLE_KEY)?;
        let validity = certificate.validity();
        // A `notAfter` past 2262, such as RFC 5280's 9999-12-31 for no end,
        // is the last instant `UnixNanos` holds.
        let instant =
            |time: x509_cert::time::Time| UnixNanos::new(0).saturating_add(time.to_unix_duration());
        Ok(Self {
            first_instant: instant(validity.not_before),
            end: instant(validity.not_after).saturating_add(Duration::from_secs(1)),
            key,
        })
    }

    /// `value` is the signature of `message` by `method` with this
    /// certificate's key.
    pub(crate) fn verifies(&self, method: Method, message: &[u8], value: &[u8]) -> bool {
        self.key.verifies(method, message, value)
    }

    /// `now` is inside the certificate's dates, both ends included: from
    /// `notBefore` to the end of the second of `notAfter`.
    pub(crate) fn inside_dates(&self, now: UnixNanos) -> bool {
        self.first_instant <= now && now < self.end
    }
}

/// How soon before its last instant a certificate is said to end.
const ENDS_SOON: Duration = Duration::from_hours(24 * 30);

/// Logs one warning at startup, at `now`, for each of `certificates` that is
/// past its last instant or ends within 30 days. Neither stops the start: a
/// response signed with a certificate past its last instant is refused when
/// it arrives. Each message names the entry itself, since no server log
/// layer shows a `coral.local.*` field; the settings hold one or two. The
/// four messages are literal text, by the rule the telemetry source scan
/// checks outside `ee/`: an exported event is named by its message.
pub(crate) fn warn_at_start(certificates: &[Certificate], now: UnixNanos) {
    for (index, certificate) in certificates.iter().enumerate() {
        let ended = now >= certificate.end;
        let ends_soon = certificate.end.saturating_duration_since(now) <= ENDS_SOON;
        match (index == 0, ended, ends_soon) {
            (true, true, _) => tracing::warn!(
                "the first SAML signing certificate in auth.provider.certificates is past its last day, so each response it signs is refused"
            ),
            (true, false, true) => tracing::warn!(
                "the first SAML signing certificate in auth.provider.certificates ends within 30 days"
            ),
            (false, true, _) => tracing::warn!(
                "the second SAML signing certificate in auth.provider.certificates is past its last day, so each response it signs is refused"
            ),
            (false, false, true) => tracing::warn!(
                "the second SAML signing certificate in auth.provider.certificates ends within 30 days"
            ),
            (_, false, false) => {}
        }
    }
}
