//! The Web Push message: RFC 8291 encryption and RFC 8292 VAPID.

use std::time::Duration;

use aws_lc_rs::aead::{AES_128_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use aws_lc_rs::agreement::{self, ECDH_P256, PrivateKey, UnparsedPublicKey};
use aws_lc_rs::hkdf::{HKDF_SHA256, KeyType, Salt};
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair as _};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use coral_db::UnixNanos;
use coral_outbound::{EndpointUrl, PushEndpoint};
use http::header::{AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, HeaderName};
use http::{HeaderMap, HeaderValue};
use url::Url;
use zeroize::Zeroizing;

/// The record size Coral writes in the `aes128gcm` header. RFC 8291 sends one
/// record, and a push service need not take a body larger than this.
const RECORD_SIZE: u32 = 4096;
/// An uncompressed P-256 point, the only key form Web Push uses, is 65 bytes:
/// the one-byte length of the header's key id.
const KEY_ID_LEN: u8 = 65;
const PUBLIC_KEY_LEN: usize = KEY_ID_LEN as usize;
/// The most payload one record holds: the record less the header (86 bytes),
/// the delimiter (1) and the tag (16).
const MAX_PAYLOAD_LEN: usize = 3993;

/// How long a VAPID token stays valid. RFC 8292 allows at most 24 hours.
const VAPID_TOKEN_LIFETIME: Duration = Duration::from_hours(12);

/// Coral's VAPID key (RFC 8292): the P-256 key that signs every push. A push
/// service delivers to a browser only the pushes this key signed, when the
/// browser subscribed with its public key.
pub struct VapidKey(EcdsaKeyPair);

impl VapidKey {
    /// Makes a new key.
    /// # Errors
    /// Returns a failure of the cryptographic library.
    pub fn generate() -> Result<Self, WebPushError> {
        Ok(Self(EcdsaKeyPair::generate(
            &ECDSA_P256_SHA256_FIXED_SIGNING,
        )?))
    }

    /// Reads a key that [`to_pkcs8`](Self::to_pkcs8) wrote.
    /// # Errors
    /// Refuses bytes that are not a P-256 private key in PKCS #8.
    pub fn from_pkcs8(der: &[u8]) -> Result<Self, WebPushError> {
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, der)
            .map(Self)
            .map_err(|_error| WebPushError::InvalidVapidKey)
    }

    /// The private key in PKCS #8, to store. Encrypt it first.
    /// # Errors
    /// Returns a failure of the cryptographic library.
    pub fn to_pkcs8(&self) -> Result<Zeroizing<Vec<u8>>, WebPushError> {
        Ok(Zeroizing::new(self.0.to_pkcs8v1()?.as_ref().to_vec()))
    }

    /// The public key, base64url: the `applicationServerKey` a browser
    /// subscribes with.
    #[must_use]
    pub fn public_key(&self) -> String {
        URL_SAFE_NO_PAD.encode(self.0.public_key())
    }
}

impl std::fmt::Debug for VapidKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("VapidKey").field(&self.public_key()).finish()
    }
}

/// Makes the Web Push messages Coral sends: each encrypted for one browser
/// and signed with Coral's VAPID key.
#[derive(Debug)]
pub struct PushSender {
    vapid: VapidKey,
    contact: Url,
}

impl PushSender {
    /// `contact` is the token's `sub` claim: where a push service's operator
    /// can reach Coral's, which is Reef's `https:` public URL (ADR 0048).
    /// # Errors
    /// Refuses a contact URL that is not an `https:` URL with a host and no
    /// credentials or fragment.
    pub fn new(vapid: VapidKey, contact: Url) -> Result<Self, WebPushError> {
        if contact.scheme() != "https"
            || contact.host().is_none()
            || !contact.username().is_empty()
            || contact.password().is_some()
            || contact.fragment().is_some()
        {
            return Err(WebPushError::InvalidContactUrl);
        }
        Ok(Self { vapid, contact })
    }

    /// Makes the message that asks the push service at `endpoint` to deliver
    /// `payload` to one browser, and to keep it for `ttl` while the browser
    /// is away. The token is valid for 12 hours from `now`.
    /// # Errors
    /// Refuses a payload over 3993 bytes, and returns a failure of the
    /// cryptographic library.
    pub fn message(
        &self,
        endpoint: &EndpointUrl<PushEndpoint>,
        keys: &SubscriptionKeys,
        payload: &[u8],
        ttl: Duration,
        now: UnixNanos,
    ) -> Result<PushMessage, WebPushError> {
        if payload.len() > MAX_PAYLOAD_LEN {
            return Err(WebPushError::PayloadTooLarge);
        }
        let sender_key = PrivateKey::generate(&ECDH_P256)?;
        let mut salt = [0; 16];
        aws_lc_rs::rand::fill(&mut salt)?;
        let body = encrypt(payload, keys, &sender_key, salt)?;
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_ENCODING, HeaderValue::from_static("aes128gcm"));
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        headers.insert(HeaderName::from_static("ttl"), ttl.as_secs().into());
        headers.insert(AUTHORIZATION, self.authorization(endpoint, now)?);
        Ok(PushMessage { headers, body })
    }

    /// `vapid t=<token>, k=<public key>` (RFC 8292, Section 3).
    fn authorization(
        &self,
        endpoint: &EndpointUrl<PushEndpoint>,
        now: UnixNanos,
    ) -> Result<HeaderValue, WebPushError> {
        #[derive(serde::Serialize)]
        struct Claims<'a> {
            aud: &'a str,
            exp: u64,
            sub: &'a str,
        }
        let audience = endpoint.as_url().origin().ascii_serialization();
        let claims = serde_json::to_vec(&Claims {
            aud: &audience,
            exp: now.saturating_add(VAPID_TOKEN_LIFETIME).whole_seconds(),
            sub: self.contact.as_str(),
        })
        .map_err(|_error| WebPushError::Crypto)?;
        let signing_input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(br#"{"typ":"JWT","alg":"ES256"}"#),
            URL_SAFE_NO_PAD.encode(claims)
        );
        let signature = self
            .vapid
            .0
            .sign(&SystemRandom::new(), signing_input.as_bytes())?;
        HeaderValue::try_from(format!(
            "vapid t={signing_input}.{}, k={}",
            URL_SAFE_NO_PAD.encode(signature),
            self.vapid.public_key()
        ))
        .map_err(|_error| WebPushError::Crypto)
    }
}

/// One Web Push message, ready for `coral_outbound::PushClient::post`.
pub struct PushMessage {
    /// `Content-Encoding`, `Content-Type`, `TTL` and `Authorization`.
    pub headers: HeaderMap,
    /// The payload as one `aes128gcm` record.
    pub body: Vec<u8>,
}

impl std::fmt::Debug for PushMessage {
    /// Shows the header names alone: the VAPID token is a credential until
    /// it expires.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PushMessage")
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("body_len", &self.body.len())
            .finish()
    }
}

/// A browser's push subscription keys: what a payload is encrypted to
/// (RFC 8291).
#[derive(Clone)]
pub struct SubscriptionKeys {
    /// The browser's ECDH public key, an uncompressed P-256 point.
    p256dh: [u8; PUBLIC_KEY_LEN],
    /// The browser's authentication secret.
    auth: Zeroizing<[u8; 16]>,
}

impl SubscriptionKeys {
    /// Parses the keys as a browser's `PushSubscription` gives them:
    /// `p256dh` and `auth`, each base64url.
    /// # Errors
    /// Refuses a public key that is not a P-256 point in uncompressed form,
    /// and a secret that is not 16 bytes.
    pub fn parse(p256dh: &str, auth: &str) -> Result<Self, WebPushError> {
        let invalid = |_error| WebPushError::InvalidSubscriptionKeys;
        let p256dh: [u8; PUBLIC_KEY_LEN] = URL_SAFE_NO_PAD
            .decode(p256dh)
            .map_err(invalid)?
            .try_into()
            .map_err(|_bytes| WebPushError::InvalidSubscriptionKeys)?;
        agreement::ParsedPublicKey::try_from(UnparsedPublicKey::new(&ECDH_P256, p256dh))
            .map_err(|_error| WebPushError::InvalidSubscriptionKeys)?;
        let auth_bytes = Zeroizing::new(URL_SAFE_NO_PAD.decode(auth).map_err(invalid)?);
        let auth: Zeroizing<[u8; 16]> = Zeroizing::new(
            auth_bytes
                .as_slice()
                .try_into()
                .map_err(|_error| WebPushError::InvalidSubscriptionKeys)?,
        );
        Ok(Self { p256dh, auth })
    }
}

impl std::fmt::Debug for SubscriptionKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SubscriptionKeys(<redacted>)")
    }
}

/// Why a Web Push message could not be made.
#[derive(Debug, thiserror::Error)]
pub enum WebPushError {
    /// A browser's subscription keys are not a P-256 public key and a
    /// 16-byte secret.
    #[error("push subscription keys are invalid")]
    InvalidSubscriptionKeys,
    /// A payload is over 3993 bytes, the most one record holds.
    #[error("push payload is over 3993 bytes")]
    PayloadTooLarge,
    /// A stored VAPID key is not a P-256 private key in PKCS #8.
    #[error("VAPID key is invalid")]
    InvalidVapidKey,
    /// The VAPID contact URL is not an `https:` URL with a host and no
    /// credentials or fragment.
    #[error("VAPID contact URL must be https:")]
    InvalidContactUrl,
    /// The cryptographic library failed.
    #[error("push message encryption failed")]
    Crypto,
}

impl From<aws_lc_rs::error::Unspecified> for WebPushError {
    fn from(_error: aws_lc_rs::error::Unspecified) -> Self {
        Self::Crypto
    }
}

/// Encrypts `payload` for one browser as one `aes128gcm` record
/// (RFC 8291, Section 3.4), from Coral's one-time ECDH key and salt.
fn encrypt(
    payload: &[u8],
    keys: &SubscriptionKeys,
    sender_key: &PrivateKey,
    salt: [u8; 16],
) -> Result<Vec<u8>, WebPushError> {
    let sender_public = sender_key.compute_public_key()?;
    let sender_public = sender_public.as_ref();
    // IKM = HKDF(auth, ecdh_secret, "WebPush: info" || 0x00 || ua_public || as_public)
    let mut ikm = Zeroizing::new([0; 32]);
    agreement::agree(
        sender_key,
        UnparsedPublicKey::new(&ECDH_P256, keys.p256dh),
        WebPushError::InvalidSubscriptionKeys,
        |ecdh_secret| {
            Salt::new(HKDF_SHA256, keys.auth.as_ref())
                .extract(ecdh_secret)
                .expand(
                    &[b"WebPush: info\0", &keys.p256dh, sender_public],
                    Length(ikm.len()),
                )?
                .fill(ikm.as_mut())?;
            Ok(())
        },
    )?;
    let content = Salt::new(HKDF_SHA256, &salt).extract(ikm.as_ref());
    let mut key = Zeroizing::new([0; 16]);
    content
        .expand(&[b"Content-Encoding: aes128gcm\0"], Length(key.len()))?
        .fill(key.as_mut())?;
    let mut nonce = [0; 12];
    content
        .expand(&[b"Content-Encoding: nonce\0"], Length(nonce.len()))?
        .fill(&mut nonce)?;

    // header = salt || rs || idlen || keyid, where keyid is Coral's public key
    let mut body = Vec::with_capacity(RECORD_SIZE as usize);
    body.extend_from_slice(&salt);
    body.extend_from_slice(&RECORD_SIZE.to_be_bytes());
    body.push(KEY_ID_LEN);
    body.extend_from_slice(sender_public);
    let mut record = Vec::with_capacity(payload.len() + 1 + AES_128_GCM.tag_len());
    record.extend_from_slice(payload);
    // The delimiter of the last record, and no padding.
    record.push(2);
    LessSafeKey::new(UnboundKey::new(&AES_128_GCM, key.as_ref())?).seal_in_place_append_tag(
        // One record: sequence number zero leaves the nonce as derived.
        Nonce::assume_unique_for_key(nonce),
        Aad::empty(),
        &mut record,
    )?;
    body.extend_from_slice(&record);
    Ok(body)
}

/// An HKDF output length.
struct Length(usize);

impl KeyType for Length {
    fn len(&self) -> usize {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coral_outbound::PushHost;

    fn subscription_keys() -> SubscriptionKeys {
        SubscriptionKeys::parse(
            "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4",
            "BTBZMqHH6r4Tts7J_aSIgg",
        )
        .unwrap()
    }

    fn push_endpoint(value: &str) -> EndpointUrl<PushEndpoint> {
        EndpointUrl::<PushEndpoint>::parse(value, &[PushHost::parse("push.example.test").unwrap()])
            .unwrap()
    }

    /// A push service reads the message as RFC 8030 and RFC 8292 say: the
    /// token in `Authorization` verifies with the key `k` beside it, names
    /// the push service's origin with its port, and ends 12 hours after
    /// `now`.
    #[test]
    fn a_push_message_is_signed_for_the_origin_of_its_push_service() {
        let vapid = VapidKey::generate().unwrap();
        let public_key = vapid.public_key();
        let sender = PushSender::new(
            vapid,
            url::Url::parse("https://coral.example.test/").unwrap(),
        )
        .unwrap();
        let now = UnixNanos::new(1_765_000_000_000_000_000);

        let message = sender
            .message(
                &push_endpoint("https://push.example.test:8443/push/token"),
                &subscription_keys(),
                b"hello",
                Duration::from_secs(600),
                now,
            )
            .unwrap();

        let header = |name: &str| message.headers.get(name).unwrap().to_str().unwrap();
        assert_eq!(header("content-encoding"), "aes128gcm");
        assert_eq!(header("content-type"), "application/octet-stream");
        assert_eq!(header("ttl"), "600");
        let (token, key) = header("authorization")
            .strip_prefix("vapid t=")
            .and_then(|credentials| credentials.split_once(", k="))
            .unwrap();
        assert_eq!(key, public_key);
        assert!(
            !format!("{message:?}").contains(token),
            "Debug shows the token"
        );

        let key = base64url(key);
        let (x, y) = coordinates(&key);
        let verifying_key = jsonwebtoken::DecodingKey::from_ec_components(
            &URL_SAFE_NO_PAD.encode(x),
            &URL_SAFE_NO_PAD.encode(y),
        )
        .unwrap();
        let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::ES256);
        validation.set_audience(&["https://push.example.test:8443"]);
        // The token's expiry is checked below against `now`, not the test's clock.
        validation.validate_exp = false;
        let token =
            jsonwebtoken::decode::<serde_json::Value>(token, &verifying_key, &validation).unwrap();
        assert_eq!(token.header.typ.as_deref(), Some("JWT"));
        assert_eq!(
            token.claims,
            serde_json::json!({
                "aud": "https://push.example.test:8443",
                "exp": 1_765_043_200,
                "sub": "https://coral.example.test/",
            })
        );
    }

    /// A browser gives an uncompressed P-256 point and a 16-byte secret,
    /// each base64url with no padding.
    #[test]
    fn subscription_keys_are_a_p256_point_and_a_16_byte_secret() {
        let point = "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4";
        let secret = "BTBZMqHH6r4Tts7J_aSIgg";
        let off_the_curve = URL_SAFE_NO_PAD.encode([4; 65]);
        // The point's x coordinate alone, in compressed form.
        let compressed =
            URL_SAFE_NO_PAD.encode([&[2][..], coordinates(&base64url(point)).0].concat());
        for (p256dh, auth) in [
            (point, "BTBZMqHH6r4Tts7J_aSI"),
            (point, "BTBZMqHH6r4Tts7J_aSIgggg"),
            (point, "BTBZMqHH6r4Tts7J_aSIgg=="),
            (point, "BTBZMqHH6r4Tts7J+aSIgg"),
            (off_the_curve.as_str(), secret),
            (compressed.as_str(), secret),
            (point.get(1..).unwrap(), secret),
            ("", secret),
        ] {
            assert!(
                matches!(
                    SubscriptionKeys::parse(p256dh, auth),
                    Err(WebPushError::InvalidSubscriptionKeys)
                ),
                "{p256dh} {auth}"
            );
        }
    }

    /// Coral stores its VAPID key in PKCS #8 and reads back the same key.
    #[test]
    fn a_vapid_key_reads_back_from_pkcs8() {
        let key = VapidKey::generate().unwrap();
        let stored = key.to_pkcs8().unwrap();
        assert_eq!(
            VapidKey::from_pkcs8(&stored).unwrap().public_key(),
            key.public_key()
        );
        assert_eq!(base64url(&key.public_key()).len(), 65);
        for corrupt in [&b""[..], b"not a key", stored.get(1..).unwrap()] {
            assert!(matches!(
                VapidKey::from_pkcs8(corrupt),
                Err(WebPushError::InvalidVapidKey)
            ));
        }
    }

    /// Web Push exists only where Reef's public URL is `https:`, with no
    /// credentials or fragment (ADR 0048).
    #[test]
    fn push_sender_requires_an_https_contact_url() {
        for invalid in [
            "http://coral.example.test/",
            "mailto:ops@coral.example.test",
            "https://user:pass@coral.example.test/",
            "https://coral.example.test/#section",
        ] {
            let vapid = VapidKey::generate().unwrap();
            let contact = url::Url::parse(invalid).unwrap();
            assert!(
                matches!(
                    PushSender::new(vapid, contact),
                    Err(WebPushError::InvalidContactUrl)
                ),
                "{invalid}"
            );
        }
    }

    /// A push service need not take a body over 4096 bytes, which leaves
    /// 3993 bytes for the payload (RFC 8291, Section 4).
    #[test]
    fn a_payload_fits_the_body_a_push_service_must_take() {
        let sender = PushSender::new(
            VapidKey::generate().unwrap(),
            url::Url::parse("https://coral.example.test/").unwrap(),
        )
        .unwrap();
        let endpoint = push_endpoint("https://push.example.test/push/token");
        let message = |length| {
            sender.message(
                &endpoint,
                &subscription_keys(),
                &vec![b'x'; length],
                Duration::from_secs(600),
                UnixNanos::new(0),
            )
        };
        assert_eq!(message(3993).unwrap().body.len(), 4096);
        assert!(matches!(message(3994), Err(WebPushError::PayloadTooLarge)));
    }

    /// Each message has its own one-time key and salt, in one record of the
    /// size Coral writes.
    #[test]
    fn each_push_message_is_encrypted_with_a_new_key_and_salt() {
        let sender = PushSender::new(
            VapidKey::generate().unwrap(),
            url::Url::parse("https://coral.example.test/").unwrap(),
        )
        .unwrap();
        let endpoint = push_endpoint("https://push.example.test/push/token");
        let body = || {
            sender
                .message(
                    &endpoint,
                    &subscription_keys(),
                    b"hello",
                    Duration::from_secs(600),
                    UnixNanos::new(0),
                )
                .unwrap()
                .body
        };
        let (first, second) = (body(), body());
        // salt (16) || rs (4) || idlen (1) || keyid (65) || payload, delimiter and tag
        for body in [&first, &second] {
            assert_eq!(body.len(), 86 + 5 + 1 + 16);
            // rs = 4096, idlen = 65, and the key is an uncompressed point.
            assert_eq!(body.get(16..22), Some(&[0, 0, 0x10, 0, 65, 4][..]));
        }
        assert_ne!(first.get(..16), second.get(..16), "salt");
        assert_ne!(first.get(21..86), second.get(21..86), "one-time key");
    }

    fn base64url(value: &str) -> Vec<u8> {
        URL_SAFE_NO_PAD.decode(value).unwrap()
    }

    /// The x and y coordinates of an uncompressed P-256 point.
    fn coordinates(point: &[u8]) -> (&[u8], &[u8]) {
        let [4, coordinates @ ..] = point else {
            panic!("not an uncompressed point: {point:?}");
        };
        coordinates.split_at(32)
    }

    /// The example of RFC 8291, Section 5, with the intermediate values of
    /// its Appendix A: the same keys and salt give the same bytes.
    #[test]
    fn a_payload_is_encrypted_as_the_rfc_8291_example() {
        let keys = SubscriptionKeys::parse(
            "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4",
            "BTBZMqHH6r4Tts7J_aSIgg",
        )
        .unwrap();
        let sender_key = PrivateKey::from_private_key(
            &ECDH_P256,
            &base64url("yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw"),
        )
        .unwrap();
        let salt = base64url("DGv6ra1nlYgDCS1FRnbzlw").try_into().unwrap();

        let body = encrypt(
            b"When I grow up, I want to be a watermelon",
            &keys,
            &sender_key,
            salt,
        )
        .unwrap();

        assert_eq!(
            body,
            base64url(concat!(
                "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27ml",
                "mlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_yl95bQpu6cVPT",
                "pK4Mqgkf1CXztLVBSt2Ks3oZwbuwXPXLWyouBWLVWGNWQexSgSxsj_Qulcy4a-fN",
            ))
        );
    }
}
