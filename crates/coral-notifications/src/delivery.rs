//! One Web Push attempt. No credential or network error reaches the caller or log.
use super::{BrowserKeys, Error, IDLE_LIMIT, SecretKey, URL_SAFE_NO_PAD, WebPush, repository};
use base64::Engine as _;
use coral_db::UnixNanos;
use coral_outbound::{EndpointUrl, PushEndpoint, PushFailure};
use coral_telemetry::safe;
use coral_workspace::{AuthenticatedUser, OrganizationModule};
use http::{Request, StatusCode, header};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use std::time::Duration;
use web_push_native::{
    WebPushBuilder,
    p256::{elliptic_curve::sec1::ToSec1Point as _, pkcs8::EncodePrivateKey as _},
};

struct Notification<'a> {
    title: &'a str,
    body: &'a str,
    path: &'a str,
    tag: &'a str,
    ttl: Duration,
}

impl Notification<'_> {
    fn encrypted_post(
        &self,
        endpoint: &EndpointUrl<PushEndpoint>,
        browser: &BrowserKeys,
        key: &SecretKey,
        reef: &str,
        now: UnixNanos,
    ) -> Result<Request<Vec<u8>>, Error> {
        let plaintext = serde_json::to_vec(&serde_json::json!({
            "web_push": 8030,
            "notification": {
                "title": self.title,
                "body": self.body,
                "navigate": format!("{reef}{}", self.path),
                "tag": self.tag,
            }
        }))
        .map_err(|_failure| Error::Unavailable)?;
        if plaintext.len() >= 2048 {
            return Err(Error::Unavailable);
        }
        let url = endpoint.as_url();
        let mut post = WebPushBuilder::new(
            url.as_str().parse().map_err(|_failure| Error::Endpoint)?,
            browser.public,
            browser.auth,
        )
        .with_valid_duration(self.ttl)
        .build(plaintext)
        .map_err(|_failure| Error::Unavailable)?;
        let signing = key.to_pkcs8_der().map_err(|_failure| Error::Unavailable)?;
        let claims = serde_json::json!({
            "aud": url.origin().ascii_serialization(),
            "sub": reef,
            "exp": now.saturating_add(Duration::from_hours(1)).whole_seconds(),
        });
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::ES256),
            &claims,
            &EncodingKey::from_ec_der(signing.as_bytes()),
        )
        .map_err(|_failure| Error::Unavailable)?;
        let public =
            URL_SAFE_NO_PAD.encode(key.public_key().as_affine().to_sec1_point(false).as_bytes());
        let mut authorization =
            header::HeaderValue::from_str(&format!("vapid t={token}, k={public}"))
                .map_err(|_failure| Error::Unavailable)?;
        authorization.set_sensitive(true);
        post.headers_mut()
            .insert(header::AUTHORIZATION, authorization);
        post.headers_mut()
            .insert("urgency", header::HeaderValue::from_static("high"));
        Ok(post)
    }
}

impl WebPush {
    /// Send one test to an existing browser. Success means service acceptance.
    /// # Errors
    /// Refuses disabled Web Push, inactive or unowned browsers and failed delivery.
    pub async fn send_test(
        &self,
        user: &AuthenticatedUser,
        endpoint: &str,
        now: UnixNanos,
    ) -> Result<(), Error> {
        self.send(
            user,
            endpoint,
            now,
            &Notification {
                title: "Coral test notification",
                body: "Notifications are on in this browser.",
                path: "/settings/notifications",
                tag: "coral-test",
                ttl: Duration::from_secs(60),
            },
        )
        .await
    }

    async fn send(
        &self,
        user: &AuthenticatedUser,
        endpoint: &str,
        now: UnixNanos,
        message: &Notification<'_>,
    ) -> Result<(), Error> {
        let client = self.client.as_ref().ok_or(Error::Disabled)?;
        let endpoint = client.hosts().endpoint(endpoint)?;
        let mut tx = self.database.begin_read_snapshot().await?;
        OrganizationModule::new(self.database.clone())
            .check_inspection_in_transaction(&mut tx, user)
            .await?;
        let browser = repository::browser(&mut tx, &self.vault, user.user_id(), &endpoint)
            .await?
            .filter(|row| row.last_signed_in_at.saturating_add(IDLE_LIMIT) > now)
            .ok_or(Error::NotRegistered)?;
        let key = repository::signing_key(&mut tx, &self.vault).await?;
        tx.commit().await?;

        let (parts, encrypted) = message
            .encrypted_post(&endpoint, &browser.keys, &key, &self.reef, now)?
            .into_parts();
        let status = client
            .post(&endpoint, parts.headers, encrypted)
            .await
            .map_err(|failure| {
                let (reason, error) = match failure {
                    PushFailure::Blocked => ("blocked", Error::HostNotAllowed),
                    PushFailure::Timeout => ("timeout", Error::Unconfirmed),
                    PushFailure::Network => ("network", Error::Unconfirmed),
                };
                tracing::warn!(error.type = safe::kind(reason), "Web Push failed");
                error
            })?;
        if status.is_success() {
            return Ok(());
        }
        tracing::warn!(
            http.response.status_code = safe::number(status.as_u16()),
            error.type = "refused",
            "Web Push failed"
        );
        if matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE) {
            let mut tx = self.database.begin().await?;
            let removed = repository::remove(
                &mut tx,
                user.user_id(),
                &repository::digest(&endpoint),
                Some(&browser),
            )
            .await?;
            tx.commit().await?;
            // Only tell Reef to unsubscribe if this response ended its registration.
            if removed {
                return Err(Error::Gone);
            }
        }
        Err(Error::Refused)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coral_outbound::PushHosts;
    use jsonwebtoken::{DecodingKey, Validation};
    use web_push_native::p256::elliptic_curve::Generate as _;

    #[test]
    fn encrypted_notification_keeps_the_service_origin_and_signs_independently_of_ttl() {
        let endpoint = PushHosts::new(&["push.example.test".into()])
            .unwrap()
            .endpoint("https://push.example.test:8443/send/1")
            .unwrap();
        let key = SecretKey::generate();
        let secret = SecretKey::generate();
        let browser = BrowserKeys {
            public: secret.public_key(),
            auth: [7; 16],
        };
        let message = Notification {
            title: "Test",
            body: "Hello",
            path: "/settings/notifications",
            tag: "test",
            ttl: Duration::from_secs(30),
        };
        let build = |message: &Notification<'_>| {
            message.encrypted_post(
                &endpoint,
                &browser,
                &key,
                "https://reef.example.test",
                UnixNanos::new(5_000_000_000),
            )
        };
        let post = build(&message).unwrap();
        assert_eq!(post.headers()["ttl"], "30");
        assert_eq!(post.headers()["urgency"], "high");
        assert_eq!(post.headers()["content-encoding"], "aes128gcm");
        let auth = post.headers()["authorization"].to_str().unwrap();
        let (token, encoded) = auth
            .strip_prefix("vapid t=")
            .unwrap()
            .split_once(", k=")
            .unwrap();
        let public = key.public_key().as_affine().to_sec1_point(false);
        assert_eq!(encoded, URL_SAFE_NO_PAD.encode(public.as_bytes()));
        let mut validation = Validation::new(Algorithm::ES256);
        validation.validate_exp = false;
        validation.set_audience(&["https://push.example.test:8443"]);
        let verified = jsonwebtoken::decode::<serde_json::Value>(
            token,
            &DecodingKey::from_ec_der(public.as_bytes()),
            &validation,
        )
        .unwrap();
        assert_eq!(verified.claims.get("exp"), Some(&serde_json::json!(3605)));
        assert_eq!(
            verified.claims.get("sub"),
            Some(&serde_json::json!("https://reef.example.test"))
        );
        let plaintext = web_push_native::decrypt(post.into_body(), &secret, &browser.auth).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&plaintext).unwrap(),
            serde_json::json!({
                "web_push": 8030,
                "notification": { "title": "Test", "body": "Hello", "tag": "test",
                    "navigate": "https://reef.example.test/settings/notifications" }
            })
        );
        let long_body = "🌊".repeat(512);
        assert!(matches!(
            build(&Notification {
                body: &long_body,
                ..message
            }),
            Err(Error::Unavailable)
        ));
    }
}
