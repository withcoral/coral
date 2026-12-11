use super::status::{self, safe_status, safe_status_with};
use super::{GrpcServices, management as wire};
use coral_notification::{PushEndpointRefusal, WebPushSubscriptionInput};
use coral_outbound::PushError;
use tonic::{Code, Request, Response, Status};
use zeroize::Zeroizing;

fn error(failure: coral_notification::Error) -> Status {
    use coral_notification::Error as E;
    match failure {
        E::WebPushUnavailable => safe_status(Code::FailedPrecondition, "WEB_PUSH_UNAVAILABLE"),
        E::InvalidPushEndpoint(refusal) => safe_status(
            Code::InvalidArgument,
            match refusal {
                PushEndpointRefusal::InvalidUrl => "PUSH_ENDPOINT_INVALID",
                PushEndpointRefusal::HttpsRequired => "PUSH_ENDPOINT_HTTPS_REQUIRED",
                PushEndpointRefusal::HostNotAllowed => "PUSH_HOST_NOT_ALLOWED",
            },
        ),
        E::InvalidSubscriptionKeys => {
            safe_status(Code::InvalidArgument, "PUSH_SUBSCRIPTION_KEYS_INVALID")
        }
        E::SubscriptionNotFound => status::not_found(),
        E::SubscriptionUnreadable => safe_status(
            Code::FailedPrecondition,
            "PUSH_SUBSCRIPTION_RENEWAL_REQUIRED",
        ),
        E::PushDeliveryRejected {
            status: code,
            reason,
        } => {
            let mut metadata = vec![("http_status", code.to_string())];
            if let Some(reason) = reason {
                metadata.push(("reason", reason));
            }
            safe_status_with(Code::FailedPrecondition, "PUSH_DELIVERY_REJECTED", metadata)
        }
        E::PushDeliveryFailed(PushError::DestinationRejected) => {
            safe_status(Code::FailedPrecondition, "PUSH_DESTINATION_REJECTED")
        }
        E::PushDeliveryFailed(PushError::TimedOut) => {
            safe_status(Code::DeadlineExceeded, "PUSH_DELIVERY_TIMED_OUT")
        }
        E::PushDeliveryFailed(PushError::Unreachable(_)) => {
            safe_status(Code::Unavailable, "PUSH_SERVICE_UNREACHABLE")
        }
        E::Workspace(workspace) => super::workspaces::error(workspace),
        E::WebPush(_) | E::Cryptography | E::Database(_) | E::CorruptData(_) => {
            status::unavailable()
        }
    }
}

#[tonic::async_trait]
impl wire::notification_service_server::NotificationService for GrpcServices {
    #[tracing::instrument(skip_all, name = "coral.private.get_web_push_settings")]
    async fn get_web_push_settings(
        &self,
        request: Request<wire::GetWebPushSettingsRequest>,
    ) -> Result<Response<wire::WebPushSettings>, Status> {
        let actor = self.management_user(&request).await?;
        let settings = self
            .notifications
            .web_push_settings(&actor, actor.now())
            .await
            .map_err(error)?;
        Ok(Response::new(wire::WebPushSettings {
            available: settings.available,
            vapid_public_key: settings.vapid_public_key.unwrap_or_default(),
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.save_web_push_subscription")]
    async fn save_web_push_subscription(
        &self,
        request: Request<wire::SaveWebPushSubscriptionRequest>,
    ) -> Result<Response<wire::WebPushSubscription>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let saved = self
            .notifications
            .save_web_push_subscription(
                &actor,
                WebPushSubscriptionInput {
                    endpoint: input.endpoint,
                    p256dh: input.p256dh,
                    auth: Zeroizing::new(input.auth),
                },
                actor.now(),
            )
            .await
            .map_err(error)?;
        Ok(Response::new(wire::WebPushSubscription {
            subscription_id: saved.id,
            endpoint: saved.endpoint,
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.remove_web_push_subscription")]
    async fn remove_web_push_subscription(
        &self,
        request: Request<wire::RemoveWebPushSubscriptionRequest>,
    ) -> Result<Response<wire::RemoveWebPushSubscriptionResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let endpoint = request.into_inner().endpoint;
        let removed = self
            .notifications
            .remove_web_push_subscription(&actor, &endpoint)
            .await
            .map_err(error)?;
        Ok(Response::new(wire::RemoveWebPushSubscriptionResponse {
            removed,
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.send_test_web_push_notification")]
    async fn send_test_web_push_notification(
        &self,
        request: Request<wire::SendTestWebPushNotificationRequest>,
    ) -> Result<Response<wire::SendTestWebPushNotificationResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let endpoint = request.into_inner().endpoint;
        self.notifications
            .send_test_web_push(&actor, &endpoint, actor.now())
            .await
            .map_err(error)?;
        Ok(Response::new(wire::SendTestWebPushNotificationResponse {}))
    }
}
