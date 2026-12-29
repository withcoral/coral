use super::status::{self, invalid, safe_status};
use super::{GrpcServices, management as wire};
use coral_cloud::{
    CloudBilling, CloudCollectionMethod, CloudError, CloudModule, CloudSubscriptionState,
    ExecutionsPausedReason,
};
use tonic::{Code, Request, Response, Status};

pub(super) const fn paused_reason(
    reason: Option<ExecutionsPausedReason>,
) -> wire::CloudExecutionsPausedReason {
    match reason {
        None => wire::CloudExecutionsPausedReason::Unspecified,
        Some(ExecutionsPausedReason::PaymentRequired) => {
            wire::CloudExecutionsPausedReason::PaymentRequired
        }
        Some(ExecutionsPausedReason::SpendLimitReached) => {
            wire::CloudExecutionsPausedReason::SpendLimitReached
        }
    }
}

const fn subscription_state(state: CloudSubscriptionState) -> wire::CloudSubscriptionState {
    match state {
        CloudSubscriptionState::Trialing => wire::CloudSubscriptionState::Trialing,
        CloudSubscriptionState::Active => wire::CloudSubscriptionState::Active,
        CloudSubscriptionState::PastDue => wire::CloudSubscriptionState::PastDue,
        CloudSubscriptionState::Unpaid => wire::CloudSubscriptionState::Unpaid,
        CloudSubscriptionState::Canceled => wire::CloudSubscriptionState::Canceled,
        CloudSubscriptionState::Exempt => wire::CloudSubscriptionState::Exempt,
    }
}

const fn collection_method(method: CloudCollectionMethod) -> wire::CloudCollectionMethod {
    match method {
        CloudCollectionMethod::ChargeAutomatically => {
            wire::CloudCollectionMethod::ChargeAutomatically
        }
        CloudCollectionMethod::SendInvoice => wire::CloudCollectionMethod::SendInvoice,
    }
}

fn billing_wire(summary: CloudBilling) -> wire::CloudBilling {
    let display = summary.display;
    wire::CloudBilling {
        display: Some(wire::CloudBillingDisplay {
            scheduled_change: display.scheduled_change.unwrap_or_default(),
            overage_rate: display.overage_rate.unwrap_or_default(),
            plans: display
                .plans
                .into_iter()
                .map(|plan| wire::CloudBillingOption {
                    name: plan.name,
                    price: plan.price,
                    cadence: plan.cadence,
                    allowance: plan.allowance,
                    lead: plan.lead,
                    highlights: plan.highlights,
                    current: plan.current,
                    contact_sales: plan.contact_sales,
                    comparison: plan.comparison.map(|terms| wire::CloudBillingComparison {
                        period: terms.period,
                        savings: terms.savings.unwrap_or_default(),
                        name: terms.name,
                        price: terms.price,
                        unit: terms.unit,
                        billing: terms.billing,
                    }),
                    change: plan.change.map(|change| wire::CloudBillingChange {
                        id: change.id,
                        label: change.label,
                        confirmation: change.confirmation,
                        primary: change.primary,
                    }),
                })
                .collect(),
            portal_label: display.portal_label.unwrap_or_default(),
            can_set_spend_limit: display.can_set_spend_limit,
        }),
        state: subscription_state(summary.state).into(),
        trial_ends_at: summary.trial_ends_at.unwrap_or_default(),
        current_period_start: summary.current_period_start,
        current_period_end: summary.current_period_end,
        collection_method: collection_method(summary.collection_method).into(),
        executions: Some(wire::CloudExecutionUsage {
            used: summary.executions.used,
            included: summary.executions.included,
            estimated_overage_cents: summary.executions.estimated_overage_cents,
        }),
        monthly_spend_limit_cents: summary.monthly_spend_limit_cents,
        executions_paused_reason: paused_reason(summary.grant.executions_paused_reason).into(),
    }
}

fn error(error: &CloudError) -> Status {
    match error {
        CloudError::PermissionDenied => status::permission_denied(),
        CloudError::InvalidInput(_) => invalid(),
        CloudError::Conflict => safe_status(Code::FailedPrecondition, "CLOUD_BILLING_CONFLICT"),
        CloudError::RateLimited => safe_status(Code::ResourceExhausted, "CLOUD_RATE_LIMITED"),
        CloudError::ControlPlaneUnavailable
        | CloudError::Unavailable
        | CloudError::CorruptData(_)
        | CloudError::Database(_) => status::unavailable(),
    }
}

impl GrpcServices {
    fn require_cloud(&self) -> Result<&CloudModule, Status> {
        self.cloud
            .as_ref()
            .ok_or_else(|| safe_status(Code::Unimplemented, "UNIMPLEMENTED"))
    }
}

#[tonic::async_trait]
impl wire::cloud_service_server::CloudService for GrpcServices {
    async fn get_cloud_billing(
        &self,
        request: Request<wire::GetCloudBillingRequest>,
    ) -> Result<Response<wire::CloudBilling>, Status> {
        let actor = self.management_user(&request).await?;
        let cloud = self.require_cloud()?;
        let summary = cloud
            .billing(&actor)
            .await
            .map_err(|failure| error(&failure))?;
        Ok(Response::new(billing_wire(summary)))
    }

    async fn switch_cloud_plan(
        &self,
        request: Request<wire::SwitchCloudPlanRequest>,
    ) -> Result<Response<wire::CloudBilling>, Status> {
        let actor = self.management_user(&request).await?;
        let cloud = self.require_cloud()?;
        let summary = cloud
            .switch_plan(&actor, &request.get_ref().change_id)
            .await
            .map_err(|failure| error(&failure))?;
        Ok(Response::new(billing_wire(summary)))
    }

    async fn set_cloud_spend_limit(
        &self,
        request: Request<wire::SetCloudSpendLimitRequest>,
    ) -> Result<Response<wire::CloudBilling>, Status> {
        let actor = self.management_user(&request).await?;
        let cloud = self.require_cloud()?;
        let limit = request.get_ref().monthly_spend_limit_cents;
        let summary = cloud
            .set_spend_limit(&actor, limit)
            .await
            .map_err(|failure| error(&failure))?;
        Ok(Response::new(billing_wire(summary)))
    }

    async fn create_cloud_billing_portal_session(
        &self,
        request: Request<wire::CreateCloudBillingPortalSessionRequest>,
    ) -> Result<Response<wire::CreateCloudBillingPortalSessionResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let cloud = self.require_cloud()?;
        let url = cloud
            .open_billing_portal(&actor, &request.get_ref().return_url)
            .await
            .map_err(|failure| error(&failure))?;
        Ok(Response::new(
            wire::CreateCloudBillingPortalSessionResponse { url },
        ))
    }

    async fn delete_cloud_organization(
        &self,
        request: Request<wire::DeleteCloudOrganizationRequest>,
    ) -> Result<Response<wire::DeleteCloudOrganizationResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let cloud = self.require_cloud()?;
        cloud
            .delete_organization(&actor, &request.get_ref().confirm_name)
            .await
            .map_err(|failure| error(&failure))?;
        Ok(Response::new(wire::DeleteCloudOrganizationResponse {}))
    }
}
