//! Notification core reconciliation pass (ADR 0048).
//!
//! Compares each subscribed User's current Required Actions against the stored
//! Required Action Notifications table, delivers new active notifications at
//! least once through each Notification Subscription's channel, clears rows
//! whose Required Action left the queue, and deletes rows once their underlying
//! request is terminal.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use coral_db::{Transaction, UnixNanos};
use coral_run::{RequiredActionRequest, RunModule, UserRequiredAction};
use coral_workspace::UserId;
use uuid::Uuid;

use crate::channel::{NotificationChannel, SubscriptionTarget};
use crate::payload::NotificationSummary;
use crate::repository::{self, DeliveryState, NotificationDelivery, RequiredActionNotification};
use crate::{Error, NotificationModule};

/// How long one sender holds a `'sending'` delivery claim before another pass
/// may reclaim it after a crash.
pub const DELIVERY_CLAIM_TTL: Duration = Duration::from_secs(30);

/// Least time between two notification passes driven by the change signal,
/// keeping bursty commits from triggering more than one read per second.
pub const NOTIFICATION_PASS_MIN_GAP: Duration = Duration::from_secs(1);

/// Cadence backstop for the notification pass when no change signal arrives.
pub const NOTIFICATION_PASS_CADENCE: Duration = Duration::from_secs(15);

/// Source of current Required Actions and request liveness read by the pass.
#[async_trait::async_trait]
pub trait RequiredActionSource: Send + Sync {
    /// Reads the current Required Actions visible to `users` inside `tx`.
    async fn required_actions_for_users_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        users: &[UserId],
    ) -> Result<Vec<UserRequiredAction>, Error>;

    /// Returns the subset of `requests` whose underlying request is still
    /// non-terminal inside `tx`.
    async fn non_terminal_required_actions_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        requests: &[RequiredActionRequest],
    ) -> Result<HashSet<RequiredActionRequest>, Error>;
}

#[async_trait::async_trait]
impl RequiredActionSource for RunModule {
    async fn required_actions_for_users_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        users: &[UserId],
    ) -> Result<Vec<UserRequiredAction>, Error> {
        Ok(self
            .required_actions_for_users_in_transaction(tx, users)
            .await?)
    }

    async fn non_terminal_required_actions_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        requests: &[RequiredActionRequest],
    ) -> Result<HashSet<RequiredActionRequest>, Error> {
        Ok(self
            .non_terminal_required_actions_in_transaction(tx, requests)
            .await?)
    }
}

type NotificationKey = (UserId, RequiredActionRequest);

struct PassState<'a> {
    subscriptions_by_user: HashMap<UserId, Vec<SubscriptionTarget>>,
    subscriptions_by_id: HashMap<String, SubscriptionTarget>,
    notifications: HashMap<NotificationKey, RequiredActionNotification>,
    deliveries: HashMap<(String, String), NotificationDelivery>,
    current_actions: Vec<UserRequiredAction>,
    channels: HashMap<&'static str, &'a Arc<dyn NotificationChannel>>,
    now: UnixNanos,
}

impl NotificationModule {
    /// Runs one reconciliation pass at `now`: records newly sighted Required
    /// Actions, delivers each active notification to every eligible
    /// Notification Subscription, clears rows whose Required Action left a
    /// User's queue, and deletes rows whose underlying request is terminal.
    ///
    /// # Errors
    /// Returns persistence or Required Action read failures. Per-subscription
    /// channel delivery failures are logged and left un-marked so a later pass
    /// retries with the same `notification_id`.
    pub async fn deliver_required_actions(
        &self,
        source: &dyn RequiredActionSource,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let Some(mut state) = self.read_pass_state(source, now).await? else {
            return Ok(());
        };

        let current_keys = self.record_newly_sighted_actions(&mut state).await?;
        self.deliver_active_actions(&state).await?;
        self.clear_and_prune_absent_notifications(source, &state, &current_keys)
            .await
    }

    async fn read_pass_state(
        &self,
        source: &dyn RequiredActionSource,
        now: UnixNanos,
    ) -> Result<Option<PassState<'_>>, Error> {
        let mut tx = self.database().begin_read_snapshot().await?;
        let subscriptions = repository::list_all_subscriptions(&mut tx).await?;
        let stored_notifications = repository::list_all_notifications(&mut tx).await?;
        if subscriptions.is_empty() && stored_notifications.is_empty() {
            tx.commit().await?;
            return Ok(None);
        }
        let stored_deliveries = repository::list_all_deliveries(&mut tx).await?;

        let mut subscriptions_by_user: HashMap<UserId, Vec<SubscriptionTarget>> = HashMap::new();
        let mut subscriptions_by_id: HashMap<String, SubscriptionTarget> = HashMap::new();
        for target in subscriptions {
            subscriptions_by_id.insert(target.subscription_id.clone(), target.clone());
            subscriptions_by_user
                .entry(target.user_id.clone())
                .or_default()
                .push(target);
        }

        let subscribed_users: Vec<UserId> = subscriptions_by_user.keys().cloned().collect();
        let current_actions = if subscribed_users.is_empty() {
            Vec::new()
        } else {
            source
                .required_actions_for_users_in_transaction(&mut tx, &subscribed_users)
                .await?
        };
        tx.commit().await?;

        let notifications = stored_notifications
            .into_iter()
            .map(|notification| {
                (
                    (notification.user_id.clone(), notification.request.clone()),
                    notification,
                )
            })
            .collect();

        let deliveries = stored_deliveries
            .into_iter()
            .map(|delivery| {
                (
                    (
                        delivery.notification_id.clone(),
                        delivery.subscription_id.clone(),
                    ),
                    delivery,
                )
            })
            .collect();

        let channels = self
            .channels()
            .iter()
            .map(|channel| (channel.channel_kind(), channel))
            .collect();

        Ok(Some(PassState {
            subscriptions_by_user,
            subscriptions_by_id,
            notifications,
            deliveries,
            current_actions,
            channels,
            now,
        }))
    }

    async fn record_newly_sighted_actions(
        &self,
        state: &mut PassState<'_>,
    ) -> Result<HashSet<NotificationKey>, Error> {
        let mut current_keys = HashSet::with_capacity(state.current_actions.len());
        let mut missing = Vec::new();
        for action in &state.current_actions {
            let key = (action.user_id.clone(), action.request.clone());
            if current_keys.insert(key.clone()) && !state.notifications.contains_key(&key) {
                missing.push(key);
            }
        }
        if missing.is_empty() {
            return Ok(current_keys);
        }

        let mut tx = self.database().begin().await?;
        for (user_id, request) in &missing {
            let candidate = RequiredActionNotification {
                notification_id: Uuid::new_v4().to_string(),
                user_id: user_id.clone(),
                request: request.clone(),
                first_seen_at: state.now,
                cleared_at: None,
            };
            repository::insert_notification_if_absent(&mut tx, &candidate).await?;
            let canonical = repository::find_notification(&mut tx, user_id, request)
                .await?
                .ok_or(Error::CorruptData("notification row missing after insert"))?;
            state
                .notifications
                .insert((user_id.clone(), request.clone()), canonical);
        }
        tx.commit().await?;
        Ok(current_keys)
    }

    async fn deliver_active_actions(&self, state: &PassState<'_>) -> Result<(), Error> {
        for action in &state.current_actions {
            let key = (action.user_id.clone(), action.request.clone());
            let Some(notification) = state.notifications.get(&key) else {
                continue;
            };
            if notification.cleared_at.is_some() {
                continue;
            }
            let Some(subscriptions) = state.subscriptions_by_user.get(&action.user_id) else {
                continue;
            };
            let summary = NotificationSummary::from_required_action(
                notification.notification_id.clone(),
                action,
            );

            for subscription in subscriptions {
                // A Notification Subscription receives only Required Actions first seen
                // after it was turned on.
                if notification.first_seen_at < subscription.created_at {
                    continue;
                }
                let Some(channel) = state.channels.get(subscription.channel.as_str()) else {
                    continue;
                };
                if let Some(existing) = state.deliveries.get(&(
                    notification.notification_id.clone(),
                    subscription.subscription_id.clone(),
                )) && is_delivered_or_claimed(existing.state, state.now)
                {
                    continue;
                }

                self.deliver_one(channel.as_ref(), subscription, &summary, state.now)
                    .await?;
            }
        }
        Ok(())
    }

    async fn deliver_one(
        &self,
        channel: &dyn NotificationChannel,
        subscription: &SubscriptionTarget,
        summary: &NotificationSummary,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let claim_token = Uuid::new_v4().to_string();
        let claim_expires_at = now.saturating_add(DELIVERY_CLAIM_TTL);
        let mut tx = self.database().begin().await?;
        let claimed = repository::try_claim_delivery(
            &mut tx,
            &summary.notification_id,
            &subscription.subscription_id,
            &claim_token,
            claim_expires_at,
            now,
        )
        .await?;
        tx.commit().await?;
        if !claimed {
            return Ok(());
        }

        match channel.show(subscription, summary, now).await {
            Ok(()) => {
                let mut tx = self.database().begin().await?;
                repository::mark_delivery_sent(
                    &mut tx,
                    &summary.notification_id,
                    &subscription.subscription_id,
                    now,
                )
                .await?;
                tx.commit().await?;
            }
            Err(error) => {
                tracing::warn!(
                    error.type = coral_telemetry::safe::kind(error.code()),
                    "required action notification delivery failed; will retry on a later pass"
                );
                let mut tx = self.database().begin().await?;
                repository::release_delivery_claim(
                    &mut tx,
                    &summary.notification_id,
                    &subscription.subscription_id,
                    &claim_token,
                )
                .await?;
                tx.commit().await?;
            }
        }
        Ok(())
    }

    async fn clear_and_prune_absent_notifications(
        &self,
        source: &dyn RequiredActionSource,
        state: &PassState<'_>,
        current_keys: &HashSet<NotificationKey>,
    ) -> Result<(), Error> {
        let absent: Vec<(&NotificationKey, &RequiredActionNotification)> = state
            .notifications
            .iter()
            .filter(|(key, _notification)| !current_keys.contains(*key))
            .collect();
        if absent.is_empty() {
            return Ok(());
        }

        let mut deliveries_by_notification: HashMap<&str, Vec<&NotificationDelivery>> =
            HashMap::new();
        for delivery in state.deliveries.values() {
            deliveries_by_notification
                .entry(delivery.notification_id.as_str())
                .or_default()
                .push(delivery);
        }

        let mut fully_cleared: HashSet<&str> = HashSet::with_capacity(absent.len());
        for (_key, notification) in &absent {
            let sent_deliveries = deliveries_by_notification
                .get(notification.notification_id.as_str())
                .map_or(&[][..], Vec::as_slice);
            if self
                .clear_notification_deliveries(state, notification, sent_deliveries)
                .await?
            {
                fully_cleared.insert(notification.notification_id.as_str());
            }
            if notification.cleared_at.is_none() {
                let mut tx = self.database().begin().await?;
                repository::mark_notification_cleared(
                    &mut tx,
                    &notification.notification_id,
                    state.now,
                )
                .await?;
                tx.commit().await?;
            }
        }

        // Delete notification rows only once their underlying request is terminal
        // and every live subscription has been cleared.
        let mut distinct_requests = Vec::new();
        let mut seen_requests = HashSet::new();
        for ((_user, request), _notification) in &absent {
            if seen_requests.insert(request.clone()) {
                distinct_requests.push(request.clone());
            }
        }
        let mut tx = self.database().begin_read_snapshot().await?;
        let non_terminal = source
            .non_terminal_required_actions_in_transaction(&mut tx, &distinct_requests)
            .await?;
        tx.commit().await?;

        let terminal_ids: Vec<String> = absent
            .iter()
            .filter(|((_user, request), notification)| {
                !non_terminal.contains(request)
                    && fully_cleared.contains(notification.notification_id.as_str())
            })
            .map(|(_key, notification)| notification.notification_id.clone())
            .collect();
        if !terminal_ids.is_empty() {
            let mut tx = self.database().begin().await?;
            repository::delete_notifications(&mut tx, &terminal_ids).await?;
            tx.commit().await?;
        }
        Ok(())
    }

    async fn clear_notification_deliveries(
        &self,
        state: &PassState<'_>,
        notification: &RequiredActionNotification,
        deliveries: &[&NotificationDelivery],
    ) -> Result<bool, Error> {
        let mut all_cleared = true;
        for delivery in deliveries {
            if delivery.state != DeliveryState::Sent || delivery.cleared_at.is_some() {
                continue;
            }
            let Some(subscription) = state.subscriptions_by_id.get(&delivery.subscription_id)
            else {
                continue;
            };
            let Some(channel) = state.channels.get(subscription.channel.as_str()) else {
                continue;
            };
            match channel
                .clear(subscription, &notification.notification_id, state.now)
                .await
            {
                Ok(()) => {
                    let mut tx = self.database().begin().await?;
                    repository::mark_delivery_cleared(
                        &mut tx,
                        &notification.notification_id,
                        &subscription.subscription_id,
                        state.now,
                    )
                    .await?;
                    tx.commit().await?;
                }
                Err(error) => {
                    all_cleared = false;
                    tracing::warn!(
                        error.type = coral_telemetry::safe::kind(error.code()),
                        "clearing required action notification failed"
                    );
                }
            }
        }
        Ok(all_cleared)
    }
}

fn is_delivered_or_claimed(state: DeliveryState, now: UnixNanos) -> bool {
    match state {
        DeliveryState::Sent => true,
        DeliveryState::Sending { claim_expires_at } => {
            claim_expires_at.is_some_and(|expires| expires > now)
        }
    }
}
