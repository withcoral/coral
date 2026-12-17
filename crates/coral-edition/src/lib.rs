//! The Edition a Coral deployment runs as, and the check an Enterprise
//! Feature makes before it works.
//!
//! This crate owns the Edition's type and its check. What sets the Edition,
//! such as a License or a managed cloud control plane, lives elsewhere and
//! plugs in as an [`EditionSource`]. Startup hands the source the License and
//! the Marketplace Agreement the deployment configures, once, through
//! [`EditionCheck::apply_license_sources`] (or
//! configures `[cloud]` through [`EditionCheck::configure_cloud`]), and a
//! periodic pass asks it, through [`EditionCheck::recheck_license`], whether
//! Coral may keep running: an Evaluation License stops Coral when it expires.
//! Another checks the Marketplace Agreement again each hour, through
//! [`EditionCheck::recheck_agreement`].
//! An Enterprise Feature still asks [`EditionCheck::is_enabled`] each time it
//! is used, not once at startup.
//!
//! A launching binary registers the Enterprise Features it contains as
//! [`EnterpriseFeatures`], and [`EditionInspection::report`] says what state each
//! is in, for Reef to show.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use url::Url;

mod contract_ends;
mod marketplace;

pub use contract_ends::{AGREEMENT_RECHECK_INTERVAL, ContractEnds, ContractKey};
pub use marketplace::{AwsMarketplace, LicenseSources, Marketplace, MarketplaceCheck, ProductId};

/// Whether a deployment runs as the Community Edition or the Enterprise
/// Edition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Edition {
    /// No Enterprise Feature works. Every build starts here.
    #[default]
    Community,
    /// Enterprise Features granted to the deployment work.
    Enterprise,
}

impl Edition {
    /// The Edition's stable lowercase name, for logs and telemetry.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Community => "community",
            Self::Enterprise => "enterprise",
        }
    }
}

impl fmt::Display for Edition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The Edition and enabled Enterprise Features of a `[cloud]` deployment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CloudEdition {
    edition: Edition,
    features: BTreeSet<String>,
}

impl CloudEdition {
    /// `edition`, with `features` enabled while `edition` is
    /// [`Edition::Enterprise`].
    #[must_use]
    pub fn new(edition: Edition, features: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            edition,
            features: features.into_iter().map(Into::into).collect(),
        }
    }

    /// The Edition this state grants.
    #[must_use]
    pub const fn edition(&self) -> Edition {
        self.edition
    }

    /// Whether `feature` works in this state. [`Edition::Community`] enables
    /// no Enterprise Feature.
    #[must_use]
    pub fn feature_state(&self, feature: EnterpriseFeatureId) -> FeatureState {
        if self.edition == Edition::Enterprise && self.features.contains(feature.as_str()) {
            FeatureState::Enabled
        } else {
            FeatureState::NeedsEnterprise
        }
    }
}

/// Decides the deployment's Edition and which Enterprise Features work each
/// time it is asked.
#[async_trait::async_trait]
pub trait EditionSource: Send + Sync {
    /// The Edition right now.
    fn edition(&self) -> Edition;

    /// Whether `feature` works right now.
    ///
    /// By default, [`Edition::Enterprise`] enables every feature and
    /// [`Edition::Community`] enables none.
    fn feature_state(&self, feature: EnterpriseFeatureId) -> FeatureState {
        let _ = feature;
        match self.edition() {
            Edition::Community => FeatureState::NeedsEnterprise,
            Edition::Enterprise => FeatureState::Enabled,
        }
    }

    /// The Edition and each feature's state at one moment.
    ///
    /// By default, asks [`Self::edition`] and [`Self::feature_state`] for each
    /// feature. A source whose state changes under a lock overrides this to
    /// read both under one hold.
    fn report(&self, features: &[EnterpriseFeature]) -> EditionReport {
        EditionReport::from_features(self.edition(), features, |id| self.feature_state(id))
    }

    /// Takes the License and the Marketplace Agreement the deployment
    /// configures, once at startup and before anything asks for the
    /// Edition, and returns what startup should log about them.
    ///
    /// `today` is the UTC date startup read from its clock. Only an
    /// Evaluation License, and the warning that a License or a contract ends
    /// soon, are decided with it (ADR 0038).
    ///
    /// The default is a source that reads neither: it keeps its Edition,
    /// warns that it ignores each one configured, and calls no marketplace.
    ///
    /// # Errors
    ///
    /// Returns [`LicenseRefusal`] when Coral must not start with `sources`.
    async fn apply_license_sources(
        &self,
        sources: LicenseSources<'_>,
        today: chrono::NaiveDate,
    ) -> Result<Vec<LicenseNotice>, LicenseRefusal> {
        let _ = today;
        let license = sources.license.map(|_| {
            LicenseNotice::warning(
                "This build reads no License, so it ignores the configured License.",
            )
        });
        let marketplace = sources.marketplace.map(|_| {
            LicenseNotice::warning(
                "This build reads no Marketplace Agreement, so it ignores the configured one.",
            )
        });
        Ok(license.into_iter().chain(marketplace).collect())
    }

    /// Whether Coral may keep running with the License it started with, on
    /// `today`, the UTC date a periodic pass read from the clock.
    ///
    /// The default is a build that reads no License: it always may.
    ///
    /// # Errors
    ///
    /// Returns [`LicenseRefusal`] when Coral must stop, such as when an
    /// Evaluation License has expired.
    fn recheck_license(&self, today: chrono::NaiveDate) -> Result<(), LicenseRefusal> {
        let _ = today;
        Ok(())
    }

    /// Checks the Marketplace Agreement Coral started on again, while Coral
    /// runs, and returns what to log. A periodic pass calls it each
    /// [`AGREEMENT_RECHECK_INTERVAL`] in every Coral Instance; one of them
    /// claims the check and calls the marketplace, and the others do
    /// nothing. A check
    /// never changes the Edition: a running Coral never stops or drops to
    /// Community because a check fails.
    ///
    /// `now` is the instant the pass read from its clock: it dates the
    /// claim on the check and the warning that the end is near.
    ///
    /// The default is a source that started on no agreement: it does
    /// nothing.
    async fn recheck_agreement(&self, now: coral_db::UnixNanos) -> Vec<LicenseNotice> {
        let _ = now;
        Vec::new()
    }

    /// Configures `[cloud]` at startup with control-plane endpoint `url` and
    /// any `initial` cached state.
    ///
    /// The default is a source that ignores `[cloud]`, keeping fixed
    /// [`Edition::Community`] builds unchanged (ADR 0033).
    ///
    /// # Errors
    ///
    /// Returns [`LicenseRefusal`] when Coral must not start with `url`.
    fn configure_cloud(
        &self,
        url: &Url,
        initial: Option<CloudEdition>,
    ) -> Result<(), LicenseRefusal> {
        let _ = (url, initial);
        Ok(())
    }

    /// Updates the `[cloud]` Edition and active feature set while Coral runs.
    ///
    /// The default is a source that ignores `[cloud]`, keeping fixed
    /// [`Edition::Community`] builds unchanged (ADR 0033).
    fn set_cloud_edition(&self, state: CloudEdition) {
        let _ = state;
    }
}

/// How loudly startup logs a [`LicenseNotice`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoticeLevel {
    /// What the License set.
    Info,
    /// Something the operator should act on.
    Warning,
}

/// One line startup logs about the configured License.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LicenseNotice {
    /// How loudly to log it.
    pub level: NoticeLevel,
    /// The line, for people to read.
    pub message: String,
}

impl LicenseNotice {
    /// A line that says what the License set.
    #[must_use]
    pub fn info(message: impl Into<String>) -> Self {
        Self {
            level: NoticeLevel::Info,
            message: message.into(),
        }
    }

    /// A line the operator should act on.
    #[must_use]
    pub fn warning(message: impl Into<String>) -> Self {
        Self {
            level: NoticeLevel::Warning,
            message: message.into(),
        }
    }
}

/// Why Coral must not start, or stops, with the configured License or `[cloud]`
/// source. It says what is wrong and what the operator can do about it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LicenseRefusal(String);

impl LicenseRefusal {
    /// A refusal that says `message`.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for LicenseRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LicenseRefusal {}

/// A fixed Edition is its own source.
impl EditionSource for Edition {
    fn edition(&self) -> Edition {
        *self
    }
}

/// A shared handle on the deployment's [`EditionSource`].
///
/// The default always answers [`Edition::Community`].
#[derive(Clone)]
pub struct EditionCheck(Arc<dyn EditionSource>);

impl EditionCheck {
    /// Asks `source` for the Edition on every check.
    #[must_use]
    pub fn new(source: Arc<dyn EditionSource>) -> Self {
        Self(source)
    }

    /// The Edition right now.
    #[must_use]
    pub fn current(&self) -> Edition {
        self.0.edition()
    }

    /// Hands the source the License and the Marketplace Agreement the
    /// deployment configures, once at startup. See [`EditionSource::apply_license_sources`].
    ///
    /// # Errors
    ///
    /// Returns [`LicenseRefusal`] when Coral must not start with `sources`.
    pub async fn apply_license_sources(
        &self,
        sources: LicenseSources<'_>,
        today: chrono::NaiveDate,
    ) -> Result<Vec<LicenseNotice>, LicenseRefusal> {
        self.0.apply_license_sources(sources, today).await
    }

    /// Whether Coral may keep running with its License on `today`. See
    /// [`EditionSource::recheck_license`].
    ///
    /// # Errors
    ///
    /// Returns [`LicenseRefusal`] when Coral must stop.
    pub fn recheck_license(&self, today: chrono::NaiveDate) -> Result<(), LicenseRefusal> {
        self.0.recheck_license(today)
    }

    /// Checks the Marketplace Agreement Coral started on again. See
    /// [`EditionSource::recheck_agreement`].
    pub async fn recheck_agreement(&self, now: coral_db::UnixNanos) -> Vec<LicenseNotice> {
        self.0.recheck_agreement(now).await
    }

    /// Whether `feature` works right now.
    #[must_use]
    pub fn feature_state(&self, feature: EnterpriseFeatureId) -> FeatureState {
        self.0.feature_state(feature)
    }

    /// Whether `feature` is enabled right now.
    #[must_use]
    pub fn is_enabled(&self, feature: EnterpriseFeatureId) -> bool {
        self.feature_state(feature) == FeatureState::Enabled
    }

    /// Configures `[cloud]` at startup with control-plane endpoint `url` and
    /// any `initial` cached state. See [`EditionSource::configure_cloud`].
    ///
    /// # Errors
    ///
    /// Returns [`LicenseRefusal`] when Coral must not start with `url`.
    pub fn configure_cloud(
        &self,
        url: &Url,
        initial: Option<CloudEdition>,
    ) -> Result<(), LicenseRefusal> {
        self.0.configure_cloud(url, initial)
    }

    /// Updates the `[cloud]` Edition and active feature set while Coral runs.
    /// See [`EditionSource::set_cloud_edition`].
    pub fn set_cloud_edition(&self, state: CloudEdition) {
        self.0.set_cloud_edition(state);
    }

    fn report(&self, features: &[EnterpriseFeature]) -> EditionReport {
        self.0.report(features)
    }
}

/// The deployment's Edition beside the Enterprise Features the launching
/// binary registers, for the private API to report.
#[derive(Clone, Debug, Default)]
pub struct EditionInspection {
    check: EditionCheck,
    features: EnterpriseFeatures,
}

impl EditionInspection {
    /// Reports `features` in the Edition `check` decides.
    #[must_use]
    pub const fn new(check: EditionCheck, features: EnterpriseFeatures) -> Self {
        Self { check, features }
    }

    /// The Edition right now, and the state of each registered feature in it.
    #[must_use]
    pub fn report(&self) -> EditionReport {
        self.check.report(&self.features.0)
    }
}

/// The stable name code gives an Enterprise Feature. Reef finds a feature
/// by it, so it never changes once a release reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EnterpriseFeatureId(&'static str);

impl EnterpriseFeatureId {
    /// The id `id`, in lowercase words joined by hyphens.
    #[must_use]
    pub const fn new(id: &'static str) -> Self {
        Self(id)
    }

    /// The id as the private API reports it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

impl fmt::Display for EnterpriseFeatureId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl From<EnterpriseFeatureId> for String {
    fn from(id: EnterpriseFeatureId) -> Self {
        id.0.to_owned()
    }
}

/// An Enterprise Feature a build contains, as people see it named.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnterpriseFeature {
    id: EnterpriseFeatureId,
    display_name: &'static str,
}

impl EnterpriseFeature {
    /// A feature that `id` names for code and `display_name` names for
    /// people.
    #[must_use]
    pub const fn new(id: EnterpriseFeatureId, display_name: &'static str) -> Self {
        Self { id, display_name }
    }

    /// The feature's stable id.
    #[must_use]
    pub const fn id(&self) -> EnterpriseFeatureId {
        self.id
    }

    /// The name people read.
    #[must_use]
    pub const fn display_name(&self) -> &'static str {
        self.display_name
    }
}

/// The Enterprise Features a launching binary registers. Core registers
/// none, so a source build does not know they exist (ADR 0033).
#[derive(Clone, Debug, Default)]
pub struct EnterpriseFeatures(Vec<EnterpriseFeature>);

impl EnterpriseFeatures {
    /// Adds a feature. A later feature with the same id replaces the
    /// earlier one.
    #[must_use]
    pub fn with(mut self, feature: EnterpriseFeature) -> Self {
        self.0.retain(|other| other.id != feature.id);
        self.0.push(feature);
        self
    }
}

/// Whether an Enterprise Feature works right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeatureState {
    /// The feature is enabled, so it works.
    Enabled,
    /// The feature is not enabled, so it fails closed.
    NeedsEnterprise,
}

/// The Edition at one moment, and each registered feature's state in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditionReport {
    /// The Edition when asked.
    pub edition: Edition,
    /// Each registered feature, in the order registered, with its state.
    pub features: Vec<(EnterpriseFeature, FeatureState)>,
}

impl EditionReport {
    /// Builds a report for `edition` by asking `feature_state` for each of
    /// `features` in registration order.
    #[must_use]
    pub fn from_features(
        edition: Edition,
        features: &[EnterpriseFeature],
        mut feature_state: impl FnMut(EnterpriseFeatureId) -> FeatureState,
    ) -> Self {
        Self {
            edition,
            features: features
                .iter()
                .map(|feature| (feature.clone(), feature_state(feature.id())))
                .collect(),
        }
    }
}

impl Default for EditionCheck {
    fn default() -> Self {
        Self::new(Arc::new(Edition::Community))
    }
}

impl fmt::Debug for EditionCheck {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("EditionCheck")
            .field(&self.current())
            .finish()
    }
}

/// Sources a test drives.
#[cfg(any(test, feature = "test-fixtures"))]
pub mod test_fixtures {
    use std::sync::{PoisonError, RwLock};

    use super::{
        CloudEdition, Edition, EditionReport, EditionSource, EnterpriseFeature,
        EnterpriseFeatureId, FeatureState,
    };

    #[derive(Debug)]
    enum State {
        All(Edition),
        Cloud(CloudEdition),
    }

    impl State {
        const fn edition(&self) -> Edition {
            match self {
                Self::All(edition) => *edition,
                Self::Cloud(state) => state.edition(),
            }
        }

        fn feature_state(&self, feature: EnterpriseFeatureId) -> FeatureState {
            match self {
                Self::All(Edition::Community) => FeatureState::NeedsEnterprise,
                Self::All(Edition::Enterprise) => FeatureState::Enabled,
                Self::Cloud(state) => state.feature_state(feature),
            }
        }
    }

    impl Default for State {
        fn default() -> Self {
            Self::All(Edition::Community)
        }
    }

    /// An Edition a test changes while Coral runs, as a License or `[cloud]`
    /// can.
    #[derive(Debug, Default)]
    pub struct SwitchedEdition(RwLock<State>);

    impl SwitchedEdition {
        /// Makes the Edition `edition`, enabling every feature while
        /// [`Edition::Enterprise`] and none while [`Edition::Community`].
        pub fn set(&self, edition: Edition) {
            *self.0.write().unwrap_or_else(PoisonError::into_inner) = State::All(edition);
        }
    }

    impl EditionSource for SwitchedEdition {
        fn edition(&self) -> Edition {
            self.0
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .edition()
        }

        fn feature_state(&self, feature: EnterpriseFeatureId) -> FeatureState {
            self.0
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .feature_state(feature)
        }

        fn report(&self, features: &[EnterpriseFeature]) -> EditionReport {
            let state = self.0.read().unwrap_or_else(PoisonError::into_inner);
            EditionReport::from_features(state.edition(), features, |id| state.feature_state(id))
        }

        fn configure_cloud(
            &self,
            _url: &url::Url,
            initial: Option<CloudEdition>,
        ) -> Result<(), super::LicenseRefusal> {
            *self.0.write().unwrap_or_else(PoisonError::into_inner) =
                State::Cloud(initial.unwrap_or_default());
            Ok(())
        }

        fn set_cloud_edition(&self, state: CloudEdition) {
            *self.0.write().unwrap_or_else(PoisonError::into_inner) = State::Cloud(state);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_fixtures::SwitchedEdition;
    use super::*;
    use coral_credentials::Secret;

    fn id(id: &'static str) -> EnterpriseFeatureId {
        EnterpriseFeatureId::new(id)
    }

    #[test]
    fn check_answers_what_its_source_says() {
        for (check, expected) in [
            (EditionCheck::default(), Edition::Community),
            (
                EditionCheck::new(Arc::new(Edition::Community)),
                Edition::Community,
            ),
            (
                EditionCheck::new(Arc::new(Edition::Enterprise)),
                Edition::Enterprise,
            ),
        ] {
            assert_eq!(check.current(), expected);
            assert_eq!(
                check.is_enabled(id("example")),
                expected == Edition::Enterprise
            );
        }
    }

    #[tokio::test]
    async fn a_source_that_reads_no_license_keeps_its_edition() {
        let today = chrono::NaiveDate::from_ymd_opt(2026, 11, 18).expect("date");
        for (license, warns) in [(None, false), (Some("v4.public.anything"), true)] {
            let license = license.map(|text: &str| Secret::new(text.to_owned()).expect("secret"));
            let check = EditionCheck::default();
            let sources = LicenseSources {
                license: license.as_ref(),
                marketplace: None,
            };
            let notices = check
                .apply_license_sources(sources, today)
                .await
                .expect("never refused");
            check.recheck_license(today).expect("never stops Coral");
            assert_eq!(check.current(), Edition::Community);
            assert_eq!(
                notices
                    .iter()
                    .any(|notice| notice.level == NoticeLevel::Warning),
                warns,
                "{license:?}"
            );
        }
    }

    #[test]
    fn each_feature_follows_the_edition_when_asked() {
        let switch = Arc::new(SwitchedEdition::default());
        let check = EditionCheck::new(Arc::clone(&switch) as Arc<dyn EditionSource>);
        let inspection = EditionInspection::new(
            check,
            EnterpriseFeatures::default()
                .with(EnterpriseFeature::new(id("one"), "One"))
                .with(EnterpriseFeature::new(id("two"), "Two"))
                // A later registration under the same id replaces the earlier one.
                .with(EnterpriseFeature::new(id("one"), "One again")),
        );

        for (edition, state) in [
            (Edition::Community, FeatureState::NeedsEnterprise),
            (Edition::Enterprise, FeatureState::Enabled),
            (Edition::Community, FeatureState::NeedsEnterprise),
        ] {
            switch.set(edition);
            let report = inspection.report();
            assert_eq!(report.edition, edition);
            assert_eq!(
                report
                    .features
                    .iter()
                    .map(|(feature, state)| (feature.id(), feature.display_name(), *state))
                    .collect::<Vec<_>>(),
                [(id("two"), "Two", state), (id("one"), "One again", state)]
            );
        }
    }

    #[test]
    fn a_build_that_registers_nothing_reports_community_alone() {
        let report = EditionInspection::default().report();
        assert_eq!(report.edition, Edition::Community);
        assert_eq!(report.features, []);
    }

    #[test]
    fn check_follows_a_source_that_changes() {
        let switch = Arc::new(SwitchedEdition::default());
        let check = EditionCheck::new(Arc::clone(&switch) as Arc<dyn EditionSource>);
        assert!(!check.is_enabled(id("one")));

        switch.set(Edition::Enterprise);
        assert!(check.is_enabled(id("one")));

        switch.set(Edition::Community);
        assert!(!check.is_enabled(id("one")));
    }

    #[test]
    fn report_and_check_enable_only_the_granted_feature_subset() {
        let switch = Arc::new(SwitchedEdition::default());
        let check = EditionCheck::new(Arc::clone(&switch) as Arc<dyn EditionSource>);
        let inspection = EditionInspection::new(
            check.clone(),
            EnterpriseFeatures::default()
                .with(EnterpriseFeature::new(id("one"), "One"))
                .with(EnterpriseFeature::new(id("two"), "Two")),
        );

        check.set_cloud_edition(CloudEdition::new(Edition::Enterprise, ["one"]));
        assert_eq!(check.current(), Edition::Enterprise);
        assert!(check.is_enabled(id("one")));
        assert!(!check.is_enabled(id("two")));
        assert_eq!(
            inspection.report(),
            EditionReport {
                edition: Edition::Enterprise,
                features: vec![
                    (
                        EnterpriseFeature::new(id("one"), "One"),
                        FeatureState::Enabled
                    ),
                    (
                        EnterpriseFeature::new(id("two"), "Two"),
                        FeatureState::NeedsEnterprise
                    ),
                ],
            }
        );

        check.set_cloud_edition(CloudEdition::new(Edition::Community, ["one"]));
        assert_eq!(check.current(), Edition::Community);
        assert!(!check.is_enabled(id("one")));
        assert_eq!(
            inspection.report().features,
            vec![
                (
                    EnterpriseFeature::new(id("one"), "One"),
                    FeatureState::NeedsEnterprise
                ),
                (
                    EnterpriseFeature::new(id("two"), "Two"),
                    FeatureState::NeedsEnterprise
                ),
            ]
        );
    }

    #[test]
    fn a_fixed_community_source_ignores_cloud_grants() {
        let check = EditionCheck::default();
        let url = url::Url::parse("https://api.withcoral.com/internal/v1/cell").expect("url");
        check
            .configure_cloud(&url, Some(CloudEdition::new(Edition::Enterprise, ["one"])))
            .expect("community source accepts cloud configuration as a no-op");
        assert_eq!(check.current(), Edition::Community);
        assert!(!check.is_enabled(id("one")));

        check.set_cloud_edition(CloudEdition::new(Edition::Enterprise, ["one"]));
        assert_eq!(check.current(), Edition::Community);
        assert!(!check.is_enabled(id("one")));
    }
}
