//! What startup hands an [`EditionSource`](crate::EditionSource): the
//! License and the Marketplace Agreement the deployment configures.

use std::sync::Arc;

use coral_credentials::Secret;
use url::Url;

use crate::ContractEnds;

/// The sources of the Edition a self-hosted deployment configures in
/// `[license]`. Either may be absent.
#[derive(Default)]
pub struct LicenseSources<'a> {
    /// The License, from `key` or `key_env`.
    pub license: Option<&'a Secret>,
    /// The Marketplace Agreement to check, from a section such as
    /// `[license.aws_marketplace]`.
    pub marketplace: Option<MarketplaceCheck>,
}

/// A Marketplace Agreement to check at startup, and what the check needs to
/// reach the marketplace and keep what it learns.
pub struct MarketplaceCheck {
    /// The marketplace, and how to reach it.
    pub marketplace: Marketplace,
    /// Where the contract's end is saved, for every Coral Instance to read.
    pub ends: ContractEnds,
    /// The outbound policy every call to the marketplace goes through.
    pub policy: coral_outbound::DestinationPolicy,
    /// The clock that dates each call and each saved end.
    pub clock: Arc<dyn coral_db::Clock>,
}

/// The marketplace a deployment bought the Enterprise Edition through.
#[non_exhaustive]
pub enum Marketplace {
    /// AWS Marketplace, whose agreements AWS License Manager holds.
    Aws {
        /// The `[license.aws_marketplace]` settings.
        settings: AwsMarketplace,
        /// The environment AWS credential lookup reads.
        environment: coral_aws::Environment,
    },
}

/// The `[license.aws_marketplace]` settings, checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AwsMarketplace {
    /// The listing's product ID.
    pub product_id: ProductId,
    /// The region Coral runs in, where it calls License Manager.
    pub region: coral_aws::Region,
    /// License Manager's origin, in place of the region's. For tests.
    pub endpoint: Option<Url>,
}

/// An AWS Marketplace product ID, such as `prod-q653n3a26keu6`: `prod-` and
/// lowercase letters and digits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProductId(String);

impl ProductId {
    /// `value`, trimmed, as a product ID, or `None` when it does not have a
    /// product ID's shape.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        let value = value.trim();
        value
            .strip_prefix("prod-")
            .is_some_and(|rest| {
                !rest.is_empty()
                    && rest
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            })
            .then(|| Self(value.to_owned()))
    }

    /// The product ID as AWS writes it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ProductId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
