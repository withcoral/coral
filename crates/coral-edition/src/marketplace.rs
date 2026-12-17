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
    /// AWS Marketplace, whose contract AWS License Manager holds.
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
    /// The listing's product ID, such as `prod-q653n3a26keu6`.
    pub product_id: String,
    /// The region Coral runs in, where it calls License Manager.
    pub region: String,
    /// License Manager's origin, in place of the region's. For tests.
    pub endpoint: Option<Url>,
}
