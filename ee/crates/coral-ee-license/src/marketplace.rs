// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! A marketplace contract as an Edition source, beside the License.
//!
//! A check asks the marketplace for the agreement's end and saves it for
//! every Coral Instance. A contract covers a build as a Commercial License
//! does: when the build's Release Date is on or before the end's UTC date
//! (ADR 0038). When the check fails, Coral starts on the saved end if it
//! covers the build, and otherwise refuses to start with the reason the
//! check failed. What differs between marketplaces is only the check; AWS
//! Marketplace's is in [`aws`].

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use coral_db::UnixNanos;
use coral_edition::{LicenseNotice, Marketplace, MarketplaceCheck};

use crate::EXPIRY_WARNING;

mod aws;

/// The waits before each retry of a checkout that another Coral Instance
/// may have held the unit for.
pub(crate) const CHECKOUT_RETRIES: [Duration; 3] = [
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
];

/// Why a marketplace contract does not cover this build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MarketplaceRefusal {
    /// The check failed, and no saved end covers this build.
    Unchecked {
        failure: String,
        saved: Option<NaiveDate>,
    },
    /// The agreement ended before this build was released.
    Ended {
        end: NaiveDate,
        release_date: NaiveDate,
    },
}

impl fmt::Display for MarketplaceRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let remove = "To run as the Community Edition, remove [license.aws_marketplace] from \
                      config.toml.";
        match self {
            Self::Unchecked { failure, saved } => {
                write!(
                    f,
                    "Coral could not check the AWS Marketplace Agreement. {failure} "
                )?;
                if let Some(saved) = saved {
                    write!(
                        f,
                        "The last check found that it ends on {saved}, before this build was \
                         released. "
                    )?;
                }
                write!(
                    f,
                    "If Coral may not call AWS, ask Coral for a direct contract and a License. \
                     {remove}"
                )
            }
            Self::Ended { end, release_date } => write!(
                f,
                "The AWS Marketplace Agreement ended on {end}, and this build was released on \
                 {release_date}, so Coral does not start. Run a build released on or before \
                 {end}, or renew the agreement. {remove}"
            ),
        }
    }
}

/// Checks the contract `check` names, and decides whether it covers a build
/// released on `release_date`, on `today`.
pub(crate) async fn decide(
    check: MarketplaceCheck,
    release_date: NaiveDate,
    today: NaiveDate,
    retries: &[Duration],
) -> Result<Vec<LicenseNotice>, MarketplaceRefusal> {
    let MarketplaceCheck {
        marketplace,
        ends,
        policy,
        clock,
    } = check;
    let Marketplace::Aws {
        settings,
        environment,
    } = marketplace
    else {
        return Err(MarketplaceRefusal::Unchecked {
            failure: "This build cannot check a contract from that marketplace.".to_owned(),
            saved: None,
        });
    };
    let contract = aws::contract(&settings.product_id);
    let mut notices = Vec::new();
    let result = match aws::LicenseManager::new(settings, &environment, policy, clock.clone()) {
        Ok(manager) => check_with_retries(&manager, retries).await,
        Err(failure) => Err(failure),
    };
    let end =
        match result {
            Ok(agreement) => {
                if let Err(failure) = agreement.check_in {
                    notices.push(LicenseNotice::warning(format!(
                    "Coral could not check the license's unit back in, so other Coral Instances \
                     cannot check it out for up to 60 minutes. {failure}"
                )));
                }
                let end = agreement.end;
                if let Some(nanos) = end.timestamp_nanos_opt()
                    && let Err(error) = ends
                        .save(&contract, UnixNanos::new(nanos), clock.now())
                        .await
                {
                    notices.push(LicenseNotice::warning(format!(
                        "Coral could not save the AWS Marketplace Agreement's end for other Coral \
                     Instances: {error}"
                    )));
                }
                end.date_naive()
            }
            Err(failure) => {
                let saved =
                    ends.read(&contract).await.ok().flatten().map(|nanos| {
                        DateTime::<Utc>::from_timestamp_nanos(nanos.get()).date_naive()
                    });
                match saved {
                    Some(end) if release_date <= end => {
                        notices.push(LicenseNotice::warning(format!(
                            "Coral could not check the AWS Marketplace Agreement, so it starts on \
                         the end the last check saved. {failure}"
                        )));
                        end
                    }
                    _ => {
                        return Err(MarketplaceRefusal::Unchecked {
                            failure: failure.to_string(),
                            saved,
                        });
                    }
                }
            }
        };
    if release_date > end {
        return Err(MarketplaceRefusal::Ended { end, release_date });
    }
    notices.insert(
        0,
        LicenseNotice::info(format!(
            "The AWS Marketplace Agreement sets the Enterprise Edition. It ends on {end}: \
             updates are covered until {end}."
        )),
    );
    if today >= end - EXPIRY_WARNING {
        notices.push(LicenseNotice::warning(format!(
            "Builds released after {end} will not start with this AWS Marketplace Agreement. \
             Renew the agreement before you upgrade to one."
        )));
    }
    Ok(notices)
}

/// Checks once, and again after each wait in `retries` while the failure
/// may be another Coral Instance holding the unit.
async fn check_with_retries(
    manager: &aws::LicenseManager,
    retries: &[Duration],
) -> Result<aws::Agreement, aws::Failure> {
    let mut waits = retries.iter();
    loop {
        match manager.check().await {
            Err(failure) if failure.may_be_held() => match waits.next() {
                Some(wait) => tokio::time::sleep(*wait).await,
                None => return Err(failure),
            },
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests;
