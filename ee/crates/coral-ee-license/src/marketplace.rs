// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! A Marketplace Agreement as an Edition source, beside the License.
//!
//! A check asks the marketplace for the agreement's end and saves it for
//! every Coral Instance. An agreement covers a build as a Commercial License
//! does: when the build's Release Date is on or before the end's UTC date
//! (ADR 0038). When the check fails, Coral starts on the saved end if it
//! covers the build, and otherwise refuses to start with the reason the
//! check failed. What differs between marketplaces is only the check, the
//! settings it reads and what the agreement is called; AWS Marketplace's are
//! in [`aws`].

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use coral_db::UnixNanos;
use coral_edition::{ContractEnds, ContractKey, LicenseNotice, Marketplace, MarketplaceCheck};

use crate::{Build, EXPIRY_WARNING};

mod aws;

/// The waits before each retry of a checkout that another Coral Instance
/// may have held the unit for.
pub(crate) const CHECKOUT_RETRIES: [Duration; 3] = [
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
];

/// What one marketplace calls its agreement, and the section of
/// `config.toml` that turns its check on, for what Coral logs and refuses.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Listing {
    pub(crate) agreement: &'static str,
    pub(crate) section: &'static str,
}

/// The words for a marketplace this build does not know.
const UNKNOWN: Listing = Listing {
    agreement: "Marketplace Agreement",
    section: "its section",
};

/// Why a check found no end. Each marketplace's check adds its own variant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CheckFailure {
    /// This build cannot check an agreement from that marketplace.
    UnknownMarketplace,
    /// AWS Marketplace's check failed.
    Aws(aws::Failure),
}

impl fmt::Display for CheckFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownMarketplace => {
                f.write_str("This build cannot check an agreement from that marketplace.")
            }
            Self::Aws(failure) => failure.fmt(f),
        }
    }
}

/// What the last check saved, when the check now fails and it does not
/// cover this build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SavedEnd {
    /// No check has saved an end, or the settings are refused before one
    /// is read.
    Missing,
    /// The saved end is before this build's Release Date.
    Before(NaiveDate),
    /// The database did not answer the read.
    Unreadable(String),
}

/// Why a Marketplace Agreement does not cover this build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MarketplaceRefusal {
    /// The check failed, and no saved end covers this build.
    Unchecked {
        listing: &'static Listing,
        failure: CheckFailure,
        saved: SavedEnd,
    },
    /// The agreement ended before this build was released.
    Ended {
        listing: &'static Listing,
        end: NaiveDate,
        release_date: NaiveDate,
    },
}

impl fmt::Display for MarketplaceRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let listing = match self {
            Self::Unchecked {
                listing,
                failure,
                saved,
            } => {
                write!(
                    f,
                    "Coral could not check the {}. {failure} ",
                    listing.agreement
                )?;
                match saved {
                    SavedEnd::Missing => {}
                    SavedEnd::Before(saved) => write!(
                        f,
                        "The last check found that it ends on {saved}, before this build was \
                         released. "
                    )?,
                    SavedEnd::Unreadable(error) => {
                        write!(f, "Coral could not read the end it saved either: {error}. ")?;
                    }
                }
                listing
            }
            Self::Ended {
                listing,
                end,
                release_date,
            } => {
                write!(
                    f,
                    "The {} ended on {end}, and this build was released on {release_date}, so \
                     Coral does not start. Run a build released on or before {end}, or renew \
                     the agreement. ",
                    listing.agreement
                )?;
                listing
            }
        };
        write!(
            f,
            "If Coral may not call the marketplace, ask Coral for a direct contract and a \
             License. To run as the Community Edition, remove {} from config.toml.",
            listing.section
        )
    }
}

/// The UTC date of `instant`.
fn utc_date(instant: UnixNanos) -> NaiveDate {
    DateTime::<Utc>::from_timestamp_nanos(instant.get()).date_naive()
}

/// Checks the Marketplace Agreement `check` names, and decides whether it
/// covers `build` on `today`.
pub(crate) async fn decide_agreement(
    check: MarketplaceCheck,
    build: Build,
    today: NaiveDate,
    retries: &[Duration],
) -> Result<Vec<LicenseNotice>, MarketplaceRefusal> {
    let MarketplaceCheck {
        marketplace,
        ends,
        policy,
        clock,
    } = check;
    // The one place each marketplace's check plugs in.
    let (listing, contract, manager) = match marketplace {
        Marketplace::Aws {
            settings,
            environment,
        } => (
            &aws::LISTING,
            aws::contract(&settings.product_id),
            aws::LicenseManager::new(settings, &environment, policy, clock.clone(), build),
        ),
        _ => {
            return Err(MarketplaceRefusal::Unchecked {
                listing: &UNKNOWN,
                failure: CheckFailure::UnknownMarketplace,
                saved: SavedEnd::Missing,
            });
        }
    };
    let release_date = build.release_date();
    let mut notices = Vec::new();
    let result = match manager {
        Ok(manager) => check_with_retries(&manager, retries).await,
        Err(failure) if failure.is_refused_setting() => {
            return Err(MarketplaceRefusal::Unchecked {
                listing,
                failure: CheckFailure::Aws(failure),
                saved: SavedEnd::Missing,
            });
        }
        Err(failure) => Err(failure),
    };
    let end = match result {
        Ok(agreement) => {
            if let Err(failure) = agreement.check_in {
                notices.push(LicenseNotice::warning(format!(
                    "Coral could not check the license's unit back in, so other Coral \
                     Instances cannot check it out for up to 60 minutes. {failure}"
                )));
            }
            if let Err(error) = ends.save(&contract, agreement.end).await {
                notices.push(LicenseNotice::warning(format!(
                    "Coral could not save the {}'s end for other Coral Instances: {error}",
                    listing.agreement
                )));
            }
            utc_date(agreement.end)
        }
        Err(failure) => {
            saved_end(
                listing,
                &ends,
                &contract,
                CheckFailure::Aws(failure),
                release_date,
                &mut notices,
            )
            .await?
        }
    };
    if release_date > end {
        return Err(MarketplaceRefusal::Ended {
            listing,
            end,
            release_date,
        });
    }
    notices.insert(
        0,
        LicenseNotice::info(format!(
            "The {} sets the Enterprise Edition. It ends on {end}: updates are covered until \
             {end}.",
            listing.agreement
        )),
    );
    if today >= end - EXPIRY_WARNING {
        notices.push(LicenseNotice::warning(format!(
            "Builds released after {end} will not start with this {}. Renew the agreement \
             before you upgrade to one.",
            listing.agreement
        )));
    }
    Ok(notices)
}

/// The end the last check saved for `contract`, when it covers a build
/// released on `release_date`, with a warning that this check failed with
/// `failure`. Otherwise, the refusal that names `failure`.
async fn saved_end(
    listing: &'static Listing,
    ends: &ContractEnds,
    contract: &ContractKey,
    failure: CheckFailure,
    release_date: NaiveDate,
    notices: &mut Vec<LicenseNotice>,
) -> Result<NaiveDate, MarketplaceRefusal> {
    let refusal = |failure, saved| MarketplaceRefusal::Unchecked {
        listing,
        failure,
        saved,
    };
    match ends.read(contract).await {
        Ok(Some(end)) if release_date <= utc_date(end) => {
            notices.push(LicenseNotice::warning(format!(
                "Coral could not check the {}, so it starts on the end the last check saved. \
                 {failure}",
                listing.agreement
            )));
            Ok(utc_date(end))
        }
        Ok(Some(end)) => Err(refusal(failure, SavedEnd::Before(utc_date(end)))),
        Ok(None) => Err(refusal(failure, SavedEnd::Missing)),
        Err(error) => Err(refusal(failure, SavedEnd::Unreadable(error.to_string()))),
    }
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
