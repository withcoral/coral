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
pub(crate) struct Listing {
    pub(crate) agreement: &'static str,
    pub(crate) section: &'static str,
}

/// The words for a marketplace this build does not know.
const UNKNOWN: Listing = Listing {
    agreement: "Marketplace Agreement",
    section: "its section",
};

/// Why a Marketplace Agreement does not cover this build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MarketplaceRefusal {
    /// The check failed, and no saved end covers this build.
    Unchecked {
        listing: &'static str,
        section: &'static str,
        failure: String,
        saved: Option<NaiveDate>,
    },
    /// The agreement ended before this build was released.
    Ended {
        listing: &'static str,
        section: &'static str,
        end: NaiveDate,
        release_date: NaiveDate,
    },
}

impl MarketplaceRefusal {
    fn unchecked(listing: &Listing, failure: String, saved: Option<NaiveDate>) -> Self {
        Self::Unchecked {
            listing: listing.agreement,
            section: listing.section,
            failure,
            saved,
        }
    }
}

impl fmt::Display for MarketplaceRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unchecked {
                listing,
                section,
                failure,
                saved,
            } => {
                write!(f, "Coral could not check the {listing}. {failure} ")?;
                if let Some(saved) = saved {
                    write!(
                        f,
                        "The last check found that it ends on {saved}, before this build was \
                         released. "
                    )?;
                }
                write!(
                    f,
                    "If Coral may not call the marketplace, ask Coral for a direct contract and \
                     a License. To run as the Community Edition, remove {section} from \
                     config.toml."
                )
            }
            Self::Ended {
                listing,
                section,
                end,
                release_date,
            } => write!(
                f,
                "The {listing} ended on {end}, and this build was released on {release_date}, \
                 so Coral does not start. Run a build released on or before {end}, or renew the \
                 agreement. To run as the Community Edition, remove {section} from config.toml."
            ),
        }
    }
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
            return Err(MarketplaceRefusal::unchecked(
                &UNKNOWN,
                "This build cannot check an agreement from that marketplace.".to_owned(),
                None,
            ));
        }
    };
    let release_date = build.release_date();
    let mut notices = Vec::new();
    let result = match manager {
        Ok(manager) => check_with_retries(&manager, retries).await,
        Err(failure) if failure.is_refused_setting() => {
            return Err(MarketplaceRefusal::unchecked(
                listing,
                failure.to_string(),
                None,
            ));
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
            let end = agreement.end;
            if let Some(nanos) = end.timestamp_nanos_opt()
                && let Err(error) = ends.save(&contract, UnixNanos::new(nanos)).await
            {
                notices.push(LicenseNotice::warning(format!(
                    "Coral could not save the {}'s end for other Coral Instances: {error}",
                    listing.agreement
                )));
            }
            end.date_naive()
        }
        Err(failure) => {
            saved_end(
                listing,
                &ends,
                &contract,
                &failure,
                release_date,
                &mut notices,
            )
            .await?
        }
    };
    if release_date > end {
        return Err(MarketplaceRefusal::Ended {
            listing: listing.agreement,
            section: listing.section,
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
    listing: &Listing,
    ends: &ContractEnds,
    contract: &ContractKey,
    failure: &aws::Failure,
    release_date: NaiveDate,
    notices: &mut Vec<LicenseNotice>,
) -> Result<NaiveDate, MarketplaceRefusal> {
    let saved = ends
        .read(contract)
        .await
        .map_err(|error| {
            MarketplaceRefusal::unchecked(
                listing,
                format!("{failure} Coral could not read the end it saved either: {error}"),
                None,
            )
        })?
        .map(|nanos| DateTime::<Utc>::from_timestamp_nanos(nanos.get()).date_naive());
    match saved {
        Some(end) if release_date <= end => {
            notices.push(LicenseNotice::warning(format!(
                "Coral could not check the {}, so it starts on the end the last check saved. \
                 {failure}",
                listing.agreement
            )));
            Ok(end)
        }
        _ => Err(MarketplaceRefusal::unchecked(
            listing,
            failure.to_string(),
            saved,
        )),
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
