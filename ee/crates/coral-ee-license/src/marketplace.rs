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

/// What the license says of its agreement.
pub(crate) struct Terms {
    /// The agreement's end.
    pub(crate) end: UnixNanos,
    /// The agreement's ID, when the license names one Coral reads. An
    /// operator gives it to support.
    pub(crate) id: Option<String>,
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
        failure: aws::Failure,
        saved: SavedEnd,
    },
    /// The agreement ended before this build was released.
    Ended {
        listing: &'static Listing,
        end: NaiveDate,
        release_date: NaiveDate,
    },
}

impl MarketplaceRefusal {
    /// Whether the settings themselves are refused: an operator's mistake,
    /// which a covering License must not hide.
    pub(crate) const fn is_refused_setting(&self) -> bool {
        matches!(self, Self::Unchecked { failure, .. } if failure.is_refused_setting())
    }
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

/// What a running Coral needs to check the agreement it started on again.
pub(crate) struct Recheck {
    listing: &'static Listing,
    contract: ContractKey,
    manager: aws::LicenseManager,
    ends: ContractEnds,
}

/// Checks the Marketplace Agreement `check` names, and decides whether it
/// covers `build` on `today`. When it does, it also gives what a running
/// Coral needs to check the agreement again, unless Coral could not set up
/// the calls.
pub(crate) async fn decide_agreement(
    check: MarketplaceCheck,
    build: Build,
    today: NaiveDate,
    retries: &[Duration],
) -> Result<(Vec<LicenseNotice>, Option<Recheck>), MarketplaceRefusal> {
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
            aws::LicenseManager::new(settings, &environment, policy, clock, build),
        ),
    };
    let release_date = build.release_date();
    let mut notices = Vec::new();
    let result = match &manager {
        Ok(manager) => {
            check_and_save(manager, retries, listing, &ends, &contract, &mut notices).await
        }
        Err(failure) => Err(failure.clone()),
    };
    let (end, id) = match result {
        Ok(Terms { end, id }) => (utc_date(end), id),
        // With refused settings, no end sets the Edition, saved or not.
        Err(failure) if failure.is_refused_setting() => {
            return Err(MarketplaceRefusal::Unchecked {
                listing,
                failure,
                saved: SavedEnd::Missing,
            });
        }
        Err(failure) => {
            let (end, warning) =
                saved_end(listing, &ends, &contract, failure, release_date).await?;
            notices.push(warning);
            (end, None)
        }
    };
    if release_date > end {
        return Err(MarketplaceRefusal::Ended {
            listing,
            end,
            release_date,
        });
    }
    // Only a check that passed knows the agreement's ID.
    let id_suffix = id.map_or_else(String::new, |id| format!(" {id}"));
    notices.insert(
        0,
        LicenseNotice::info(format!(
            "The {}{id_suffix} sets the Enterprise Edition. It ends on {end}: updates are covered \
             until {end}.",
            listing.agreement
        )),
    );
    notices.extend(ending_soon(listing, end, today));
    let recheck = manager.ok().map(|manager| Recheck {
        listing,
        contract,
        manager,
        ends,
    });
    Ok((notices, recheck))
}

impl Recheck {
    /// Checks the agreement again, if no other Coral Instance has claimed
    /// this period's check, and returns what to log. Whatever it finds, the
    /// Edition stays as it is. The Coral Instance that claims the check
    /// warns when the end, as checked or else as saved, is near; the others
    /// log nothing. `now` dates the claim and the warning; `retries` are the
    /// waits before each retry of a checkout while the unit may be held.
    pub(crate) async fn run(&self, now: UnixNanos, retries: &[Duration]) -> Vec<LicenseNotice> {
        let mut notices = Vec::new();
        match self.ends.claim_check(&self.contract, now).await {
            Ok(true) => {}
            // Another Coral Instance checks this period.
            Ok(false) => return notices,
            Err(error) => {
                notices.push(LicenseNotice::warning(format!(
                    "Coral could not claim the check of the {}, so it does not check it this \
                     time: {error}",
                    self.listing.agreement
                )));
                return notices;
            }
        }
        let checked = check_and_save(
            &self.manager,
            retries,
            self.listing,
            &self.ends,
            &self.contract,
            &mut notices,
        )
        .await;
        let end = match checked {
            Ok(terms) => Some(terms.end),
            Err(failure) => {
                notices.push(LicenseNotice::warning(format!(
                    "Coral could not check the {} again. It keeps the Enterprise Edition, and \
                     checks again in an hour. {failure}",
                    self.listing.agreement
                )));
                self.saved_end(&mut notices).await
            }
        };
        if let Some(end) = end {
            notices.extend(ending_soon(self.listing, utc_date(end), utc_date(now)));
        }
        notices
    }

    /// The end the last check saved, or `None` with a warning in `notices`
    /// when the database did not answer.
    async fn saved_end(&self, notices: &mut Vec<LicenseNotice>) -> Option<UnixNanos> {
        self.ends
            .read(&self.contract)
            .await
            .unwrap_or_else(|error| {
                notices.push(LicenseNotice::warning(format!(
                    "Coral could not read the {}'s saved end: {error}",
                    self.listing.agreement
                )));
                None
            })
    }
}

/// Checks the agreement with the marketplace, warns in `notices` of a unit
/// that did not go back, and saves the end for every Coral Instance. The
/// agreement's terms, or why the check failed.
async fn check_and_save(
    manager: &aws::LicenseManager,
    retries: &[Duration],
    listing: &Listing,
    ends: &ContractEnds,
    contract: &ContractKey,
    notices: &mut Vec<LicenseNotice>,
) -> Result<Terms, aws::Failure> {
    let agreement = check_with_retries(manager, retries).await?;
    // A unit that did not go back is worth its warning whatever else failed.
    notices.extend(unit_held(agreement.check_in));
    let terms = agreement.terms?;
    if let Err(error) = ends.save(contract, terms.end).await {
        notices.push(LicenseNotice::warning(format!(
            "Coral could not save the {}'s end for other Coral Instances: {error}",
            listing.agreement
        )));
    }
    Ok(terms)
}

/// The warning that the license's unit did not go back, if it did not.
fn unit_held(check_in: Result<(), aws::Failure>) -> Option<LicenseNotice> {
    check_in.err().map(|failure| {
        LicenseNotice::warning(format!(
            "Coral could not check the license's unit back in, so other Coral Instances \
             cannot check it out for up to 60 minutes. {failure}"
        ))
    })
}

/// The warning to renew, from [`EXPIRY_WARNING`] before `end`.
fn ending_soon(listing: &Listing, end: NaiveDate, today: NaiveDate) -> Option<LicenseNotice> {
    (today >= end - EXPIRY_WARNING).then(|| {
        LicenseNotice::warning(format!(
            "Builds released after {end} will not start with this {}. Renew the agreement \
             before you upgrade to one.",
            listing.agreement
        ))
    })
}

/// The end the last check saved for `contract`, when it covers a build
/// released on `release_date`, with a warning that this check failed with
/// `failure`. Otherwise, the refusal that names `failure`.
async fn saved_end(
    listing: &'static Listing,
    ends: &ContractEnds,
    contract: &ContractKey,
    failure: aws::Failure,
    release_date: NaiveDate,
) -> Result<(NaiveDate, LicenseNotice), MarketplaceRefusal> {
    let refusal = |failure, saved| MarketplaceRefusal::Unchecked {
        listing,
        failure,
        saved,
    };
    match ends.read(contract).await {
        Ok(Some(end)) if release_date <= utc_date(end) => Ok((
            utc_date(end),
            LicenseNotice::warning(format!(
                "Coral could not check the {}, so it starts on the end the last check saved. \
                 {failure}",
                listing.agreement
            )),
        )),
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
