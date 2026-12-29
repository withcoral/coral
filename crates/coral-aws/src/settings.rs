//! The settings an identity is built from, parsed by its caller.
//!
//! An operator may paste a credential into the wrong setting, so no error
//! repeats a value: each names its setting and a reason.

/// Why a setting is unusable. Boot stops on any of these.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SettingsError {
    /// `account_id` is not a 12-digit AWS account ID.
    #[error("account_id must be a 12-digit AWS account ID")]
    AccountId,
    /// `region` is empty or not a region name.
    #[error("region must be an AWS region name, such as eu-west-2")]
    Region,
    /// `profile` is given but blank.
    #[error("profile must not be empty")]
    Profile,
    /// `role_arn` is not the ARN of an IAM role.
    #[error("role_arn must be the ARN of an IAM role")]
    RoleArn,
    /// `role_arn` names a role in another account than `account_id`.
    #[error("role_arn must name a role in the account account_id names")]
    RoleInAnotherAccount,
    /// `coral-<name>` is not a valid role session name.
    #[error(
        "the name must be at most 58 characters of letters, digits and +=,.@_- to name a role session"
    )]
    SessionName,
    /// The `HTTPS_PROXY` environment variable is not a proxy URL.
    #[error("HTTPS_PROXY must be an http or https URL")]
    HttpsProxy,
    /// The `ALL_PROXY` environment variable, used without `HTTPS_PROXY`, is
    /// not a proxy URL.
    #[error("ALL_PROXY must be an http or https URL")]
    AllProxy,
}

impl SettingsError {
    /// The setting at fault, as an operator writes it.
    #[must_use]
    pub const fn field(self) -> &'static str {
        match self {
            Self::AccountId => "account_id",
            Self::Region => "region",
            Self::Profile => "profile",
            Self::RoleArn | Self::RoleInAnotherAccount => "role_arn",
            Self::SessionName => "name",
            Self::HttpsProxy => "HTTPS_PROXY",
            Self::AllProxy => "ALL_PROXY",
        }
    }
}

/// One identity's checked settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// The account the credentials must be in, or `None` for any account.
    pub(crate) aws_account_id: Option<String>,
    pub(crate) region: String,
    pub(crate) profile: Option<String>,
    pub(crate) role_arn: Option<String>,
}

impl Settings {
    /// Checks the settings.
    ///
    /// - `aws_account_id`: the account Coral expects its credentials to be
    ///   in, which the `account_id` setting names.
    /// - `region`: the region to sign for and to reach STS in.
    /// - `profile`: a profile in the AWS config file. Without one, the
    ///   default chain finds the credentials.
    /// - `role_arn`: a role to assume on top of those credentials. It must be
    ///   in `aws_account_id`.
    ///
    /// # Errors
    /// Returns the first unusable setting.
    pub fn new(
        aws_account_id: &str,
        region: &str,
        profile: Option<&str>,
        role_arn: Option<&str>,
    ) -> Result<Self, SettingsError> {
        if !is_account_id(aws_account_id) {
            return Err(SettingsError::AccountId);
        }
        if !is_region(region) {
            return Err(SettingsError::Region);
        }
        let profile = profile.map(str::trim);
        if profile.is_some_and(str::is_empty) {
            return Err(SettingsError::Profile);
        }
        if let Some(role_arn) = role_arn
            && role_account(role_arn).ok_or(SettingsError::RoleArn)? != aws_account_id
        {
            return Err(SettingsError::RoleInAnotherAccount);
        }
        Ok(Self {
            aws_account_id: Some(aws_account_id.to_owned()),
            region: region.to_owned(),
            profile: profile.map(str::to_owned),
            role_arn: role_arn.map(str::to_owned),
        })
    }

    /// Settings for credentials in any account, from the default chain, in
    /// `region`. Signing asks STS nothing: for a caller, such as AWS License
    /// Manager's check, that has no account to name, because AWS decides by
    /// the caller's account itself.
    #[must_use]
    pub fn in_any_account(region: &Region) -> Self {
        Self {
            aws_account_id: None,
            region: region.0.clone(),
            profile: None,
            role_arn: None,
        }
    }
}

/// An AWS region's name, checked for its shape, such as `eu-west-2`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region(String);

impl Region {
    /// `value`, trimmed, as a region.
    ///
    /// # Errors
    /// Returns [`SettingsError::Region`] when `value` is not a region name.
    pub fn parse(value: &str) -> Result<Self, SettingsError> {
        let value = value.trim();
        if is_region(value) {
            Ok(Self(value.to_owned()))
        } else {
            Err(SettingsError::Region)
        }
    }

    /// The region's name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The origin of AWS's `service` endpoint in the region, in the `aws`,
    /// `aws-cn` and `aws-us-gov` partitions, such as
    /// `https://secretsmanager.eu-west-2.amazonaws.com/`. `None` in an
    /// isolated partition or the European Sovereign Cloud, whose endpoints
    /// have other domains.
    #[must_use]
    pub fn endpoint(&self, service: &str) -> Option<String> {
        let mut parts = self.0.split('-');
        let (Some(area), Some(location)) = (parts.next(), parts.next()) else {
            return None;
        };
        if location.starts_with("iso") || area == "eusc" {
            return None;
        }
        let domain = if area == "cn" {
            "amazonaws.com.cn"
        } else {
            "amazonaws.com"
        };
        Some(format!("https://{service}.{}.{domain}/", self.0))
    }
}

/// The bare error code in an AWS error type, which may carry a namespace
/// before `#` and a URL after `:`.
#[must_use]
pub fn error_code(error_type: &str) -> &str {
    let code = error_type.rsplit('#').next().unwrap_or(error_type);
    code.split(':').next().unwrap_or(code)
}

impl std::fmt::Display for Region {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether `value` has a region's shape: lowercase letters and digits in
/// two or more parts joined by `-`, such as `eu-west-2`.
fn is_region(value: &str) -> bool {
    let parts: Vec<&str> = value.split('-').collect();
    parts.len() >= 2
        && parts.iter().all(|part| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        })
}

/// Whether `value` is an IAM role's path and name: a name of up to 64
/// letters, digits and `+=,.@_-`, after an optional path of printable ASCII
/// without spaces.
fn is_role_path_and_name(value: &str) -> bool {
    let (path, name) = value.rsplit_once('/').unwrap_or(("", value));
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "+=,.@_-".contains(c))
        && path.chars().all(|c| c.is_ascii_graphic())
}

fn is_account_id(value: &str) -> bool {
    value.len() == 12 && value.bytes().all(|b| b.is_ascii_digit())
}

/// The account of an IAM role ARN, `arn:<partition>:iam::<account>:role/<name>`.
fn role_account(arn: &str) -> Option<&str> {
    let mut parts = arn.splitn(6, ':');
    let (Some("arn"), Some(partition), Some("iam"), Some(""), Some(account), Some(resource)) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return None;
    };
    let name = resource.strip_prefix("role/")?;
    let valid =
        partition.starts_with("aws") && is_account_id(account) && is_role_path_and_name(name);
    valid.then_some(account)
}

/// The role session name for the identity called `name`.
pub(crate) fn session_name(name: &str) -> Result<String, SettingsError> {
    let valid = !name.is_empty()
        && name.len() <= 58
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "+=,.@_-".contains(c));
    if valid {
        Ok(format!("coral-{name}"))
    } else {
        Err(SettingsError::SessionName)
    }
}
