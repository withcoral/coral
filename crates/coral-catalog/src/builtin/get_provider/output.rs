//! A Provider Configuration as `getProvider` returns it: the shapes the
//! `addProvider` input takes, and the facts Coral set itself, converted
//! explicitly from Coral's configuration types. Coral's stored configuration
//! encoding never becomes the Program contract, and no output carries a fixed
//! credential value.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::Serialize;

use super::super::provider_input::{ClientAuthentication, Pkce, ScopeFormat};
use crate::{
    AuthenticationConfiguration, CredentialSource, HeaderBinding, OAuthClientBootstrap,
    OAuthClientPolicy,
};

/// What a credential part or header names.
const FIELD_DESCRIPTION: &str = "A field from credentialFields.";
/// An MCP server's authorization server, which only discovery sets.
const ISSUER_DESCRIPTION: &str = "The MCP server's authorization server, which Coral discovered. \
     addProvider does not take it.";
/// An MCP server's resource indicator, which only discovery sets.
const RESOURCE_DESCRIPTION: &str = "The MCP server's resource indicator, which Coral discovered. \
     addProvider does not take it.";

/// Where Coral last read a Provider from. An uploaded document reads without
/// its content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[schemars(
    rename = "PublishedProviderSource",
    deny_unknown_fields,
    description = "Where Coral last read the provider from."
)]
pub enum ProviderSourceOutput {
    /// An uploaded OpenAPI document.
    #[schemars(description = "An uploaded OpenAPI document. Coral does not return the document.")]
    OpenapiDocument,
    /// An OpenAPI document's web URL.
    #[schemars(description = "")]
    OpenapiUrl {
        /// The URL.
        #[schemars(description = "The URL of the OpenAPI document.")]
        url: String,
    },
    /// A Streamable HTTP MCP server's web URL.
    #[schemars(description = "")]
    McpUrl {
        /// The URL.
        #[schemars(description = "The URL of the Streamable HTTP MCP server.")]
        url: String,
    },
}

/// The authentication method and its non-secret settings. MCP issuer and
/// resource come from discovery, so a Program reads them but never writes
/// them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(tag = "method", rename_all = "snake_case")]
#[schemars(
    rename = "ConfiguredAuthentication",
    deny_unknown_fields,
    description = "The authentication method and its non-secret settings. A header, query \
                   parameter or Basic part names a field from credentialFields, or is a literal."
)]
pub(super) enum AuthenticationOutput {
    None,
    Bearer,
    HeaderCredentials {
        #[schemars(description = "Header name to the field it sends.")]
        headers: BTreeMap<String, HeaderOutput>,
    },
    BasicAuth {
        username: CredentialPartOutput,
        password: CredentialPartOutput,
    },
    QueryCredentials {
        #[schemars(description = "Query parameter name to the field it sends.")]
        parameters: BTreeMap<String, CredentialPartOutput>,
    },
    OauthDeviceCode {
        device_authorization_url: String,
        token_url: String,
        scopes: Vec<String>,
        scope_format: ScopeFormat,
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String", description = ISSUER_DESCRIPTION)]
        issuer: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String", description = RESOURCE_DESCRIPTION)]
        resource: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "DeviceClientOutput")]
        client: Option<DeviceClientOutput>,
    },
    OauthAuthorizationCode {
        authorization_url: String,
        token_url: String,
        scopes: Vec<String>,
        scope_format: ScopeFormat,
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String", description = ISSUER_DESCRIPTION)]
        issuer: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String", description = RESOURCE_DESCRIPTION)]
        resource: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "ClientOutput")]
        client: Option<ClientOutput>,
    },
}

impl From<AuthenticationConfiguration> for AuthenticationOutput {
    fn from(authentication: AuthenticationConfiguration) -> Self {
        match authentication {
            AuthenticationConfiguration::None => Self::None,
            AuthenticationConfiguration::Bearer => Self::Bearer,
            AuthenticationConfiguration::HeaderCredentials { headers } => Self::HeaderCredentials {
                headers: headers
                    .into_iter()
                    .map(|(name, header)| (name, header.into()))
                    .collect(),
            },
            AuthenticationConfiguration::BasicAuth { username, password } => Self::BasicAuth {
                username: username.into(),
                password: password.into(),
            },
            AuthenticationConfiguration::QueryCredentials { parameters } => {
                Self::QueryCredentials {
                    parameters: parameters
                        .into_iter()
                        .map(|(name, source)| (name, source.into()))
                        .collect(),
                }
            }
            AuthenticationConfiguration::OAuthDeviceCode {
                device_authorization_url,
                token_url,
                scopes,
                scope_format,
                resource,
                issuer,
                client,
            } => Self::OauthDeviceCode {
                device_authorization_url,
                token_url,
                scopes,
                scope_format: scope_format.into(),
                issuer,
                resource,
                client: client.map(Into::into),
            },
            AuthenticationConfiguration::OAuthAuthorizationCode {
                authorization_url,
                token_url,
                scopes,
                scope_format,
                resource,
                issuer,
                client,
            } => Self::OauthAuthorizationCode {
                authorization_url,
                token_url,
                scopes,
                scope_format: scope_format.into(),
                issuer,
                resource,
                client: client.map(Into::into),
            },
        }
    }
}

/// What one credential header sends: a Credential Field after a prefix, or
/// a fixed value that Coral does not return.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(tag = "source", rename_all = "snake_case")]
#[schemars(
    rename = "ConfiguredHeaderField",
    deny_unknown_fields,
    description = ""
)]
pub(super) enum HeaderOutput {
    Field {
        #[schemars(description = FIELD_DESCRIPTION)]
        field: String,
        #[schemars(description = "Non-secret text sent before the value; empty for none.")]
        prefix: String,
    },
    #[schemars(description = "A fixed value. Coral does not return it.")]
    Literal,
}

impl From<HeaderBinding> for HeaderOutput {
    fn from(header: HeaderBinding) -> Self {
        match header {
            HeaderBinding::Field { field, prefix } => Self::Field { field, prefix },
            HeaderBinding::Literal { .. } => Self::Literal,
        }
    }
}

/// Where one credential part comes from: a Credential Field, or a literal.
/// Only an empty literal reads with its value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(tag = "source", rename_all = "snake_case")]
#[schemars(
    rename = "ConfiguredCredentialPart",
    deny_unknown_fields,
    description = ""
)]
pub(super) enum CredentialPartOutput {
    Field {
        #[schemars(description = FIELD_DESCRIPTION)]
        field: String,
    },
    #[schemars(
        description = "With an empty value, a part the service leaves blank, such as a Basic \
                       password. Without a value, a fixed value that Coral does not return."
    )]
    Literal {
        #[serde(skip_serializing_if = "Option::is_none")]
        #[schemars(with = "String", extend("const" = ""))]
        value: Option<String>,
    },
}

impl From<CredentialSource> for CredentialPartOutput {
    fn from(source: CredentialSource) -> Self {
        match source {
            CredentialSource::Field { field } => Self::Field { field },
            CredentialSource::Literal { value } => Self::Literal {
                value: value.is_empty().then_some(value),
            },
        }
    }
}

/// An OAuth application registered with the service, by a person or by
/// Coral. Its secret is stored apart and never returned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[schemars(
    rename = "ConfiguredOAuthClient",
    deny_unknown_fields,
    description = "The OAuth application registered with the service. Coral never returns its \
                   secret."
)]
pub(super) struct ClientOutput {
    client_id: String,
    #[schemars(description = "How the application authenticates at the token endpoint.")]
    authentication: ClientAuthentication,
    #[schemars(description = "Authorization-code protection.")]
    pkce: Pkce,
    #[schemars(description = "Non-secret authorization options, such as access_type.")]
    authorization_parameters: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(
        with = "RegistrationOutput",
        description = "How Coral registered the application itself. Absent when a person \
                       registered it. addProvider does not take it: omit client to let Coral \
                       register one."
    )]
    registration: Option<RegistrationOutput>,
}

impl From<OAuthClientPolicy> for ClientOutput {
    fn from(client: OAuthClientPolicy) -> Self {
        Self {
            client_id: client.client_id,
            authentication: client.authentication.into(),
            pkce: client.pkce.into(),
            authorization_parameters: client.authorization_parameters,
            registration: match client.bootstrap {
                OAuthClientBootstrap::Manual => None,
                OAuthClientBootstrap::DynamicClientRegistration => {
                    Some(RegistrationOutput::DynamicClientRegistration)
                }
                OAuthClientBootstrap::ClientIdMetadataDocument => {
                    Some(RegistrationOutput::ClientIdMetadataDocument)
                }
            },
        }
    }
}

/// How Coral registered an application itself. A person registers every
/// device-code application, so only an authorization-code one has this.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[schemars(inline)]
pub(super) enum RegistrationOutput {
    DynamicClientRegistration,
    ClientIdMetadataDocument,
}

/// A device-code application. Device authorization uses no PKCE and takes
/// no authorization parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[schemars(
    rename = "ConfiguredDeviceOAuthClient",
    deny_unknown_fields,
    description = "The OAuth application registered with the service. Coral never returns its \
                   secret."
)]
pub(super) struct DeviceClientOutput {
    client_id: String,
    #[schemars(description = "How the application authenticates at the token endpoint.")]
    authentication: ClientAuthentication,
}

impl From<OAuthClientPolicy> for DeviceClientOutput {
    fn from(client: OAuthClientPolicy) -> Self {
        Self {
            client_id: client.client_id,
            authentication: client.authentication.into(),
        }
    }
}
