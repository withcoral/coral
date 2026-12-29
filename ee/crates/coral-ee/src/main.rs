// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! The released Coral binary. Without a License, an AWS Marketplace
//! Agreement or `[cloud]` it runs like the `coral` binary, apart from the
//! Secret Store kinds, the sign-in mode `saml`, and the provisioning mode
//! `scim` it can build: each fails closed unless a License or an agreement
//! (enabling all of them) or `[cloud]` (enabling the granted subset) enables
//! its `EnterpriseFeatureId`.
//! A configured License or `[cloud]` origin that fails its check refuses the
//! start. An agreement whose check fails starts on the end a check saved
//! when that end covers the build, and otherwise refuses. An Evaluation
//! License stops Coral when it ends (ADRs 0038 and 0050).

use std::process::ExitCode;
use std::sync::Arc;

fn main() -> ExitCode {
    let edition = coral_edition::EditionCheck::new(Arc::new(
        coral_ee_license::LicensedEdition::for_this_build(),
    ));
    coral::run(extensions(edition))
}

/// What this binary adds to Coral, each part asking `edition` when used.
fn extensions(edition: coral_edition::EditionCheck) -> coral_app::Extensions {
    let secret_store_kinds = coral_secret_store::SecretStoreKinds::default()
        .with(Arc::new(coral_ee_secret_stores::KvV2Kind::new(
            edition.clone(),
        )))
        .with(Arc::new(
            coral_ee_secret_stores::AwsSecretsManagerKind::new(edition.clone()),
        ));
    let sign_in_modes = coral_sign_in::SignInModes::default().with(Arc::new(
        coral_ee_saml::SamlModeFactory::new(edition.clone()),
    ));
    let provisioning_modes = coral_provisioning::ProvisioningModes::default().with(Arc::new(
        coral_ee_scim::ScimProvisioningFactory::new(edition.clone()),
    ));
    let enterprise_features = coral_edition::EnterpriseFeatures::default()
        .with(coral_ee_secret_stores::EXTERNAL_SECRET_STORES)
        .with(coral_ee_saml::SAML_SIGN_IN)
        .with(coral_ee_scim::SCIM_PROVISIONING);
    coral_app::Extensions {
        edition,
        secret_store_kinds,
        sign_in_modes,
        provisioning_modes,
        enterprise_features,
    }
}

#[cfg(test)]
mod tests {
    use coral_edition::{Edition, EditionCheck, EditionInspection, FeatureState};

    use super::*;

    /// Config can name each Secret Store kind this binary adds.
    #[test]
    fn registers_its_secret_store_kinds() {
        let extensions = extensions(EditionCheck::new(Arc::new(Edition::Community)));
        for kind in ["kv-v2", "aws-secrets-manager"] {
            assert!(extensions.secret_store_kinds.get(kind).is_some(), "{kind}");
        }
    }

    /// `mode = "saml"` in `[auth.provider]` names the mode of SAML Sign-in.
    #[test]
    fn registers_saml_sign_in() {
        let extensions = extensions(EditionCheck::new(Arc::new(Edition::Community)));
        assert!(extensions.sign_in_modes.get("saml").is_some());
    }

    /// `mode = "scim"` in `[auth.provisioning]` names the mode of SCIM Provisioning.
    #[test]
    fn registers_scim_provisioning() {
        let extensions = extensions(EditionCheck::new(Arc::new(Edition::Community)));
        assert!(extensions.provisioning_modes.get("scim").is_some());
    }

    /// Coral reports each Enterprise Feature only because this binary
    /// registers it.
    #[test]
    fn registers_its_enterprise_features() {
        let extensions = extensions(EditionCheck::new(Arc::new(Edition::Community)));
        let report =
            EditionInspection::new(extensions.edition, extensions.enterprise_features).report();
        assert_eq!(
            report.features,
            [
                (
                    coral_ee_secret_stores::EXTERNAL_SECRET_STORES,
                    FeatureState::NeedsEnterprise
                ),
                (coral_ee_saml::SAML_SIGN_IN, FeatureState::NeedsEnterprise),
                (
                    coral_ee_scim::SCIM_PROVISIONING,
                    FeatureState::NeedsEnterprise
                ),
            ]
        );
    }
}
