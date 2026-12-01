// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! The key of a pasted certificate, and the signature methods it checks
//! (#3487).
//!
//! - A key is RSA of 2048 to 8192 bits, or EC on P-256, P-384 or P-521.
//! - An RSA key checks PKCS#1 v1.5 with SHA-256, SHA-384 or SHA-512. An EC
//!   key checks ECDSA with the hash of its curve: SHA-256 on P-256, SHA-384
//!   on P-384, SHA-512 on P-521. An ECDSA value is `r` and `s` joined, each
//!   at the width of the curve, as XML Signature writes it.
//! - A key is parsed once, when the settings load, for each method it
//!   checks.

use aws_lc_rs::signature::{self, ParsedPublicKey, RsaParameters, VerificationAlgorithm};
use x509_cert::der::Encode as _;
use x509_cert::der::asn1::ObjectIdentifier;
use x509_cert::der::oid::db::rfc5912::{
    ID_EC_PUBLIC_KEY, RSA_ENCRYPTION, SECP_256_R_1, SECP_384_R_1, SECP_521_R_1,
};
use x509_cert::spki::SubjectPublicKeyInfoOwned;

/// A signature method that Coral accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Method {
    RsaSha256,
    RsaSha384,
    RsaSha512,
    EcdsaSha256,
    EcdsaSha384,
    EcdsaSha512,
}

impl Method {
    /// The method whose `SignatureMethod` `Algorithm` is `uri`, exactly.
    /// `None` for any other method, such as RSA or ECDSA with SHA-1.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the check of a signature calls it")
    )]
    pub(crate) fn named(uri: &str) -> Option<Self> {
        match uri {
            "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256" => Some(Self::RsaSha256),
            "http://www.w3.org/2001/04/xmldsig-more#rsa-sha384" => Some(Self::RsaSha384),
            "http://www.w3.org/2001/04/xmldsig-more#rsa-sha512" => Some(Self::RsaSha512),
            "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha256" => Some(Self::EcdsaSha256),
            "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha384" => Some(Self::EcdsaSha384),
            "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha512" => Some(Self::EcdsaSha512),
            _ => None,
        }
    }

    /// The check of a value made by this method.
    fn algorithm(self) -> &'static dyn VerificationAlgorithm {
        match self {
            Self::RsaSha256 => &signature::RSA_PKCS1_2048_8192_SHA256,
            Self::RsaSha384 => &signature::RSA_PKCS1_2048_8192_SHA384,
            Self::RsaSha512 => &signature::RSA_PKCS1_2048_8192_SHA512,
            Self::EcdsaSha256 => &signature::ECDSA_P256_SHA256_FIXED,
            Self::EcdsaSha384 => &signature::ECDSA_P384_SHA384_FIXED,
            Self::EcdsaSha512 => &signature::ECDSA_P521_SHA512_FIXED,
        }
    }
}

/// A certificate's key, parsed for each method that it checks.
pub(crate) struct PublicKey(Vec<(Method, ParsedPublicKey)>);

impl PublicKey {
    /// The key that `info` holds. `None` when it is not RSA of 2048 to
    /// 8192 bits, or EC on P-256, P-384 or P-521.
    pub(crate) fn read(info: &SubjectPublicKeyInfoOwned) -> Option<Self> {
        let curve = info
            .algorithm
            .parameters
            .as_ref()
            .and_then(|parameters| parameters.decode_as::<ObjectIdentifier>().ok());
        let methods: &[Method] = match (info.algorithm.oid, curve) {
            (RSA_ENCRYPTION, _) => {
                // The sizes that the RSA checks accept, 2048 to 8192 bits.
                let checks = &signature::RSA_PKCS1_2048_8192_SHA256;
                let bits =
                    RsaParameters::public_modulus_len(info.subject_public_key.as_bytes()?).ok()?;
                if !(checks.min_modulus_len()..=checks.max_modulus_len()).contains(&bits) {
                    return None;
                }
                &[Method::RsaSha256, Method::RsaSha384, Method::RsaSha512]
            }
            (ID_EC_PUBLIC_KEY, Some(SECP_256_R_1)) => &[Method::EcdsaSha256],
            (ID_EC_PUBLIC_KEY, Some(SECP_384_R_1)) => &[Method::EcdsaSha384],
            (ID_EC_PUBLIC_KEY, Some(SECP_521_R_1)) => &[Method::EcdsaSha512],
            _ => return None,
        };
        // AWS-LC reads the whole `SubjectPublicKeyInfo` again, and refuses
        // a key of another kind or curve than the method's.
        let der = info.to_der().ok()?;
        methods
            .iter()
            .map(|&method| {
                ParsedPublicKey::new(method.algorithm(), &der)
                    .ok()
                    .map(|key| (method, key))
            })
            .collect::<Option<_>>()
            .map(Self)
    }

    /// `value` is the signature of `message` by `method` with this key.
    /// `false` for a method that this key does not check, and for a value
    /// of another length than the key's: the modulus for RSA, twice the
    /// curve's width for ECDSA.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the check of a signature calls it")
    )]
    pub(crate) fn verifies(&self, method: Method, message: &[u8], value: &[u8]) -> bool {
        self.0
            .iter()
            .any(|(checks, key)| *checks == method && key.verify_sig(message, value).is_ok())
    }
}

#[cfg(test)]
mod tests;
