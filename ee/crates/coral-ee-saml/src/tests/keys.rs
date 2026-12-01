// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! Keys and certificates that the tests make when they run. None is stored.

use std::sync::LazyLock;
use std::time::Duration;

use aws_lc_rs::encoding::AsDer as _;
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::rsa::KeySize;
use aws_lc_rs::signature::{self, EcdsaKeyPair, EcdsaSigningAlgorithm, RsaKeyPair};

use crate::key::Method;

/// A key that a test makes, which signs as XML Signature writes a value.
pub(crate) enum TestKey {
    /// RSA, which signs with PKCS#1 v1.5.
    Rsa(RsaKeyPair),
    /// EC, which signs by its curve's `method`, `r` and `s` joined. `der`
    /// signs the same way but writes the value in DER, which XML Signature
    /// does not.
    Ec {
        key: EcdsaKeyPair,
        method: Method,
        der: &'static EcdsaSigningAlgorithm,
    },
}

/// RSA of 2048 bits, as Okta's: the key of the tests' response.
pub(crate) static RSA_2048: LazyLock<TestKey> = LazyLock::new(|| TestKey::rsa(KeySize::Rsa2048));

/// Another RSA key of 2048 bits.
pub(crate) static OTHER_RSA_2048: LazyLock<TestKey> =
    LazyLock::new(|| TestKey::rsa(KeySize::Rsa2048));

/// RSA of 3072 bits.
pub(crate) static RSA_3072: LazyLock<TestKey> = LazyLock::new(|| TestKey::rsa(KeySize::Rsa3072));

/// EC on P-256.
pub(crate) static P256: LazyLock<TestKey> = LazyLock::new(|| {
    TestKey::ec(
        &signature::ECDSA_P256_SHA256_FIXED_SIGNING,
        Method::EcdsaSha256,
        &signature::ECDSA_P256_SHA256_ASN1_SIGNING,
    )
});

/// EC on P-384.
pub(crate) static P384: LazyLock<TestKey> = LazyLock::new(|| {
    TestKey::ec(
        &signature::ECDSA_P384_SHA384_FIXED_SIGNING,
        Method::EcdsaSha384,
        &signature::ECDSA_P384_SHA384_ASN1_SIGNING,
    )
});

/// EC on P-521.
pub(crate) static P521: LazyLock<TestKey> = LazyLock::new(|| {
    TestKey::ec(
        &signature::ECDSA_P521_SHA512_FIXED_SIGNING,
        Method::EcdsaSha512,
        &signature::ECDSA_P521_SHA512_ASN1_SIGNING,
    )
});

impl TestKey {
    fn rsa(size: KeySize) -> Self {
        Self::Rsa(RsaKeyPair::generate(size).expect("an RSA key"))
    }

    fn ec(
        fixed: &'static EcdsaSigningAlgorithm,
        method: Method,
        der: &'static EcdsaSigningAlgorithm,
    ) -> Self {
        let key = EcdsaKeyPair::generate(fixed).expect("an EC key");
        Self::Ec { key, method, der }
    }

    /// The private key in PKCS#8.
    fn pkcs8(&self) -> Vec<u8> {
        match self {
            Self::Rsa(key) => key.as_der().expect("PKCS#8").as_ref().to_vec(),
            Self::Ec { key, .. } => key.to_pkcs8v1().expect("PKCS#8").as_ref().to_vec(),
        }
    }

    /// The key, as `rcgen` holds it.
    fn rcgen_key(&self) -> rcgen::KeyPair {
        rcgen::KeyPair::try_from(self.pkcs8().as_slice()).expect("the key, for rcgen")
    }

    /// The public key, as a certificate holds it: its `SubjectPublicKeyInfo`.
    pub(crate) fn public_key_info(&self) -> Vec<u8> {
        use rcgen::PublicKeyData as _;
        self.rcgen_key().subject_public_key_info()
    }

    /// A self-signed certificate of this key, in PEM, valid from `first`
    /// through `last`: each a day `(year, month, day)` at its start in UTC,
    /// then `then` later.
    pub(crate) fn certificate(
        &self,
        first: (i32, u8, u8),
        last: (i32, u8, u8),
        then: Duration,
    ) -> String {
        let key = self.rcgen_key();
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("parameters");
        params.not_before = rcgen::date_time_ymd(first.0, first.1, first.2) + then;
        params.not_after = rcgen::date_time_ymd(last.0, last.1, last.2) + then;
        params.self_signed(&key).expect("a certificate").pem()
    }

    /// A certificate of this key valid from 2026-01-01 through 2030-01-01.
    pub(crate) fn good_certificate(&self) -> String {
        self.certificate((2026, 1, 1), (2030, 1, 1), Duration::ZERO)
    }

    /// The value that this key signs over `message` by `method`: an RSA
    /// method, or an EC key's own.
    pub(crate) fn sign(&self, method: Method, message: &[u8]) -> Vec<u8> {
        let random = SystemRandom::new();
        match self {
            Self::Rsa(key) => {
                let padding: &dyn signature::RsaEncoding = match method {
                    Method::RsaSha256 => &signature::RSA_PKCS1_SHA256,
                    Method::RsaSha384 => &signature::RSA_PKCS1_SHA384,
                    Method::RsaSha512 => &signature::RSA_PKCS1_SHA512,
                    _ => panic!("{method:?} is not an RSA method"),
                };
                let mut value = vec![0; key.public_modulus_len()];
                key.sign(padding, &random, message, &mut value)
                    .expect("a signature");
                value
            }
            Self::Ec {
                key, method: own, ..
            } => {
                assert_eq!(method, *own, "an EC key signs by its own method");
                key.sign(&random, message)
                    .expect("a signature")
                    .as_ref()
                    .to_vec()
            }
        }
    }

    /// The value that this EC key signs over `message`, written in DER.
    pub(crate) fn sign_in_der(&self, message: &[u8]) -> Vec<u8> {
        let Self::Ec { der, .. } = self else {
            panic!("an EC key");
        };
        EcdsaKeyPair::from_pkcs8(der, &self.pkcs8())
            .expect("the same key")
            .sign(&SystemRandom::new(), message)
            .expect("a signature")
            .as_ref()
            .to_vec()
    }
}

/// A certificate, in PEM, that holds `public_key`, signed by a key made for
/// it. It lets a test hold a key that it cannot sign with.
pub(crate) fn certificate_holding(public_key: &impl rcgen::PublicKeyData) -> String {
    let params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("parameters");
    let issuer = rcgen::Issuer::new(
        params.clone(),
        rcgen::KeyPair::generate().expect("an issuer's key"),
    );
    params
        .signed_by(public_key, &issuer)
        .expect("a certificate")
        .pem()
}

/// An RSA public key of a given size, which no test signs with. Its modulus
/// is the top bit of that size and 1: odd, and exactly that many bits.
pub(crate) struct RsaOfBits(Vec<u8>);

impl RsaOfBits {
    pub(crate) fn new(bits: usize) -> Self {
        let mut modulus = vec![0; bits.div_ceil(8)];
        if let Some(top) = modulus.first_mut() {
            *top = 1 << ((bits - 1) % 8);
        }
        if let Some(last) = modulus.last_mut() {
            *last |= 1;
        }
        // A DER integer is signed: a top bit that is set takes a zero byte
        // before it.
        if modulus.first().is_some_and(|top| top & 0x80 != 0) {
            modulus.insert(0, 0);
        }
        // `RSAPublicKey`: the modulus, and the exponent 65537.
        let integers = [der(0x02, &modulus), der(0x02, &[0x01, 0x00, 0x01])].concat();
        Self(der(0x30, &integers))
    }
}

impl rcgen::PublicKeyData for RsaOfBits {
    fn der_bytes(&self) -> &[u8] {
        &self.0
    }

    fn algorithm(&self) -> &'static rcgen::SignatureAlgorithm {
        &rcgen::PKCS_RSA_SHA256
    }
}

/// The DER element of the tag `tag` that holds `content`, of at most
/// 65,535 bytes.
fn der(tag: u8, content: &[u8]) -> Vec<u8> {
    let length = u16::try_from(content.len()).expect("a short element");
    let length = match u8::try_from(length) {
        Ok(short) if short < 0x80 => vec![short],
        Ok(one) => vec![0x81, one],
        Err(_) => [&[0x82][..], &length.to_be_bytes()].concat(),
    };
    [&[tag][..], &length, content].concat()
}
