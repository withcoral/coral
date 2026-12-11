// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use rcgen::PublicKeyData as _;
use x509_cert::der::Decode as _;
use x509_cert::der::asn1::{Any, BitString, ObjectIdentifier};
use x509_cert::der::oid::db::rfc5912::{ID_EC_PUBLIC_KEY, SECP_256_R_1};
use x509_cert::spki::{AlgorithmIdentifierOwned, SubjectPublicKeyInfoOwned};

use super::{Method, PublicKey};
use crate::tests::keys::{P256, P384, P521, RSA_2048, RSA_3072, RsaOfBits, TestKey};

/// Each method, and its `Algorithm`.
const METHODS: [(Method, &str); 6] = [
    (
        Method::RsaSha256,
        "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256",
    ),
    (
        Method::RsaSha384,
        "http://www.w3.org/2001/04/xmldsig-more#rsa-sha384",
    ),
    (
        Method::RsaSha512,
        "http://www.w3.org/2001/04/xmldsig-more#rsa-sha512",
    ),
    (
        Method::EcdsaSha256,
        "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha256",
    ),
    (
        Method::EcdsaSha384,
        "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha384",
    ),
    (
        Method::EcdsaSha512,
        "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha512",
    ),
];

/// The message that the tests sign.
const MESSAGE: &[u8] = b"<ds:SignedInfo>...</ds:SignedInfo>";

/// The key that the `SubjectPublicKeyInfo` `der` holds, if Coral can use it.
fn read(der: &[u8]) -> Option<PublicKey> {
    PublicKey::read(&SubjectPublicKeyInfoOwned::from_der(der).expect("a SubjectPublicKeyInfo"))
}

/// An EC `SubjectPublicKeyInfo` on the curve `curve`, whose point is
/// `point`.
fn ec_key_info(curve: ObjectIdentifier, point: &[u8]) -> Vec<u8> {
    use x509_cert::der::Encode as _;
    SubjectPublicKeyInfoOwned {
        algorithm: AlgorithmIdentifierOwned {
            oid: ID_EC_PUBLIC_KEY,
            parameters: Some(Any::encode_from(&curve).expect("the curve")),
        },
        subject_public_key: BitString::from_bytes(point).expect("the point"),
    }
    .to_der()
    .expect("DER")
}

/// Coral accepts six methods, each named by its exact `Algorithm`, and no
/// other.
#[test]
fn names_each_accepted_method() {
    for (method, uri) in METHODS {
        assert_eq!(Method::named(uri), Some(method), "{uri}");
    }
    for uri in [
        "http://www.w3.org/2000/09/xmldsig#rsa-sha1",
        "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha1",
        "http://www.w3.org/2001/04/xmldsig-more#rsa-sha224",
        "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha224",
        "http://www.w3.org/2000/09/xmldsig#dsa-sha1",
        "http://www.w3.org/2009/xmldsig11#dsa-sha256",
        "http://www.w3.org/2001/04/xmldsig-more#hmac-sha256",
        "http://www.w3.org/2007/05/xmldsig-more#sha256-rsa-MGF1",
        "http://www.w3.org/2007/05/xmldsig-more#rsa-pss",
        "http://www.w3.org/2001/04/xmldsig-more#RSA-SHA256",
        "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256 ",
        "",
    ] {
        assert_eq!(Method::named(uri), None, "{uri}");
    }
}

/// A key is RSA of 2048 to 8192 bits, or EC on P-256, P-384 or P-521.
#[test]
fn reads_only_a_key_it_can_use() {
    let p256 = P256.public_key_info();
    // The uncompressed point of `P256`: the last 65 bytes of its key.
    let point = p256.get(p256.len() - 65..).expect("an uncompressed point");
    let cases = [
        ("RSA 2048", RSA_2048.public_key_info(), true),
        ("RSA 3072", RSA_3072.public_key_info(), true),
        ("P-256", P256.public_key_info(), true),
        ("P-384", P384.public_key_info(), true),
        ("P-521", P521.public_key_info(), true),
        (
            "RSA of 2048 bits",
            RsaOfBits::new(2048).subject_public_key_info(),
            true,
        ),
        (
            "RSA of 8192 bits",
            RsaOfBits::new(8192).subject_public_key_info(),
            true,
        ),
        (
            "RSA of 1024 bits",
            RsaOfBits::new(1024).subject_public_key_info(),
            false,
        ),
        (
            "RSA of 2047 bits",
            RsaOfBits::new(2047).subject_public_key_info(),
            false,
        ),
        (
            "RSA of 8193 bits",
            RsaOfBits::new(8193).subject_public_key_info(),
            false,
        ),
        (
            "Ed25519",
            rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519)
                .expect("an Ed25519 key")
                .subject_public_key_info(),
            false,
        ),
        (
            "P-256's point, said to be on secp256k1",
            ec_key_info(ObjectIdentifier::new_unwrap("1.3.132.0.10"), point),
            false,
        ),
        (
            "a point not on P-256",
            ec_key_info(SECP_256_R_1, &[[4].as_slice(), &[1; 64]].concat()),
            false,
        ),
    ];
    for (case, der, usable) in cases {
        assert_eq!(read(&der).is_some(), usable, "{case}");
    }
}

/// A key checks the methods of its kind only: RSA the three RSA methods,
/// an EC key the method of its curve's hash. A value of another message,
/// or by another method, does not verify.
#[test]
fn checks_the_methods_of_its_kind() {
    let rsa = [Method::RsaSha256, Method::RsaSha384, Method::RsaSha512];
    let cases: [(&str, &TestKey, &[Method]); 5] = [
        ("RSA 2048", &RSA_2048, &rsa),
        ("RSA 3072", &RSA_3072, &rsa),
        ("P-256", &P256, &[Method::EcdsaSha256]),
        ("P-384", &P384, &[Method::EcdsaSha384]),
        ("P-521", &P521, &[Method::EcdsaSha512]),
    ];
    for (kind, key, checked) in cases {
        let public = read(&key.public_key_info()).expect("its key");
        let values: Vec<(Method, Vec<u8>)> = checked
            .iter()
            .map(|&method| (method, key.sign(method, MESSAGE)))
            .collect();
        for (method, _) in METHODS {
            for (made_by, value) in &values {
                assert_eq!(
                    public.verifies(method, MESSAGE, value),
                    *made_by == method,
                    "{kind}: {made_by:?} as {method:?}"
                );
            }
        }
        for (method, value) in &values {
            assert!(
                !public.verifies(*method, b"another message", value),
                "{kind}, {method:?}: another message"
            );
        }
    }
}

/// A value of another length than the key's does not verify, though its
/// number is the same: one with a zero byte before it, one whose leading
/// zero byte is dropped, or an ECDSA value written in DER, as XML Signature
/// does not write it. RSA writes its value at the modulus's length, and
/// ECDSA each half at the curve's width.
#[test]
fn refuses_a_value_of_another_length() {
    let rsa = read(&RSA_2048.public_key_info()).expect("its key");
    let ec = read(&P256.public_key_info()).expect("its key");
    let rsa_value = RSA_2048.sign(Method::RsaSha256, MESSAGE);
    let ec_value = P256.sign(Method::EcdsaSha256, MESSAGE);
    assert!(rsa.verifies(Method::RsaSha256, MESSAGE, &rsa_value));
    assert!(ec.verifies(Method::EcdsaSha256, MESSAGE, &ec_value));
    let (rsa_message, rsa_short) = leading_zero_dropped(&RSA_2048, Method::RsaSha256);
    let (ec_message, ec_short) = leading_zero_dropped(&P256, Method::EcdsaSha256);
    let cases = [
        (
            "RSA, a zero before it",
            &rsa,
            Method::RsaSha256,
            MESSAGE.to_vec(),
            [&[0], rsa_value.as_slice()].concat(),
        ),
        (
            "RSA, its leading zero dropped",
            &rsa,
            Method::RsaSha256,
            rsa_message,
            rsa_short,
        ),
        (
            "ECDSA, a zero before it",
            &ec,
            Method::EcdsaSha256,
            MESSAGE.to_vec(),
            [&[0], ec_value.as_slice()].concat(),
        ),
        (
            "ECDSA, the leading zero of its r dropped",
            &ec,
            Method::EcdsaSha256,
            ec_message,
            ec_short,
        ),
        (
            "ECDSA, in DER",
            &ec,
            Method::EcdsaSha256,
            MESSAGE.to_vec(),
            P256.sign_in_der(MESSAGE),
        ),
    ];
    for (case, key, method, message, value) in cases {
        assert!(!key.verifies(method, &message, &value), "{case}");
    }
}

/// A message, and a value that `key` signs over it by `method` and that
/// begins with a zero byte, less that byte. About one value in 256 begins
/// with a zero byte; RSA PKCS#1 v1.5 gives one value for a message, so each
/// try signs another.
fn leading_zero_dropped(key: &TestKey, method: Method) -> (Vec<u8>, Vec<u8>) {
    let public = read(&key.public_key_info()).expect("its key");
    let (message, value) = (0..10_000_u32)
        .map(|count| {
            let message = format!("message {count}").into_bytes();
            let value = key.sign(method, &message);
            (message, value)
        })
        .find(|(_, value)| value.first() == Some(&0))
        .expect("a value that begins with a zero byte");
    assert!(public.verifies(method, &message, &value), "the whole value");
    let short = value.split_first().expect("a value").1.to_vec();
    (message, short)
}
