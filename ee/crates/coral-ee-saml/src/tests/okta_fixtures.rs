// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use coral_db::Clock as _;
use coral_sign_in::{ModeEnvironment, Named, SignInClient, SignInModeFactory as _, SignInValue};
use coral_test_support::ManualClock;
use url::Url;

use super::{
    Person, SIGN_IN, SIGN_IN_URL, SamlModeFactory, assert_proven, assert_refused_as, at,
    enterprise, form, mode_settings, request,
};

/// Ephemeral RSA-2048 certificate matching the anonymized Okta fixtures below
/// (private key discarded when generating the fixtures).
const OKTA_CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----\n\
MIIDozCCAougAwIBAgIUIgGEylisZemw3i7hiX4I7IYAlqQwDQYJKoZIhvcNAQEL\n\
BQAwejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcM\n\
DVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3Zp\n\
ZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMB4XDTI2MDEwMTAwMDAwMFoX\n\
DTM2MDEwMTAwMDAwMFowejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3Ju\n\
aWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNV\n\
BAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMIIBIjAN\n\
BgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAkysvO1uQISVpcokiH5ufLoRW/5jL\n\
9c3vU4ActOggBQkLmhh4McyXyDthmsF2DhMW69zLU4LIaMDEkD4vs6eM8WKOpexy\n\
lLNYzeGPzx+acjGj4WhKgF0aPZ6Uy1VNT3iey0JLWY/ZmdFWTZ0JFDXiAbveljIv\n\
UIpiLPZap4K9Xr7TjsU2MPQ0a8kwCcNvW+oBSHVaSsnsHsypHlcAJ1u8CIUhUK3O\n\
PdqvLsTEMiACwXAHq5wPTxj4Kwz5I8weDxgGEj086VC/27nFFOFkHGPtZnB45n2D\n\
0d/VjIHsdyc2JuddS3sVqu4ONZGFCF52NmpEBKm7HRUuJdDMMuDK4ZliUwIDAQAB\n\
oyEwHzAdBgNVHQ4EFgQUX3Ke7oTVfiDzlIQyplNoScFgQ5UwDQYJKoZIhvcNAQEL\n\
BQADggEBAGnSJatOA/RxvWXkfZF4jhCdixcRgT4kIyQrjjy9Itbck2sd1OlAf58G\n\
tIksboCS8CNwteIakqhCUGpU7JgOuvTY6GKs8SRu+jpfQPJyZJlgTz3zgaoD2TjW\n\
UlKPwAz8oZuRyrZs9vjeQSJ/KnLmv0sS0KNsRzOVGyKOeU+rwIZNc+hdnHFm0SYw\n\
FhUlr9QsUb/Dmm+BPZpTh4+RDYCfipiCvSD8EeZKuo86gUKP0fIjVF0bs1TCRPfj\n\
yQeLdYs5KygfPnvzrMdYZ3RTllb2qjZTIbx7URODfPn7HhH76UV0aifOLpDiq60/\n\
x8bq1e2jnxaNDPx8qWveBHK5MUzEbvQ=\n\
-----END CERTIFICATE-----";

/// Recorded Okta SAML 2.0 SP-initiated response with personal and org strings
/// scrubbed and signatures recomputed via `libxml2` Exclusive C14N + OpenSSL.
const OKTA_RESPONSE: &str = r##"<?xml version="1.0" encoding="UTF-8"?><saml2p:Response Destination="https://localhost:8443/auth/saml/acs" ID="id100000000000000000000000000000" InResponseTo="_AbCdEfGhIjKlMnOpQrStUvWxYz0123456789-_abcde" IssueInstant="2026-11-25T09:37:09.969Z" Version="2.0" xmlns:saml2p="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:xs="http://www.w3.org/2001/XMLSchema"><saml2:Issuer Format="urn:oasis:names:tc:SAML:2.0:nameid-format:entity" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion">http://www.okta.com/exk0example000000001</saml2:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/><ds:Reference URI="#id100000000000000000000000000000"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"><ec:InclusiveNamespaces PrefixList="xs" xmlns:ec="http://www.w3.org/2001/10/xml-exc-c14n#"/></ds:Transform></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>Y4gwfq3BWHxWgGT7dTfws0GM1IylxiNso+JsTIG+HgQ=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>P+fvBTQTJVsdfziRdnUHoCenXUyWr7oOlz/rtbP2UeWIKLJaiplN4i3pyQPf7ZtbdF4bhGATxkt64ZOXIZu0gqP3e1zqAVzU813Oo9iTluS8jxMRWGJ8fjkSUSZpBdXGerytx5hYO13s2tyvgeUeSfmSCQPNydVNeeN+cUP5E4V9i50Basj7Lath3FE4Z+YqtosX2JSMCySTOtdoUG5Zy+qXzX9H3+9Eqi5qfMdW7nG+z7BgZ3zHs6Tq+h48HacLMWq9st0cFyfvf+knc1zfawIK+asBpl/YBrkw793gO50U4XKa4hi1Ms6CT+9S2i4kfIBVhbF2yxv0zkwRK8uHSw==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIDozCCAougAwIBAgIUIgGEylisZemw3i7hiX4I7IYAlqQwDQYJKoZIhvcNAQELBQAwejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMB4XDTI2MDEwMTAwMDAwMFoXDTM2MDEwMTAwMDAwMFowejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAkysvO1uQISVpcokiH5ufLoRW/5jL9c3vU4ActOggBQkLmhh4McyXyDthmsF2DhMW69zLU4LIaMDEkD4vs6eM8WKOpexylLNYzeGPzx+acjGj4WhKgF0aPZ6Uy1VNT3iey0JLWY/ZmdFWTZ0JFDXiAbveljIvUIpiLPZap4K9Xr7TjsU2MPQ0a8kwCcNvW+oBSHVaSsnsHsypHlcAJ1u8CIUhUK3OPdqvLsTEMiACwXAHq5wPTxj4Kwz5I8weDxgGEj086VC/27nFFOFkHGPtZnB45n2D0d/VjIHsdyc2JuddS3sVqu4ONZGFCF52NmpEBKm7HRUuJdDMMuDK4ZliUwIDAQABoyEwHzAdBgNVHQ4EFgQUX3Ke7oTVfiDzlIQyplNoScFgQ5UwDQYJKoZIhvcNAQELBQADggEBAGnSJatOA/RxvWXkfZF4jhCdixcRgT4kIyQrjjy9Itbck2sd1OlAf58GtIksboCS8CNwteIakqhCUGpU7JgOuvTY6GKs8SRu+jpfQPJyZJlgTz3zgaoD2TjWUlKPwAz8oZuRyrZs9vjeQSJ/KnLmv0sS0KNsRzOVGyKOeU+rwIZNc+hdnHFm0SYwFhUlr9QsUb/Dmm+BPZpTh4+RDYCfipiCvSD8EeZKuo86gUKP0fIjVF0bs1TCRPfjyQeLdYs5KygfPnvzrMdYZ3RTllb2qjZTIbx7URODfPn7HhH76UV0aifOLpDiq60/x8bq1e2jnxaNDPx8qWveBHK5MUzEbvQ=</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><saml2p:Status xmlns:saml2p="urn:oasis:names:tc:SAML:2.0:protocol"><saml2p:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></saml2p:Status><saml2:Assertion ID="id100000000000000000000000000001" IssueInstant="2026-11-25T09:37:09.969Z" Version="2.0" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion" xmlns:xs="http://www.w3.org/2001/XMLSchema"><saml2:Issuer Format="urn:oasis:names:tc:SAML:2.0:nameid-format:entity" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion">http://www.okta.com/exk0example000000001</saml2:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/><ds:Reference URI="#id100000000000000000000000000001"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"><ec:InclusiveNamespaces PrefixList="xs" xmlns:ec="http://www.w3.org/2001/10/xml-exc-c14n#"/></ds:Transform></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>QMnfrrkKPbudjhwJZrbSoXFF7Z2YdRA+w1MCAMba/bQ=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>SmcaP07tvLMeUL5noOHf+bZ4tuTtbkCmjQzOxBZaGGqb/KvKQKrSXFwBw6+G0myZujtCLapWb7DuKvZ4La0W01H9euQdMCR9TPZiFQ7o9UNp/BtM5qMJ5E4im7+KXFoGa+KV+y48HcnweKZAgoSPrdv3WDfSpGbPye80kBCNvdrhgUJ4WdhBg/QR6EKarchvASdPL6t178G68ZWaFG0dc+oUK9YFRam/g+9Kb2r01ApTG3mMjQWMBw0TWlROxShypkC9psIe3ityv2ut5UlUbwLIx4UNt1xcIe0GS3H5F5pRyWsV8jKdNpX0VEBpDKHYM8lAomJXKkoTGjSuExcPmQ==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIDozCCAougAwIBAgIUIgGEylisZemw3i7hiX4I7IYAlqQwDQYJKoZIhvcNAQELBQAwejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMB4XDTI2MDEwMTAwMDAwMFoXDTM2MDEwMTAwMDAwMFowejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAkysvO1uQISVpcokiH5ufLoRW/5jL9c3vU4ActOggBQkLmhh4McyXyDthmsF2DhMW69zLU4LIaMDEkD4vs6eM8WKOpexylLNYzeGPzx+acjGj4WhKgF0aPZ6Uy1VNT3iey0JLWY/ZmdFWTZ0JFDXiAbveljIvUIpiLPZap4K9Xr7TjsU2MPQ0a8kwCcNvW+oBSHVaSsnsHsypHlcAJ1u8CIUhUK3OPdqvLsTEMiACwXAHq5wPTxj4Kwz5I8weDxgGEj086VC/27nFFOFkHGPtZnB45n2D0d/VjIHsdyc2JuddS3sVqu4ONZGFCF52NmpEBKm7HRUuJdDMMuDK4ZliUwIDAQABoyEwHzAdBgNVHQ4EFgQUX3Ke7oTVfiDzlIQyplNoScFgQ5UwDQYJKoZIhvcNAQELBQADggEBAGnSJatOA/RxvWXkfZF4jhCdixcRgT4kIyQrjjy9Itbck2sd1OlAf58GtIksboCS8CNwteIakqhCUGpU7JgOuvTY6GKs8SRu+jpfQPJyZJlgTz3zgaoD2TjWUlKPwAz8oZuRyrZs9vjeQSJ/KnLmv0sS0KNsRzOVGyKOeU+rwIZNc+hdnHFm0SYwFhUlr9QsUb/Dmm+BPZpTh4+RDYCfipiCvSD8EeZKuo86gUKP0fIjVF0bs1TCRPfjyQeLdYs5KygfPnvzrMdYZ3RTllb2qjZTIbx7URODfPn7HhH76UV0aifOLpDiq60/x8bq1e2jnxaNDPx8qWveBHK5MUzEbvQ=</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><saml2:Subject xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion"><saml2:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:unspecified">00u0example000000001</saml2:NameID><saml2:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><saml2:SubjectConfirmationData InResponseTo="_AbCdEfGhIjKlMnOpQrStUvWxYz0123456789-_abcde" NotOnOrAfter="2026-11-25T09:42:09.970Z" Recipient="https://localhost:8443/auth/saml/acs"/></saml2:SubjectConfirmation></saml2:Subject><saml2:Conditions NotBefore="2026-11-25T09:32:09.970Z" NotOnOrAfter="2026-11-25T09:42:09.970Z" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion"><saml2:AudienceRestriction><saml2:Audience>https://localhost:8443/auth/saml/metadata</saml2:Audience></saml2:AudienceRestriction></saml2:Conditions><saml2:AuthnStatement AuthnInstant="2026-11-25T09:26:41.062Z" SessionIndex="_AbCdEfGhIjKlMnOpQrStUvWxYz0123456789-_abcde" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion"><saml2:AuthnContext><saml2:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml2:AuthnContextClassRef></saml2:AuthnContext></saml2:AuthnStatement><saml2:AttributeStatement xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion"><saml2:Attribute Name="name" NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:unspecified"><saml2:AttributeValue xmlns:xs="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="xs:string">Ada Lovelace</saml2:AttributeValue></saml2:Attribute><saml2:Attribute Name="email" NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:unspecified"><saml2:AttributeValue xmlns:xs="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="xs:string">ada@example.test</saml2:AttributeValue></saml2:Attribute></saml2:AttributeStatement></saml2:Assertion></saml2p:Response>"##;

/// Recorded Okta SAML 2.0 IdP-initiated (tile) response with personal and org
/// strings scrubbed and signatures recomputed via `libxml2` Exclusive C14N + OpenSSL.
const OKTA_TILE_RESPONSE: &str = r##"<?xml version="1.0" encoding="UTF-8"?><saml2p:Response Destination="https://localhost:8443/auth/saml/acs" ID="id200000000000000000000000000000" IssueInstant="2026-11-25T09:37:39.155Z" Version="2.0" xmlns:saml2p="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:xs="http://www.w3.org/2001/XMLSchema"><saml2:Issuer Format="urn:oasis:names:tc:SAML:2.0:nameid-format:entity" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion">http://www.okta.com/exk0example000000001</saml2:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/><ds:Reference URI="#id200000000000000000000000000000"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"><ec:InclusiveNamespaces PrefixList="xs" xmlns:ec="http://www.w3.org/2001/10/xml-exc-c14n#"/></ds:Transform></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>8BZY+PU6gyqdB73/Ksnu6X1OmPT6NsYURJ4hL6I89rY=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>FTw5LSbGtcw6ExI/9icA1i5VXDPEggOr9anJ3v0wukltb9KXyl0o9Redv+1xprB1Q/a0IabNjgOaluqnQJZOUlZ6q6Cx7k1clkrlLrlozIm80tochlIAGubB2YkbaZS4egDi/Y+KqXyhbnFZ6mShqm+FR4xM5aDh8yorNV53GRAy48LIz5JrYmjhiKYD5roix/CukAFkSahYlykhEGcWztf/1AQ0Bam6+hG0HiqqPRHP0WhSHCaFvc13FgMF6koQNcBoNZKHkI+a1tE8vNSD1R3EOBOa933MbxZ4kveYxivWtFmjU4XYvCwMuqiH7ENe52ivCKM5TQIMJ7W77hireg==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIDozCCAougAwIBAgIUIgGEylisZemw3i7hiX4I7IYAlqQwDQYJKoZIhvcNAQELBQAwejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMB4XDTI2MDEwMTAwMDAwMFoXDTM2MDEwMTAwMDAwMFowejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAkysvO1uQISVpcokiH5ufLoRW/5jL9c3vU4ActOggBQkLmhh4McyXyDthmsF2DhMW69zLU4LIaMDEkD4vs6eM8WKOpexylLNYzeGPzx+acjGj4WhKgF0aPZ6Uy1VNT3iey0JLWY/ZmdFWTZ0JFDXiAbveljIvUIpiLPZap4K9Xr7TjsU2MPQ0a8kwCcNvW+oBSHVaSsnsHsypHlcAJ1u8CIUhUK3OPdqvLsTEMiACwXAHq5wPTxj4Kwz5I8weDxgGEj086VC/27nFFOFkHGPtZnB45n2D0d/VjIHsdyc2JuddS3sVqu4ONZGFCF52NmpEBKm7HRUuJdDMMuDK4ZliUwIDAQABoyEwHzAdBgNVHQ4EFgQUX3Ke7oTVfiDzlIQyplNoScFgQ5UwDQYJKoZIhvcNAQELBQADggEBAGnSJatOA/RxvWXkfZF4jhCdixcRgT4kIyQrjjy9Itbck2sd1OlAf58GtIksboCS8CNwteIakqhCUGpU7JgOuvTY6GKs8SRu+jpfQPJyZJlgTz3zgaoD2TjWUlKPwAz8oZuRyrZs9vjeQSJ/KnLmv0sS0KNsRzOVGyKOeU+rwIZNc+hdnHFm0SYwFhUlr9QsUb/Dmm+BPZpTh4+RDYCfipiCvSD8EeZKuo86gUKP0fIjVF0bs1TCRPfjyQeLdYs5KygfPnvzrMdYZ3RTllb2qjZTIbx7URODfPn7HhH76UV0aifOLpDiq60/x8bq1e2jnxaNDPx8qWveBHK5MUzEbvQ=</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><saml2p:Status xmlns:saml2p="urn:oasis:names:tc:SAML:2.0:protocol"><saml2p:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></saml2p:Status><saml2:Assertion ID="id200000000000000000000000000001" IssueInstant="2026-11-25T09:37:39.155Z" Version="2.0" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion" xmlns:xs="http://www.w3.org/2001/XMLSchema"><saml2:Issuer Format="urn:oasis:names:tc:SAML:2.0:nameid-format:entity" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion">http://www.okta.com/exk0example000000001</saml2:Issuer><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo><ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/><ds:Reference URI="#id200000000000000000000000000001"><ds:Transforms><ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/><ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"><ec:InclusiveNamespaces PrefixList="xs" xmlns:ec="http://www.w3.org/2001/10/xml-exc-c14n#"/></ds:Transform></ds:Transforms><ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><ds:DigestValue>UeMixG7M5EjvIqvJvxY4eMq5LVlLNqAgp+NLyaIHc58=</ds:DigestValue></ds:Reference></ds:SignedInfo><ds:SignatureValue>ExXKjCUot9slvsptquSleHX88jbOV6PW4PyODTMEXWcJhCOZgZuCCkz7E+YJtfmgjEHtYWk6in1a8NVwcqce2eR2MkzBW//Nm4okA5WikzMF2GHawd4aAMuaGvPy8wGlLDbvJ9yEnXIwzvltHqT/tX87tZmPhxGppAwZ0Ak9RkjA1GkXklI6zg/RvuSmjjWXjWiYWLV6R3cuVrMibyDuhdFjUybgXN/xiL9c2OeNBlVp5Qu5v9LdIC3MAYtWRkrv4XcI38cgJKfTWpmDGzvH8T+ZLdkMnGkon2EqzC3u0aGMyq1o7N2tQtbovYXObXtmH01XS1JJyEgTTwQyx05mKQ==</ds:SignatureValue><ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIDozCCAougAwIBAgIUIgGEylisZemw3i7hiX4I7IYAlqQwDQYJKoZIhvcNAQELBQAwejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMB4XDTI2MDEwMTAwMDAwMFoXDTM2MDEwMTAwMDAwMFowejELMAkGA1UEBhMCVVMxEzARBgNVBAgMCkNhbGlmb3JuaWExFjAUBgNVBAcMDVNhbiBGcmFuY2lzY28xDTALBgNVBAoMBE9rdGExFDASBgNVBAsMC1NTT1Byb3ZpZGVyMRkwFwYDVQQDDBBleGFtcGxlLm9rdGEuY29tMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAkysvO1uQISVpcokiH5ufLoRW/5jL9c3vU4ActOggBQkLmhh4McyXyDthmsF2DhMW69zLU4LIaMDEkD4vs6eM8WKOpexylLNYzeGPzx+acjGj4WhKgF0aPZ6Uy1VNT3iey0JLWY/ZmdFWTZ0JFDXiAbveljIvUIpiLPZap4K9Xr7TjsU2MPQ0a8kwCcNvW+oBSHVaSsnsHsypHlcAJ1u8CIUhUK3OPdqvLsTEMiACwXAHq5wPTxj4Kwz5I8weDxgGEj086VC/27nFFOFkHGPtZnB45n2D0d/VjIHsdyc2JuddS3sVqu4ONZGFCF52NmpEBKm7HRUuJdDMMuDK4ZliUwIDAQABoyEwHzAdBgNVHQ4EFgQUX3Ke7oTVfiDzlIQyplNoScFgQ5UwDQYJKoZIhvcNAQELBQADggEBAGnSJatOA/RxvWXkfZF4jhCdixcRgT4kIyQrjjy9Itbck2sd1OlAf58GtIksboCS8CNwteIakqhCUGpU7JgOuvTY6GKs8SRu+jpfQPJyZJlgTz3zgaoD2TjWUlKPwAz8oZuRyrZs9vjeQSJ/KnLmv0sS0KNsRzOVGyKOeU+rwIZNc+hdnHFm0SYwFhUlr9QsUb/Dmm+BPZpTh4+RDYCfipiCvSD8EeZKuo86gUKP0fIjVF0bs1TCRPfjyQeLdYs5KygfPnvzrMdYZ3RTllb2qjZTIbx7URODfPn7HhH76UV0aifOLpDiq60/x8bq1e2jnxaNDPx8qWveBHK5MUzEbvQ=</ds:X509Certificate></ds:X509Data></ds:KeyInfo></ds:Signature><saml2:Subject xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion"><saml2:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:unspecified">00u0example000000001</saml2:NameID><saml2:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer"><saml2:SubjectConfirmationData NotOnOrAfter="2026-11-25T09:42:39.156Z" Recipient="https://localhost:8443/auth/saml/acs"/></saml2:SubjectConfirmation></saml2:Subject><saml2:Conditions NotBefore="2026-11-25T09:32:39.156Z" NotOnOrAfter="2026-11-25T09:42:39.156Z" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion"><saml2:AudienceRestriction><saml2:Audience>https://localhost:8443/auth/saml/metadata</saml2:Audience></saml2:AudienceRestriction></saml2:Conditions><saml2:AuthnStatement AuthnInstant="2026-11-25T09:26:41.062Z" SessionIndex="id20session0000000000000000" xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion"><saml2:AuthnContext><saml2:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml2:AuthnContextClassRef></saml2:AuthnContext></saml2:AuthnStatement><saml2:AttributeStatement xmlns:saml2="urn:oasis:names:tc:SAML:2.0:assertion"><saml2:Attribute Name="name" NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:unspecified"><saml2:AttributeValue xmlns:xs="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="xs:string">Ada Lovelace</saml2:AttributeValue></saml2:Attribute><saml2:Attribute Name="email" NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:unspecified"><saml2:AttributeValue xmlns:xs="http://www.w3.org/2001/XMLSchema" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="xs:string">ada@example.test</saml2:AttributeValue></saml2:Attribute></saml2:AttributeStatement></saml2:Assertion></saml2p:Response>"##;

fn okta_mode() -> std::sync::Arc<dyn coral_sign_in::SignInMode> {
    let toml = format!(
        "idp_entity_id = 'http://www.okta.com/exk0example000000001'\n\
         sign_in_url = '{SIGN_IN_URL}'\n\
         certificates = ['''\n{OKTA_CERTIFICATE}''']\n"
    );
    let environment =
        ModeEnvironment::new(Url::parse("https://localhost:8443/").expect("Coral URL"));
    SamlModeFactory::new(enterprise())
        .build(&mode_settings(&toml), &environment)
        .expect("the Okta mode")
}

/// Recorded Okta SAML 2.0 responses (anonymized and re-signed with `libxml2`
/// Exclusive C14N + OpenSSL) pass `names` and `check`: the SP-initiated
/// response proves its person, the tile response is reported as unsolicited,
/// and a tampered response is refused.
#[tokio::test]
async fn checks_recorded_okta_responses() {
    let mode = okta_mode();
    let post = form(OKTA_RESPONSE);
    let clock = ManualClock::starting_at(at("2026-11-25T09:37:10Z"));

    let Named::SignIn(sign_in) = mode.names(&request(&post), clock.now()) else {
        panic!("the recorded SP-initiated Okta response names its sign-in");
    };
    assert_eq!(sign_in, SignInValue::new(SIGN_IN.to_owned()));

    assert_proven(
        mode.check(&request(&post), &sign_in, &SignInClient::Web, &clock)
            .await,
        Person {
            name_id: "00u0example000000001",
            name: Some("Ada Lovelace"),
            email: Some("ada@example.test"),
        },
        "recorded Okta SP-initiated response",
    );

    let tile_post = form(OKTA_TILE_RESPONSE);
    let tile_clock = ManualClock::starting_at(at("2026-11-25T09:37:40Z"));
    let Named::NoSignIn(refusal) = mode.names(&request(&tile_post), tile_clock.now()) else {
        panic!("the recorded Okta tile response answers no request");
    };
    assert_refused_as(
        &refusal,
        "saml_not_requested 2026-11-25T09:37:40Z",
        "recorded Okta tile response",
    );

    let tampered = form(OKTA_RESPONSE.replace("00u0example000000001", "00u0example000000002"));
    let Err(refusal) = mode
        .check(&request(&tampered), &sign_in, &SignInClient::Web, &clock)
        .await
    else {
        panic!("a tampered NameID refuses the recorded Okta response");
    };
    assert_refused_as(
        &refusal,
        "saml_signature 2026-11-25T09:37:10Z",
        "tampered recorded Okta response",
    );
}
