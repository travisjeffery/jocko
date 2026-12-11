//! Security layer for Jocko: TLS/mTLS, SASL (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512), and Kafka ACLs.

pub mod acl;
pub mod principal;
pub mod sasl;
pub mod tls;

pub use acl::{
    AclBinding, AclFilter, AclOperation, AclPermissionType, Authorizer, AuthorizerConfig,
    PatternType, ResourceType,
};
pub use principal::{Principal, SecurityProtocol};
pub use sasl::{
    CredentialLookup, SaslClientSession, SaslError, SaslMechanism, SaslServerSession,
    SaslStepOutput, ScramCredential, derive_scram_credential, derive_scram_from_salted_password,
    random_salt, verify_password_against_scram,
};
pub use tls::{
    TlsConfig, build_tls_acceptor, build_tls_connector, connect_tls, extract_peer_principal,
    extract_principal_from_der,
};

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64;
    use hmac::{Hmac, Mac};
    use pbkdf2::pbkdf2_hmac;
    use sha2::{Digest, Sha256};
    use std::collections::{BTreeMap, HashSet};
    use tempfile::TempDir;

    #[test]
    fn sasl_plain_auth_success_and_failure() {
        let mut creds = CredentialLookup::default();
        creds
            .static_users
            .insert("alice".into(), "secret123".into());

        let mut sess = SaslServerSession::new(SaslMechanism::Plain);
        let out = sess.step(b"\0alice\0secret123", &creds).unwrap();
        match out {
            SaslStepOutput::Complete { principal, .. } => {
                assert_eq!(principal, Principal::user("alice"));
            }
            _ => panic!("expected Complete"),
        }

        let mut sess_bad = SaslServerSession::new(SaslMechanism::Plain);
        assert!(sess_bad.step(b"\0alice\0wrong", &creds).is_err());
    }

    #[test]
    fn sasl_scram_sha256_full_rfc5802_exchange() {
        let salt = b"0123456789abcdef".to_vec();
        let cred = derive_scram_credential(SaslMechanism::ScramSha256, b"s3cr3t!", salt, 4096);
        let mut creds = CredentialLookup::default();
        creds
            .scram_users
            .insert(("bob".into(), SaslMechanism::ScramSha256), cred);

        let mut server = SaslServerSession::new(SaslMechanism::ScramSha256);

        // Client first message
        let client_first_bare = "n=bob,r=clientnonce123";
        let client_first = format!("n,,{client_first_bare}");
        let server_first_bytes = match server.step(client_first.as_bytes(), &creds).unwrap() {
            SaslStepOutput::Continue(b) => b,
            _ => panic!("expected Continue"),
        };
        let server_first = String::from_utf8(server_first_bytes).unwrap();

        // Parse server-first: r=...,s=...,i=...
        let mut parts = BTreeMap::new();
        for p in server_first.split(',') {
            let (k, v) = p.split_once('=').unwrap();
            parts.insert(k, v);
        }
        let combined_nonce = parts["r"];
        let server_salt = BASE64.decode(parts["s"]).unwrap();
        let iterations: u32 = parts["i"].parse().unwrap();

        // Client computes proof per RFC 5802
        let mut salted_pw = [0u8; 32];
        pbkdf2_hmac::<Sha256>(b"s3cr3t!", &server_salt, iterations, &mut salted_pw);

        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&salted_pw).unwrap();
        mac.update(b"Client Key");
        let client_key = mac.finalize().into_bytes();
        let stored_key = Sha256::digest(client_key);

        let without_proof = format!("c=biws,r={combined_nonce}");
        let auth_msg = format!("{client_first_bare},{server_first},{without_proof}");

        let mut mac2 = <Hmac<Sha256> as Mac>::new_from_slice(&stored_key).unwrap();
        mac2.update(auth_msg.as_bytes());
        let client_sig = mac2.finalize().into_bytes();

        let proof: Vec<u8> = client_key
            .iter()
            .zip(client_sig.iter())
            .map(|(a, b)| a ^ b)
            .collect();
        let client_final = format!("{without_proof},p={}", BASE64.encode(&proof));

        match server.step(client_final.as_bytes(), &creds).unwrap() {
            SaslStepOutput::Complete {
                principal,
                final_response,
            } => {
                assert_eq!(principal, Principal::user("bob"));
                let resp = String::from_utf8(final_response).unwrap();
                assert!(resp.starts_with("v="));
            }
            _ => panic!("expected Complete"),
        }
    }

    #[test]
    fn acl_authorizer_precedence_and_prefixed_matching() {
        let mut supers = HashSet::new();
        supers.insert("User:admin".to_string());
        let auth = Authorizer::new(AuthorizerConfig {
            enabled: true,
            super_users: supers,
            allow_everyone_if_no_acl_found: false,
        });

        let acls = vec![
            AclBinding {
                resource_type: ResourceType::Topic,
                resource_name: "prod-".into(),
                pattern_type: PatternType::Prefixed,
                principal: "User:alice".into(),
                host: "*".into(),
                operation: AclOperation::Write,
                permission_type: AclPermissionType::Allow,
            },
            AclBinding {
                resource_type: ResourceType::Topic,
                resource_name: "prod-secret".into(),
                pattern_type: PatternType::Literal,
                principal: "User:alice".into(),
                host: "*".into(),
                operation: AclOperation::Write,
                permission_type: AclPermissionType::Deny,
            },
        ];

        // Super user bypasses everything
        assert!(auth.authorize(
            &acls,
            &Principal::user("admin"),
            "127.0.0.1",
            ResourceType::Topic,
            "prod-secret",
            AclOperation::Write,
        ));
        // Prefixed Allow grants Write and implies Describe
        assert!(auth.authorize(
            &acls,
            &Principal::user("alice"),
            "127.0.0.1",
            ResourceType::Topic,
            "prod-orders",
            AclOperation::Write,
        ));
        assert!(auth.authorize(
            &acls,
            &Principal::user("alice"),
            "127.0.0.1",
            ResourceType::Topic,
            "prod-orders",
            AclOperation::Describe,
        ));
        // Explicit Deny overrides Prefixed Allow
        assert!(!auth.authorize(
            &acls,
            &Principal::user("alice"),
            "127.0.0.1",
            ResourceType::Topic,
            "prod-secret",
            AclOperation::Write,
        ));
        // Unrelated user denied
        assert!(!auth.authorize(
            &acls,
            &Principal::user("eve"),
            "127.0.0.1",
            ResourceType::Topic,
            "prod-orders",
            AclOperation::Read,
        ));
    }

    #[test]
    fn tls_acceptor_loads_self_signed_cert() {
        let tmp = TempDir::new().unwrap();
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert_path = tmp.path().join("server.crt");
        let key_path = tmp.path().join("server.key");
        std::fs::write(&cert_path, certified.cert.pem()).unwrap();
        std::fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();

        let _acceptor = build_tls_acceptor(&TlsConfig {
            cert_path,
            key_path,
            client_ca_path: None,
            require_client_auth: false,
        })
        .unwrap();
    }

    #[test]
    fn x509_principal_uses_rfc2253_subject_dn() {
        let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "systemtest");
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key_pair).unwrap();
        let principal = extract_principal_from_der(cert.der().as_ref()).unwrap();
        assert_eq!(principal, Principal::user("CN=systemtest"));

        params.distinguished_name = rcgen::DistinguishedName::new();
        params
            .distinguished_name
            .push(rcgen::DnType::OrganizationName, "Example, Inc.");
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "client");
        let cert = params.self_signed(&key_pair).unwrap();
        assert_eq!(
            extract_principal_from_der(cert.der().as_ref()).unwrap(),
            Principal::user(r"CN=client,O=Example\, Inc.")
        );
    }

    #[test]
    fn sasl_client_session_plain_and_scram_handshake() {
        let mut creds = CredentialLookup::default();
        creds
            .static_users
            .insert("kafka".into(), "kafka-secret".into());

        for mech in [
            SaslMechanism::Plain,
            SaslMechanism::ScramSha256,
            SaslMechanism::ScramSha512,
        ] {
            let mut client = SaslClientSession::new(mech, "kafka".into(), "kafka-secret".into());
            let mut server = SaslServerSession::new(mech);
            let mut msg = Some(client.initial_response().unwrap());
            let mut authed = None;
            while let Some(cbytes) = msg {
                match server.step(&cbytes, &creds).unwrap() {
                    SaslStepOutput::Continue(challenge) => {
                        msg = client.step(&challenge).unwrap();
                    }
                    SaslStepOutput::Complete {
                        principal,
                        final_response,
                    } => {
                        assert_eq!(client.step(&final_response).unwrap(), None);
                        authed = Some(principal);
                        msg = None;
                    }
                }
            }
            assert_eq!(authed, Some(Principal::user("kafka")));
        }
    }
}
