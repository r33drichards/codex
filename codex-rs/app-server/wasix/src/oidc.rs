//! Authenticate a WebSocket upgrade with an issuer-signed RS256 JWT.
//! Only the operator's HTTPS discovery URL determines which keys we trust.

use anyhow::{Context, Result, ensure};
use base64ct::{Base64UrlUnpadded, Encoding};
use reqwest::{Client, Url};
use rsa::{Pkcs1v15Sign, RsaPublicKey, traits::PublicKeyParts};
use serde_json::Value as V;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    env,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

/// Bound the lifetime of removed keys, even if clients keep presenting the same kid.
const KEY_TTL: Duration = Duration::from_secs(15 * 60);
const REFRESH_INTERVAL: Duration = Duration::from_secs(60);

pub struct Oidc {
    policy: Policy,
    client: Client,
    cache: Mutex<KeyCache>,
}

struct Policy {
    issuer: String,
    audience: String,
    subjects: Option<Vec<String>>,
}

#[derive(Default)]
struct KeyCache {
    keys: HashMap<String, RsaPublicKey>,
    fetched: Option<Instant>,
    attempted: Option<Instant>,
}

fn https_url(raw: &str) -> bool {
    Url::parse(raw).is_ok_and(|url| {
        url.scheme() == "https"
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
    })
}

fn setting(name: &str) -> Result<String> {
    let value =
        env::var(name).with_context(|| format!("set {name} for WebSocket authentication"))?;
    ensure!(!value.is_empty() && value.trim() == value, "invalid {name}");
    Ok(value)
}

fn parse_subjects(single: Option<String>, multiple: Option<String>) -> Result<Option<Vec<String>>> {
    let mut subjects: Vec<String> = Vec::new();
    if let Some(subject) = single {
        subjects.push(subject);
    }
    if let Some(list) = multiple {
        for entry in list.split(',') {
            let entry = entry.trim();
            ensure!(!entry.is_empty(), "OIDC_SUBJECTS contains an empty entry");
            if !subjects.iter().any(|s| s == entry) {
                subjects.push(entry.to_owned());
            }
        }
    }
    Ok((!subjects.is_empty()).then_some(subjects))
}

fn configured_subjects(private_account: bool) -> Result<Option<Vec<String>>> {
    let single = env::var_os("OIDC_SUBJECT").map(|_| setting("OIDC_SUBJECT")).transpose()?;
    let multiple = env::var_os("OIDC_SUBJECTS")
        .map(|_| setting("OIDC_SUBJECTS"))
        .transpose()?;
    let subjects = parse_subjects(single, multiple)?;
    ensure!(
        !private_account || subjects.is_some(),
        "set OIDC_SUBJECT or OIDC_SUBJECTS for WebSocket authentication"
    );
    Ok(subjects)
}

impl Policy {
    fn configured(private_account: bool) -> Result<Self> {
        let issuer = setting("OIDC_ISSUER")?;
        ensure!(
            https_url(&issuer) && !issuer.contains('?') && !issuer.chars().any(char::is_whitespace),
            "OIDC_ISSUER must be an HTTPS issuer URL"
        );
        let audience = setting("OIDC_AUDIENCE")?;
        // A ChatGPT login, its credentials and its threads belong to the owner;
        // OIDC_SUBJECTS may additionally allow named service subjects (for
        // example a debugging agent's client-credentials identity).
        let subjects = configured_subjects(private_account)?;
        Ok(Self {
            issuer,
            audience,
            subjects,
        })
    }

    fn accepts(&self, claims: &V, now: u64) -> bool {
        if claims["iss"].as_str() != Some(&self.issuer)
            || !claims["exp"].as_u64().is_some_and(|exp| now < exp)
            || claims
                .get("nbf")
                .is_some_and(|nbf| !nbf.as_u64().is_some_and(|t| t <= now))
            || self.subjects.as_ref().is_some_and(|subjects| {
                !claims["sub"]
                    .as_str()
                    .is_some_and(|sub| subjects.iter().any(|s| s == sub))
            })
        {
            return false;
        }
        match &claims["aud"] {
            V::String(aud) => aud == &self.audience,
            V::Array(aud) => {
                aud.iter().all(V::is_string)
                    && aud.iter().any(|v| v.as_str() == Some(&self.audience))
            }
            _ => false,
        }
    }
}

fn b64url(data: &str) -> Option<Vec<u8>> {
    Base64UrlUnpadded::decode_vec(data).ok()
}

struct Jwt<'a> {
    kid: String,
    signed: &'a str,
    payload: &'a str,
    signature: Vec<u8>,
}

impl<'a> Jwt<'a> {
    fn parse(token: &'a str) -> Option<Self> {
        let (signed, signature) = token.rsplit_once('.')?;
        let (header, payload) = signed.split_once('.')?;
        let header: V = serde_json::from_slice(&b64url(header)?).ok()?;
        let kid = header["kid"].as_str()?;
        if header["alg"] != "RS256"
            || header.get("crit").is_some()
            || kid.is_empty()
            || payload.is_empty()
            || payload.contains('.')
            || signature.is_empty()
        {
            return None;
        }
        Some(Self {
            kid: kid.to_owned(),
            signed,
            payload,
            signature: b64url(signature)?,
        })
    }

    fn verify(&self, policy: &Policy, key: &RsaPublicKey, now: u64) -> bool {
        let hashed = Sha256::digest(self.signed.as_bytes());
        if key
            .verify(Pkcs1v15Sign::new::<Sha256>(), &hashed, &self.signature)
            .is_err()
        {
            return false;
        }
        b64url(self.payload)
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .is_some_and(|claims| policy.accepts(&claims, now))
    }
}

/// Parse a JWKS document into RSA keys by `kid`. Non-RSA keys are skipped.
fn parse_jwks(doc: &V) -> HashMap<String, RsaPublicKey> {
    let mut keys = HashMap::new();
    let Some(entries) = doc["keys"].as_array() else {
        return keys;
    };
    for entry in entries {
        if entry["kty"] != "RSA"
            || entry.get("alg").is_some_and(|alg| alg != "RS256")
            || entry.get("use").is_some_and(|use_| use_ != "sig")
            || entry.get("key_ops").is_some_and(|ops| {
                !ops.as_array()
                    .is_some_and(|ops| ops.iter().any(|op| op == "verify"))
            })
        {
            continue;
        }
        let (Some(kid), Some(n), Some(e)) = (
            entry["kid"].as_str(),
            entry["n"].as_str(),
            entry["e"].as_str(),
        ) else {
            continue;
        };
        let (Some(n), Some(e)) = (b64url(n), b64url(e)) else {
            continue;
        };
        let key = RsaPublicKey::new(
            rsa::BigUint::from_bytes_be(&n),
            rsa::BigUint::from_bytes_be(&e),
        );
        if let Ok(key) = key
            && key.n().bits() >= 2048
            && !kid.is_empty()
        {
            keys.insert(kid.to_owned(), key);
        }
    }
    keys
}

impl Oidc {
    pub fn configured(client: Client, private_account: bool) -> Result<Self> {
        Ok(Self {
            policy: Policy::configured(private_account)?,
            client,
            cache: Mutex::default(),
        })
    }

    async fn fetch(&self, url: &str) -> Option<V> {
        self.client
            .get(url)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?
            .json()
            .await
            .ok()
    }

    async fn discover(&self) -> Option<HashMap<String, RsaPublicKey>> {
        let issuer = &self.policy.issuer;
        let url = format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        );
        let doc = self.fetch(&url).await?;
        if doc["issuer"].as_str() != Some(issuer) {
            return None;
        }
        let jwks_uri = doc["jwks_uri"].as_str().filter(|uri| https_url(uri))?;
        let keys = parse_jwks(&self.fetch(jwks_uri).await?);
        (!keys.is_empty()).then_some(keys)
    }

    async fn key(&self, kid: &str) -> Option<RsaPublicKey> {
        // Coalesce concurrent cold starts. An unknown kid can trigger a refresh
        // for key rotation, but never more than once per minute.
        let mut cache = self.cache.lock().await;
        if cache.fetched.is_some_and(|t| t.elapsed() < KEY_TTL)
            && let Some(key) = cache.keys.get(kid)
        {
            return Some(key.clone());
        }
        if cache
            .attempted
            .is_some_and(|t| t.elapsed() < REFRESH_INTERVAL)
        {
            return None;
        }
        cache.attempted = Some(Instant::now());
        cache.keys = self.discover().await?;
        cache.fetched = Some(Instant::now());
        cache.keys.get(kid).cloned()
    }

    pub async fn validate(&self, token: &str) -> bool {
        let Some(jwt) = Jwt::parse(token) else {
            return false;
        };
        let Some(key) = self.key(&jwt.kid).await else {
            return false;
        };
        let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) else {
            return false;
        };
        jwt.verify(&self.policy, &key, now.as_secs())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsa::{RsaPrivateKey, pkcs1v15::SigningKey};
    use serde_json::json;
    use signature::{SignatureEncoding, Signer};

    const ISSUER: &str = "https://keycloak.example/realms/codex";
    // Throwaway 2048-bit test keypair (generated for these tests only).
    const N: &str = "0Ygsj5K6BsY3vgOqP2RrSiv67nFW63Kgs21POGpi3MaWvVOWvDt6oAL7jZYn_09crjHhZwaw0NBJXsEemg_WaO6FzNE0kWvxD1WkgSZoiJOpOehpcTe5GsArDO-kLGkueCoA5mhTifFIAdhVJuREzUtsMS-sdFu-ShyD-KEK79M-PveTcyHhlJ1ip691DcWoFn3VpZmyRg_B6WgvCkbFcrJnidIZDyKaQMP0pmVX4AGPsLVbXr05kYnfOuv4VqtuZ2u8bg0nvsNn1yuneBSx4VTaC9k5cW1UdhTJRMDQdSx_VSqrjZgrlGebMHq6oNfM3Ywh_wgJkIHaFdMtaHf3SQ";
    const E: &str = "AQAB";
    const D: &str = "Zun-QjJpn58y_iIvnnUbe5k53nuFb01QMY7_2TMP85jq7yNN40y2SmqaVN9J1ma3uV65xARS-sDAxRkewe3JIQviDPTGqPqrEYRmb5ds7kG9G7qVoe9rRYuJbbh2JgXte7qayq2-Ncyjl-VQ7aAj7MtGG3h585qU0joe1gQtcAkAzmK4edQjYzg_K6hKng0k2hVdYGSnDx6lFGHfxay9Zjr9w167OFbPJLYRgbzRiCdIfNmC3t0BRB2y4GgQ7PZkOto0rgMkHCWCaVISr-G48MlXqBx6oMrYIZEIbeEiVl6y7fTAyA1SAuuUw92Cggn_gYf1oEbqJWIQaNHJWn-B";
    const P: &str = "9eZ7RWmXNO4FQXgXDJGtqMwV5Yzgi4tCGHOPaX_x5n23QTb-mUX9jBKjmvDWTVJLAc4s4P6PNVVkBsU4-pNswdhXnARfZn-C2skGN_9fQHCx11WTC5HeUSpIWoCsdXY2uIJu7P6ouxVdfYaKSAYBTN3KuRqOkLCA23Iz-42dYck";
    const Q: &str = "2iNME_l1h6SqbU6XddIbFhRcZpzXQNf1n84yGVjnVW4FagDMMgobwQuy86ntV4gMORc4LvmY9iYaLmvfTYG-vptzxev6zXuofarpgDzzdmH3i3g4ic3RG1_YZtWXukQyPHHPwQqcBQVq2osb7h5P8J6Wkn3NbGikqkdH6x-8qYE";

    fn bigint(s: &str) -> rsa::BigUint {
        rsa::BigUint::from_bytes_be(&b64url(s).unwrap())
    }

    fn private_key() -> RsaPrivateKey {
        RsaPrivateKey::from_components(bigint(N), bigint(E), bigint(D), vec![bigint(P), bigint(Q)])
            .unwrap()
    }

    fn sign(claims: V) -> String {
        let header = json!({"alg": "RS256", "typ": "JWT", "kid": "test-key"});
        let input = format!(
            "{}.{}",
            Base64UrlUnpadded::encode_string(header.to_string().as_bytes()),
            Base64UrlUnpadded::encode_string(claims.to_string().as_bytes())
        );
        let signing_key = SigningKey::<Sha256>::new(private_key());
        let signature = signing_key.sign(input.as_bytes());
        format!(
            "{input}.{}",
            Base64UrlUnpadded::encode_string(&signature.to_bytes())
        )
    }

    fn public_key() -> RsaPublicKey {
        RsaPublicKey::new(bigint(N), bigint(E)).unwrap()
    }

    fn policy() -> Policy {
        Policy {
            issuer: ISSUER.to_owned(),
            audience: "codex".to_owned(),
            subjects: Some(vec!["owner".to_owned()]),
        }
    }

    fn claims() -> V {
        json!({"iss": ISSUER, "aud": "codex", "sub": "owner", "exp": 2000})
    }

    #[test]
    fn signed_access_token() {
        let token = sign(claims());
        let jwt = Jwt::parse(&token).unwrap();
        assert_eq!(jwt.kid, "test-key");
        assert!(jwt.verify(&policy(), &public_key(), 1000));
        assert!(!jwt.verify(&policy(), &public_key(), 2000));
    }

    #[test]
    fn issuer_audience_and_subject_must_match() {
        let mut c = claims();
        c["aud"] = json!(["other", "codex"]);
        assert!(policy().accepts(&c, 1000));
        for (name, value) in [
            ("iss", json!("https://example.invalid")),
            ("aud", json!("other")),
            ("aud", json!(["codex", 1])),
            ("sub", json!("someone-else")),
            ("nbf", json!(1001)),
            ("nbf", json!("1000")),
            ("exp", json!(999)),
        ] {
            let mut invalid = c.clone();
            invalid[name] = value;
            assert!(!policy().accepts(&invalid, 1000), "{name}");
        }
        for name in ["iss", "aud", "sub", "exp"] {
            let mut missing = c.clone();
            missing.as_object_mut().unwrap().remove(name);
            assert!(!policy().accepts(&missing, 1000), "{name}");
        }
    }

    #[test]
    fn subject_filter_is_optional_for_an_api_key_provider() {
        let mut p = policy();
        p.subjects = None;
        let mut c = claims();
        c["sub"] = json!("another-user");
        assert!(p.accepts(&c, 1000));
        c["aud"] = json!("another-app");
        assert!(!p.accepts(&c, 1000));
    }

    #[test]
    fn reject_static_bearer_and_unsupported_algorithms() {
        assert!(Jwt::parse("old-opaque-websocket-secret").is_none());
        for header in [
            json!({"alg":"none","kid":"test-key"}),
            json!({"alg":"HS256","kid":"test-key"}),
            json!({"alg":"RS256"}),
            json!({"alg":"RS256","kid":"test-key","crit":["unknown"]}),
        ] {
            let header = Base64UrlUnpadded::encode_string(header.to_string().as_bytes());
            assert!(Jwt::parse(&format!("{header}.e30.AA")).is_none());
        }
    }

    #[test]
    fn bad_signature_rejected() {
        let token = sign(claims());
        let mut parts: Vec<&str> = token.split('.').collect();
        let mut modified = claims();
        modified["exp"] = json!(9999);
        let payload = Base64UrlUnpadded::encode_string(modified.to_string().as_bytes());
        parts[1] = &payload;
        assert!(
            !Jwt::parse(&parts.join("."))
                .unwrap()
                .verify(&policy(), &public_key(), 1000)
        );
    }


    #[test]
    fn multiple_subjects_are_each_allowed() {
        let mut p = policy();
        p.subjects = parse_subjects(
            Some("owner".to_owned()),
            Some("svc-debug, owner ,svc-other".to_owned()),
        )
        .unwrap();
        for sub in ["owner", "svc-debug", "svc-other"] {
            let mut c = claims();
            c["sub"] = json!(sub);
            assert!(p.accepts(&c, 1000), "{sub}");
        }
        let mut c = claims();
        c["sub"] = json!("stranger");
        assert!(!p.accepts(&c, 1000));
        assert!(parse_subjects(None, Some("a,,b".to_owned())).is_err());
        assert_eq!(parse_subjects(None, None).unwrap(), None);
    }

    #[test]
    fn jwks_only_accepts_rsa_signing_keys() {
        let doc = json!({"keys": [
            {"kty": "RSA", "kid": "test-key", "n": N, "e": E},
            {"kty": "RSA", "kid": "enc", "n": N, "e": E, "use":"enc"},
            {"kty": "RSA", "kid": "other", "n": N, "e": E, "alg":"RS512"},
            {"kty": "EC", "kid": "ec-key", "n": N, "e": E},
            {"kty": "RSA", "kid": "broken", "n": "!!!", "e": E}
        ]});
        let keys = parse_jwks(&doc);
        assert_eq!(keys.len(), 1);
        assert!(keys.contains_key("test-key"));
    }
}
