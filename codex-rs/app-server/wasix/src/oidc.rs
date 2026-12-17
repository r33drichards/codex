//! OIDC bearer-token validation against an issuer's JWKS.
//!
//! When `OIDC_ISSUER` is set, a WebSocket client may authenticate with a
//! JWT issued by that issuer (e.g. a Keycloak realm) instead of the shared
//! `APP_TOKEN`. Any valid token from the realm is accepted; there is no
//! audience or role gate. RS256 verification is hand-rolled on pure-Rust
//! `rsa`/`sha2` so the WASIX build needs no native crypto.

use base64ct::{Base64UrlUnpadded, Encoding};
use reqwest::Client;
use rsa::{Pkcs1v15Sign, RsaPublicKey, traits::PublicKeyParts};
use serde_json::Value as V;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Clock-skew allowance for `exp`/`nbf`, in seconds.
const LEEWAY_SECS: i64 = 60;
/// Minimum interval between JWKS refreshes triggered by an unknown `kid`.
const REFRESH_INTERVAL: Duration = Duration::from_secs(60);

pub struct Oidc {
    issuer: String,
    client: Client,
    keys: Mutex<HashMap<String, RsaPublicKey>>,
    last_refresh: Mutex<Option<Instant>>,
}

fn b64url(data: &str) -> Option<Vec<u8>> {
    Base64UrlUnpadded::decode_vec(data).ok()
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Verify signature and claims for `token` against a single key.
/// Split out from JWKS fetching so tests can exercise it directly.
fn verify_with_key(token: &str, issuer: &str, key: &RsaPublicKey, now: i64) -> bool {
    let mut parts = token.split('.');
    let (Some(header), Some(payload), Some(signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let Some(header_json) = b64url(header) else {
        return false;
    };
    let Ok(header_json) = serde_json::from_slice::<V>(&header_json) else {
        return false;
    };
    if header_json["alg"] != "RS256" {
        return false;
    }
    let Some(payload_json) = b64url(payload) else {
        return false;
    };
    let Ok(claims) = serde_json::from_slice::<V>(&payload_json) else {
        return false;
    };
    if claims["iss"].as_str() != Some(issuer) {
        return false;
    }
    let Some(exp) = claims["exp"].as_i64() else {
        return false;
    };
    if now > exp + LEEWAY_SECS {
        return false;
    }
    if let Some(nbf) = claims["nbf"].as_i64()
        && now + LEEWAY_SECS < nbf
    {
        return false;
    }
    let Some(signature) = b64url(signature) else {
        return false;
    };
    let hashed = Sha256::digest(format!("{header}.{payload}").as_bytes());
    key.verify(Pkcs1v15Sign::new::<Sha256>(), &hashed, &signature)
        .is_ok()
}

/// Extract `kid` from a token header without verifying anything.
fn token_kid(token: &str) -> Option<String> {
    let header = token.split('.').next()?;
    let header_json = serde_json::from_slice::<V>(&b64url(header)?).ok()?;
    header_json["kid"].as_str().map(str::to_owned)
}

/// Parse a JWKS document into RSA keys by `kid`. Non-RSA keys are skipped.
fn parse_jwks(doc: &V) -> HashMap<String, RsaPublicKey> {
    let mut keys = HashMap::new();
    let Some(entries) = doc["keys"].as_array() else {
        return keys;
    };
    for entry in entries {
        if entry["kty"] != "RSA" {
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
        if let Ok(key) = key {
            keys.insert(kid.to_owned(), key);
        }
    }
    keys
}

impl Oidc {
    pub fn new(issuer: String, client: Client) -> Self {
        Self {
            issuer: issuer.trim_end_matches('/').to_owned(),
            client,
            keys: Mutex::new(HashMap::new()),
            last_refresh: Mutex::new(None),
        }
    }

    async fn refresh_keys(&self) -> bool {
        {
            let mut last = self.last_refresh.lock().unwrap();
            if last.is_some_and(|t| t.elapsed() < REFRESH_INTERVAL) {
                return false;
            }
            *last = Some(Instant::now());
        }
        let discovery_url = format!("{}/.well-known/openid-configuration", self.issuer);
        let Ok(doc) = self
            .client
            .get(&discovery_url)
            .send()
            .await
            .and_then(|r| r.error_for_status())
        else {
            return false;
        };
        let Ok(doc) = doc.json::<V>().await else {
            return false;
        };
        if doc["issuer"].as_str() != Some(self.issuer.as_str()) {
            return false;
        }
        let Some(jwks_uri) = doc["jwks_uri"].as_str() else {
            return false;
        };
        let Ok(jwks) = self
            .client
            .get(jwks_uri)
            .send()
            .await
            .and_then(|r| r.error_for_status())
        else {
            return false;
        };
        let Ok(jwks) = jwks.json::<V>().await else {
            return false;
        };
        let keys = parse_jwks(&jwks);
        if keys.is_empty() {
            return false;
        }
        *self.keys.lock().unwrap() = keys;
        true
    }

    /// True when `token` is a valid JWT from the configured issuer.
    /// Fails closed on any fetch or parse error.
    pub async fn validate(&self, token: &str) -> bool {
        let Some(kid) = token_kid(token) else {
            return false;
        };
        let key = self.keys.lock().unwrap().get(&kid).cloned();
        let key = match key {
            Some(key) => Some(key),
            None => {
                self.refresh_keys().await;
                self.keys.lock().unwrap().get(&kid).cloned()
            }
        };
        let Some(key) = key else {
            return false;
        };
        verify_with_key(token, &self.issuer, &key, now_secs())
    }
}

// RsaPublicKey is Clone in rsa 0.9; keep the parts trait import used.
#[allow(dead_code)]
fn _key_size(key: &RsaPublicKey) -> usize {
    key.size()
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

    #[test]
    fn valid_token_accepted() {
        let token = sign(json!({"iss": ISSUER, "exp": 2000, "sub": "user"}));
        assert!(verify_with_key(&token, ISSUER, &public_key(), 1000));
        assert_eq!(token_kid(&token).as_deref(), Some("test-key"));
    }

    #[test]
    fn expired_token_rejected() {
        let token = sign(json!({"iss": ISSUER, "exp": 900}));
        assert!(!verify_with_key(&token, ISSUER, &public_key(), 1000));
    }

    #[test]
    fn wrong_issuer_rejected() {
        let token = sign(json!({"iss": "https://evil.example/realms/codex", "exp": 2000}));
        assert!(!verify_with_key(&token, ISSUER, &public_key(), 1000));
    }

    #[test]
    fn bad_signature_rejected() {
        let token = sign(json!({"iss": ISSUER, "exp": 2000}));
        let mut parts: Vec<&str> = token.split('.').collect();
        let forged_payload = Base64UrlUnpadded::encode_string(
            json!({"iss": ISSUER, "exp": 9999}).to_string().as_bytes(),
        );
        parts[1] = &forged_payload;
        assert!(!verify_with_key(
            &parts.join("."),
            ISSUER,
            &public_key(),
            1000
        ));
    }

    #[test]
    fn jwks_parsing_and_unknown_kid() {
        let doc = json!({"keys": [
            {"kty": "RSA", "kid": "test-key", "n": N, "e": E},
            {"kty": "EC", "kid": "ec-key", "n": N, "e": E},
            {"kty": "RSA", "kid": "broken", "n": "!!!", "e": E}
        ]});
        let keys = parse_jwks(&doc);
        assert_eq!(keys.len(), 1);
        assert!(keys.contains_key("test-key"));
        assert!(!keys.contains_key("unknown-kid"));
    }
}
