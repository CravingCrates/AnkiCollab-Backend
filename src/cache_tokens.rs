use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use time::{OffsetDateTime, SignedDuration};

type HmacSha256 = Hmac<Sha256>;

const TOKEN_VERSION: u8 = 1;

#[derive(Clone)]
pub struct CacheTokenService {
    secret: Arc<Vec<u8>>,
    ttl: Duration,
}

impl CacheTokenService {
    pub fn new(secret: Vec<u8>, ttl: Duration) -> Result<Self, CacheTokenError> {
        if secret.len() < 32 {
            return Err(CacheTokenError::InvalidSecret);
        }

        Ok(Self {
            secret: Arc::new(secret),
            ttl,
        })
    }

    pub fn generate_token(&self, params: CacheTokenParams) -> Result<String, CacheTokenError> {
        let exp = Self::expiry_from_duration(self.ttl)?;
        let claims = CacheTokenClaims {
            deck_hash: params.deck_hash,
            s3_key: params.s3_key,
            content_type: params.content_type,
            exp,
        };

        self.encode(claims)
    }

    pub fn verify_token(&self, token: &str) -> Result<CacheTokenClaims, CacheTokenError> {
        let envelope = self.decode(token)?;
        if envelope.version != TOKEN_VERSION {
            return Err(CacheTokenError::UnsupportedVersion(envelope.version));
        }

        Self::ensure_not_expired(envelope.claims.exp)?;
        Ok(envelope.claims)
    }

    fn encode(&self, claims: CacheTokenClaims) -> Result<String, CacheTokenError> {
        let envelope = TokenEnvelope {
            version: TOKEN_VERSION,
            claims,
        };

        let payload_bytes =
            serde_json::to_vec(&envelope).map_err(CacheTokenError::Serialization)?;

        let mut mac =
            HmacSha256::new_from_slice(&self.secret).map_err(|_| CacheTokenError::InvalidSecret)?;
        mac.update(&payload_bytes);
        let signature = mac.finalize().into_bytes();

        let payload_b64 = URL_SAFE_NO_PAD.encode(&payload_bytes);
        let signature_b64 = URL_SAFE_NO_PAD.encode(signature);

        Ok(format!("{payload_b64}.{signature_b64}"))
    }

    fn decode(&self, token: &str) -> Result<TokenEnvelope, CacheTokenError> {
        let mut parts = token.split('.');
        let payload_part = parts.next().ok_or(CacheTokenError::InvalidFormat)?;
        let signature_part = parts.next().ok_or(CacheTokenError::InvalidFormat)?;

        if parts.next().is_some() {
            return Err(CacheTokenError::InvalidFormat);
        }

        let payload_bytes = URL_SAFE_NO_PAD
            .decode(payload_part)
            .map_err(CacheTokenError::Decode)?;
        let signature = URL_SAFE_NO_PAD
            .decode(signature_part)
            .map_err(CacheTokenError::Decode)?;

        let mut mac =
            HmacSha256::new_from_slice(&self.secret).map_err(|_| CacheTokenError::InvalidSecret)?;
        mac.update(&payload_bytes);
        mac.verify_slice(&signature)
            .map_err(|_| CacheTokenError::InvalidSignature)?;

        let envelope: TokenEnvelope =
            serde_json::from_slice(&payload_bytes).map_err(CacheTokenError::Serialization)?;

        Ok(envelope)
    }

    fn expiry_from_duration(duration: Duration) -> Result<i64, CacheTokenError> {
        let ttl = SignedDuration::try_from(duration).map_err(|_| CacheTokenError::InvalidTtl)?;
        Ok(OffsetDateTime::now_utc()
            .checked_add(ttl)
            .ok_or(CacheTokenError::InvalidTtl)?
            .unix_timestamp())
    }

    fn ensure_not_expired(exp: i64) -> Result<(), CacheTokenError> {
        if OffsetDateTime::now_utc().unix_timestamp() > exp {
            return Err(CacheTokenError::Expired);
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum CacheTokenError {
    InvalidSecret,
    InvalidTtl,
    InvalidFormat,
    InvalidSignature,
    Expired,
    UnsupportedVersion(u8),
    Decode(base64::DecodeError),
    Serialization(serde_json::Error),
}

impl std::fmt::Display for CacheTokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidSecret => {
                write!(f, "Cache token secret must be at least 32 bytes")
            }
            Self::InvalidTtl => write!(f, "Invalid token TTL"),
            Self::InvalidFormat => write!(f, "Invalid token format"),
            Self::InvalidSignature => write!(f, "Invalid token signature"),
            Self::Expired => write!(f, "Token expired"),
            Self::UnsupportedVersion(v) => write!(f, "Unsupported token version: {v}"),
            Self::Decode(err) => write!(f, "Token decode error: {err}"),
            Self::Serialization(err) => write!(f, "Token serialization error: {err}"),
        }
    }
}

impl std::error::Error for CacheTokenError {}

#[derive(Debug, Clone)]
pub struct CacheTokenParams {
    pub deck_hash: String,
    pub s3_key: String,
    pub content_type: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct CacheTokenClaims {
    pub deck_hash: String,
    pub s3_key: String,
    pub content_type: Option<String>,
    pub exp: i64,
}

#[derive(Serialize, Deserialize)]
struct TokenEnvelope {
    version: u8,
    claims: CacheTokenClaims,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_service(ttl: Duration) -> CacheTokenService {
        CacheTokenService::new(vec![0xAB; 32], ttl).expect("valid test secret")
    }

    #[test]
    fn token_round_trip_succeeds() {
        let service = test_service(Duration::from_secs(60));
        let token = service
            .generate_token(CacheTokenParams {
                deck_hash: "deck_hash_value".to_string(),
                s3_key: "decks/deck_hash_value/cache.zip".to_string(),
                content_type: Some("application/zip".to_string()),
            })
            .expect("token generation should succeed");

        let claims = service
            .verify_token(&token)
            .expect("fresh token should verify");
        assert_eq!(claims.deck_hash, "deck_hash_value");
        assert_eq!(claims.s3_key, "decks/deck_hash_value/cache.zip");
        assert_eq!(claims.content_type.as_deref(), Some("application/zip"));
        assert!(claims.exp >= OffsetDateTime::now_utc().unix_timestamp());
    }

    #[test]
    fn expired_token_is_rejected() {
        let service = test_service(Duration::from_secs(60));
        let token = service
            .encode(CacheTokenClaims {
                deck_hash: "deck_hash_value".to_string(),
                s3_key: "decks/deck_hash_value/cache.zip".to_string(),
                content_type: None,
                exp: OffsetDateTime::now_utc().unix_timestamp() - 10,
            })
            .expect("encoding expired token should succeed");

        let err = service
            .verify_token(&token)
            .expect_err("expired token must fail verification");
        assert!(matches!(err, CacheTokenError::Expired));
    }

    #[test]
    fn overflowing_ttl_returns_invalid_ttl() {
        assert!(matches!(
            CacheTokenService::expiry_from_duration(Duration::MAX),
            Err(CacheTokenError::InvalidTtl)
        ));
        assert!(matches!(
            CacheTokenService::expiry_from_duration(Duration::from_secs(i64::MAX.cast_unsigned())),
            Err(CacheTokenError::InvalidTtl)
        ));
    }
}
