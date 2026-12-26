use hmac::{Hmac, Mac};
use pgrx::prelude::*;
use pgrx::spi::SpiClient;
use sha2::Sha256;

use crate::client::protocol_error_response;
use synchro_core::contract::ProtocolErrorCode;

type HmacSha256 = Hmac<Sha256>;

const WAKEUP_ROUTING_DOMAIN: &[u8] = b"synchro:v3:wakeup-routing-key:v1\0";
const MAX_WAKEUP_KEYS_PER_NOTIFY: usize = 64;
pub(crate) const WAKEUP_CHANNEL: &str = "synchro_wakeup_v1";

pub(crate) fn compute_routing_key(cursor_secret: &str, scope_id: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(cursor_secret.as_bytes())
        .expect("HMAC-SHA256 accepts keys of any length");
    mac.update(WAKEUP_ROUTING_DOMAIN);
    mac.update(scope_id.as_bytes());
    let digest = mac.finalize().into_bytes();
    let mut hex = String::with_capacity(32);
    for byte in &digest[..16] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

pub(crate) fn emit_wakeup_notify_with_secret(
    client: &mut SpiClient<'_>,
    cursor_secret: &str,
    affected_scopes: &[String],
) -> Result<(), spi::Error> {
    if affected_scopes.is_empty() {
        return Ok(());
    }
    let payload = if affected_scopes.len() > MAX_WAKEUP_KEYS_PER_NOTIFY {
        serde_json::json!({ "v": 1, "all": true }).to_string()
    } else {
        let mut keys: Vec<String> = affected_scopes
            .iter()
            .map(|scope| compute_routing_key(cursor_secret, scope))
            .collect();
        keys.sort();
        keys.dedup();
        serde_json::json!({ "v": 1, "keys": keys }).to_string()
    };
    client.select(
        "SELECT pg_catalog.pg_notify($1, $2)",
        None,
        &[WAKEUP_CHANNEL.into(), payload.as_str().into()],
    )?;
    Ok(())
}

/// Returns opaque keyed wakeup routing keys for an active authenticated client's
/// currently assigned scopes. Restricted to `synchro_adapter`.
#[pg_extern]
fn synchro_wakeup_routing_keys(p_user_id: &str, p_client_id: &str) -> pgrx::JsonB {
    if p_user_id.is_empty() || p_client_id.is_empty() {
        return protocol_error_response(
            ProtocolErrorCode::InvalidRequest,
            "user_id and client_id must not be empty",
            false,
        );
    }
    Spi::connect(|client| {
        let Some(runtime_row) = client
            .select(
                "SELECT stream_generation, cursor_secret
                 FROM synchro.sync_runtime_state
                 WHERE singleton = true",
                None,
                &[],
            )
            .unwrap_or_else(|e| pgrx::error!("loading runtime state: {e}"))
            .next()
        else {
            return protocol_error_response(
                ProtocolErrorCode::TemporaryUnavailable,
                "runtime state is unavailable",
                true,
            );
        };
        let stream_generation: String = runtime_row
            .get_by_name("stream_generation")
            .ok()
            .flatten()
            .unwrap_or_default();
        let cursor_secret: String = runtime_row
            .get_by_name("cursor_secret")
            .ok()
            .flatten()
            .unwrap_or_default();

        let client_row = client
            .select(
                "SELECT c.client_generation, c.scope_set_version, c.is_active,
                        c.bucket_subs,
                        EXISTS (
                            SELECT 1
                            FROM synchro.sync_client_retirements r
                            WHERE r.user_id = c.user_id AND r.client_id = c.client_id
                        ) AS retired
                 FROM synchro.sync_clients c
                 WHERE c.user_id = $1 AND c.client_id = $2",
                None,
                &[p_user_id.into(), p_client_id.into()],
            )
            .unwrap_or_else(|e| pgrx::error!("loading client state: {e}"))
            .next();
        let Some(client_row) = client_row else {
            return protocol_error_response(
                ProtocolErrorCode::AuthRequired,
                "client is not registered",
                false,
            );
        };
        let is_active: bool = client_row
            .get_by_name("is_active")
            .ok()
            .flatten()
            .unwrap_or(false);
        let retired: bool = client_row
            .get_by_name("retired")
            .ok()
            .flatten()
            .unwrap_or(true);
        if !is_active || retired {
            return protocol_error_response(
                ProtocolErrorCode::AuthRequired,
                "client is inactive or retired",
                false,
            );
        }
        let client_generation: i64 = client_row
            .get_by_name("client_generation")
            .ok()
            .flatten()
            .unwrap_or(0);
        let scope_set_version: i64 = client_row
            .get_by_name("scope_set_version")
            .ok()
            .flatten()
            .unwrap_or(0);
        let bucket_subs: Vec<String> = client_row
            .get_by_name("bucket_subs")
            .ok()
            .flatten()
            .unwrap_or_default();

        let mut routing_keys: Vec<String> = bucket_subs
            .iter()
            .map(|scope_id| compute_routing_key(&cursor_secret, scope_id))
            .collect();
        routing_keys.sort();
        routing_keys.dedup();
        pgrx::JsonB(serde_json::json!({
            "stream_generation": stream_generation,
            "client_generation": client_generation,
            "scope_set_version": scope_set_version,
            "routing_keys": routing_keys
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wakeup_routing_key_is_deterministic_opaque_hex() {
        let key1 = compute_routing_key("secret-alpha-1234567890", "user:alice");
        let key2 = compute_routing_key("secret-alpha-1234567890", "user:alice");
        let key3 = compute_routing_key("secret-alpha-1234567890", "user:bob");
        assert_eq!(key1, key2);
        assert_ne!(key1, key3);
        assert_eq!(key1.len(), 32);
        assert!(!key1.contains("alice"));
        assert!(key1.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    }
}
