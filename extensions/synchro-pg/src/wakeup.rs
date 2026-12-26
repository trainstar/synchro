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

// Bound routing memory and notification queue use per worker commit.
pub(crate) const MAX_BATCH_KEYS: usize = MAX_WAKEUP_KEYS_PER_NOTIFY * 8;

pub(crate) fn batch_payloads(secret: &str, distinct_scopes: &[String]) -> Vec<String> {
    if secret.is_empty() || distinct_scopes.is_empty() {
        return Vec::new();
    }
    if distinct_scopes.len() > MAX_BATCH_KEYS {
        return vec![serde_json::json!({ "v": 1, "all": true }).to_string()];
    }
    let mut keys: Vec<_> = distinct_scopes
        .iter()
        .map(|scope| compute_routing_key(secret, scope))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys.chunks(MAX_WAKEUP_KEYS_PER_NOTIFY)
        .map(|keys| serde_json::json!({ "v": 1, "keys": keys }).to_string())
        .collect()
}

pub(crate) fn build_wakeup_payload(
    cursor_secret: &str,
    affected_scopes: &[String],
) -> Option<String> {
    if affected_scopes.is_empty() || cursor_secret.is_empty() {
        return None;
    }
    if affected_scopes.len() > MAX_WAKEUP_KEYS_PER_NOTIFY {
        return Some(serde_json::json!({ "v": 1, "all": true }).to_string());
    }
    batch_payloads(cursor_secret, affected_scopes).pop()
}

pub(crate) fn emit_wakeup_payload(
    client: &mut SpiClient<'_>,
    payload: &str,
) -> Result<(), spi::Error> {
    client.select(
        "SELECT pg_catalog.pg_notify($1, $2)",
        None,
        &[WAKEUP_CHANNEL.into(), payload.into()],
    )?;
    Ok(())
}

/// Returns opaque keyed wakeup routing keys for an active, unexpired, non-retired
/// authenticated client's currently authorized scopes. Restricted to `synchro_adapter`.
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
        let (Ok(Some(stream_generation)), Ok(Some(cursor_secret))) = (
            runtime_row.get_by_name::<String, &str>("stream_generation"),
            runtime_row.get_by_name::<String, &str>("cursor_secret"),
        ) else {
            return protocol_error_response(
                ProtocolErrorCode::SyncIntegrityFailure,
                "runtime state metadata is incomplete",
                false,
            );
        };
        if stream_generation.is_empty() || cursor_secret.is_empty() {
            return protocol_error_response(
                ProtocolErrorCode::SyncIntegrityFailure,
                "runtime state metadata is invalid",
                false,
            );
        }

        let client_query = format!(
            "SELECT c.client_generation, c.scope_set_version,
                    c.bucket_subs,
                    ({}) AS current_generation,
                    EXISTS (
                        SELECT 1
                        FROM synchro.sync_client_retirements r
                        WHERE r.user_id = c.user_id AND r.client_id = c.client_id
                    ) AS retired
             FROM synchro.sync_clients c
             WHERE c.user_id = $1 AND c.client_id = $2",
            crate::client::CLIENT_GENERATION_CURRENT_SQL
        );
        let client_row = client
            .select(&client_query, None, &[p_user_id.into(), p_client_id.into()])
            .unwrap_or_else(|e| pgrx::error!("loading client state: {e}"))
            .next();
        let Some(client_row) = client_row else {
            return protocol_error_response(
                ProtocolErrorCode::AuthRequired,
                "client is not registered",
                false,
            );
        };
        let (
            Ok(Some(current_generation)),
            Ok(Some(retired)),
            Ok(Some(client_generation)),
            Ok(Some(scope_set_version)),
            Ok(Some(bucket_subs)),
        ) = (
            client_row.get_by_name::<bool, &str>("current_generation"),
            client_row.get_by_name::<bool, &str>("retired"),
            client_row.get_by_name::<i64, &str>("client_generation"),
            client_row.get_by_name::<i64, &str>("scope_set_version"),
            client_row.get_by_name::<Vec<String>, &str>("bucket_subs"),
        )
        else {
            return protocol_error_response(
                ProtocolErrorCode::SyncIntegrityFailure,
                "client state metadata is invalid",
                false,
            );
        };
        if retired {
            return protocol_error_response(
                ProtocolErrorCode::ClientRetired,
                "client identity is retired",
                false,
            );
        }
        if !current_generation {
            return crate::client::client_generation_expired_response(client_generation);
        }

        // Only return routing keys for scopes that are BOTH stored on the client
        // AND currently authorized by authoritative scope resolution.
        let authoritative: std::collections::HashSet<String> =
            crate::client::load_authoritative_scopes(client, p_user_id)
                .into_iter()
                .collect();
        let mut routing_keys: Vec<String> = bucket_subs
            .iter()
            .filter(|scope_id| authoritative.contains(scope_id.as_str()))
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
    fn batch_notifications_are_deduplicated_bounded_and_opaque() {
        let mut scopes: Vec<_> = (0..65).map(|i| format!("private:{i}")).collect();
        scopes.push(scopes[0].clone());
        let notifications = batch_payloads("secret", &scopes);
        assert_eq!(notifications.len(), 2);
        let mut observed = std::collections::HashSet::new();
        for payload in notifications {
            assert!(!payload.contains("private:"));
            let json: serde_json::Value = serde_json::from_str(&payload).unwrap();
            let keys = json["keys"].as_array().unwrap();
            assert!(keys.len() <= 64);
            for key in keys {
                assert!(observed.insert(key.as_str().unwrap().to_owned()));
            }
        }
        assert_eq!(observed.len(), 65);
        let many: Vec<_> = (0..=MAX_BATCH_KEYS).map(|i| i.to_string()).collect();
        let broad = batch_payloads("secret", &many);
        assert_eq!(broad.len(), 1);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&broad[0]).unwrap(),
            serde_json::json!({"v": 1, "all": true})
        );
    }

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
