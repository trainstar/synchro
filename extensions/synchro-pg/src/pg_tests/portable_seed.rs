#[pg_test]
fn test_portable_scope_declarations_preserve_eligibility() {
    setup_test_tables();
    register_shared_scope("catalog", true);
    register_shared_scope("runtime-only", false);

    let portable: Option<Vec<String>> = Spi::get_one(
        "SELECT array_agg(scope_id ORDER BY scope_id)
             FROM sync_shared_scopes WHERE portable",
    )
    .unwrap();
    assert_eq!(portable, Some(vec!["catalog".to_string()]));
}

fn corrupt_mac(token: &str) -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;

    let mut parts = token.split('.').map(str::to_string).collect::<Vec<_>>();
    assert_eq!(parts.len(), 3);
    let payload = parts[1].clone();
    let mut mac = URL_SAFE_NO_PAD.decode(&parts[2]).expect("decode test MAC");
    assert_eq!(mac.len(), 32);
    mac[0] ^= 1;
    parts[2] = URL_SAFE_NO_PAD.encode(mac);
    assert_eq!(parts[1], payload);
    parts.join(".")
}

#[pg_test]
fn test_idempotent_registration_keeps_seed_receipts() {
    setup_test_tables();
    register_shared_scope("global", true);

    let snapshot = || -> pgrx::JsonB {
        Spi::get_one(
            "SELECT jsonb_build_object(
                 'generation', (
                     SELECT generation
                     FROM sync_registry_generations
                     WHERE state = 'active' AND validated
                 ),
                 'manifest', synchro_schema_manifest() - 'server_time',
                 'generation_count', (SELECT count(*) FROM sync_registry_generations),
                 'manifest_count', (SELECT count(*) FROM sync_schema_manifest),
                 'scope_state', (
                     SELECT jsonb_build_object(
                         'stream_generation', stream_generation,
                         'membership_generation', membership_generation,
                         'retention_generation', retention_generation
                     )
                     FROM sync_scope_state
                     WHERE scope_id = 'global'
                 ),
                 'scope_row', (
                     SELECT ctid::text
                     FROM sync_shared_scopes
                     WHERE scope_id = 'global'
                 )
             )",
        )
        .unwrap()
        .expect("idempotent registration state snapshot")
    };
    let before = snapshot();
    let receipt = mint_portable_seed_receipt("global");
    let membership_function: String = Spi::get_one(
        "SELECT format('%I.%I', membership_function_schema, membership_function_name)
         FROM sync_registry
         WHERE registry_generation = (
             SELECT generation
             FROM sync_registry_generations
             WHERE state = 'active' AND validated
         )
           AND table_name = 'test_orders'",
    )
    .unwrap()
    .expect("test_orders membership function");

    register_shared_scope("global", true);
    Spi::run_with_args(
        "SELECT synchro.synchro_register_table(
             'public.test_orders', $1, 'single_scope',
             'id', 'updated_at', 'deleted_at', 'enabled',
             ARRAY['internal_notes'], ARRAY[]::text[], 8
         )",
        &[membership_function.into()],
    )
    .unwrap();

    let after = snapshot();
    assert_eq!(after.0, before.0);

    let response = connect_client(
        "portable-seed-user",
        json!({
            "client_id": "portable-seed-client",
            "platform": "test",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "schema": { "version": 0, "hash": "" },
            "scope_set_version": 0,
            "known_scopes": {},
            "seed_receipts": { "global": receipt }
        }),
    );
    assert!(response.get("error").is_none(), "{response}");
    let scope = response["scopes"]["add"]
        .as_array()
        .and_then(|scopes| {
            scopes
                .iter()
                .find(|scope| scope["id"].as_str() == Some("global"))
        })
        .expect("portable scope assignment");
    assert!(scope["cursor"].as_str().is_some(), "{response}");
}

#[pg_test]
fn test_unverifiable_seed_receipt_degrades_to_rebuild() {
    setup_test_tables();
    register_shared_scope("global", true);
    let receipt = mint_portable_seed_receipt("global");

    let response = connect_client(
        "stale-receipt-user",
        json!({
            "client_id": "stale-receipt-client",
            "platform": "test",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "schema": { "version": 0, "hash": "" },
            "scope_set_version": 0,
            "known_scopes": {},
            "seed_receipts": { "global": corrupt_mac(&receipt) }
        }),
    );
    assert!(response.get("error").is_none(), "{response}");
    let scope = response["scopes"]["add"]
        .as_array()
        .and_then(|scopes| {
            scopes
                .iter()
                .find(|scope| scope["id"].as_str() == Some("global"))
        })
        .expect("portable scope assignment after corruption");
    assert!(scope["cursor"].is_null(), "{response}");
}

#[pg_test]
fn test_seed_receipt_below_retention_floor_degrades_to_rebuild() {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;

    fn seeded_cursor(client_id: &str, receipt: &str) -> Value {
        let response = connect_client(
            "floor-receipt-user",
            json!({
                "client_id": client_id,
                "platform": "test",
                "app_version": "1.0.0",
                "protocol_version": 3,
                "schema": { "version": 0, "hash": "" },
                "scope_set_version": 0,
                "known_scopes": {},
                "seed_receipts": { "global": receipt }
            }),
        );
        assert!(response.get("error").is_none(), "{}", response["error"]);
        response["scopes"]["add"]
            .as_array()
            .and_then(|scopes| {
                scopes
                    .iter()
                    .find(|scope| scope["id"].as_str() == Some("global"))
            })
            .map(|scope| scope["cursor"].clone())
            .expect("portable scope assignment")
    }
    fn receipt_bindings() -> pgrx::JsonB {
        Spi::get_one(
            "SELECT jsonb_build_object(
                 'stream_generation', scope.stream_generation,
                 'membership_generation', scope.membership_generation,
                 'retention_generation', scope.retention_generation,
                 'registry_generation', progress.registry_generation
             )
             FROM sync_scope_state scope
             JOIN sync_wal_progress progress
               ON progress.singleton = true
              AND progress.stream_generation = scope.stream_generation
             WHERE scope.scope_id = 'global'",
        )
        .unwrap()
        .expect("portable seed receipt bindings")
    }

    setup_test_tables();
    register_shared_scope("global", true);
    Spi::run(
        "UPDATE sync_wal_progress
         SET generation_start_lsn = COALESCE(generation_start_lsn, '0/1'),
             materialized_commit_lsn = '0/20', materialized_end_lsn = '0/28',
             processed_end_lsn = '0/28', acknowledged_end_lsn = NULL
         WHERE singleton",
    )
    .unwrap();
    let bindings = receipt_bindings();
    let receipt = mint_portable_seed_receipt("global");
    let payload: Value = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(receipt.split('.').nth(1).expect("receipt payload segment"))
            .expect("decode receipt payload"),
    )
    .expect("receipt payload JSON");
    assert_eq!(
        payload["snapshot_boundary"],
        json!({ "position_kind": "transaction_end", "commit_lsn": "0/20" })
    );
    // The stream advances after the export, so only the floor decides continuation.
    Spi::run(
        "UPDATE sync_wal_progress
         SET materialized_commit_lsn = '0/40', materialized_end_lsn = '0/48',
             processed_end_lsn = '0/48'
         WHERE singleton",
    )
    .unwrap();

    Spi::run(
        "UPDATE sync_scope_state
         SET floor_position_kind = 'transaction_end', floor_commit_lsn = '0/20',
             floor_event_ordinal = NULL, floor_effect_ordinal = NULL
         WHERE scope_id = 'global'",
    )
    .unwrap();
    assert_eq!(receipt_bindings().0, bindings.0);
    let at_floor = seeded_cursor("floor-equal-client", &receipt);
    let at_floor = at_floor
        .as_str()
        .expect("a receipt at the floor must continue");
    let parsed = Spi::connect(|client| {
        let context = test_scope_cursor_context(
            client,
            "floor-receipt-user",
            "floor-equal-client",
            "global",
        );
        crate::cursor_token::parse_scope_cursor(client, &context, at_floor)
    })
    .expect("the continued cursor must verify for its client");
    assert_eq!(
        parsed,
        crate::cursor_token::ParsedScopeCursor::Current(
            crate::stream_position::StreamPosition::transaction_end("0/20")
                .expect("receipt position"),
        )
    );

    Spi::run(
        "UPDATE sync_scope_state
         SET floor_position_kind = 'effect', floor_commit_lsn = '0/30',
             floor_event_ordinal = 0, floor_effect_ordinal = 0
         WHERE scope_id = 'global'",
    )
    .unwrap();
    assert_eq!(receipt_bindings().0, bindings.0);
    let below_floor = seeded_cursor("floor-below-client", &receipt);
    assert!(below_floor.is_null(), "a receipt below the floor must rebuild");
}

#[pg_test]
fn test_registration_attribute_change_advances_generation() {
    setup_test_tables();
    let active_generation: i64 = Spi::get_one(
        "SELECT generation
         FROM sync_registry_generations
         WHERE state = 'active' AND validated",
    )
    .unwrap()
    .expect("active registry generation before registration change");
    let membership_function: String = Spi::get_one_with_args(
        "SELECT format('%I.%I', membership_function_schema, membership_function_name)
         FROM sync_registry
         WHERE registry_generation = $1
           AND table_name = 'test_orders'",
        &[active_generation.into()],
    )
    .unwrap()
    .expect("test_orders membership function");

    Spi::run_with_args(
        "SELECT synchro.synchro_register_table(
             'public.test_orders', $1, 'single_scope',
             'id', 'updated_at', 'deleted_at', 'enabled',
             ARRAY['internal_notes'], ARRAY[]::text[], 4
         )",
        &[membership_function.into()],
    )
    .unwrap();

    let pending_generation: i64 = Spi::get_one(
        "SELECT generation
         FROM sync_registry_generations
         WHERE state = 'pending' AND validated
         ORDER BY generation DESC
         LIMIT 1",
    )
    .unwrap()
    .expect("pending registry generation after registration change");
    assert!(pending_generation > active_generation);
}

fn mint_portable_seed_receipt(scope_id: &str) -> String {
    let (_, schema_hash) = latest_schema_ref();
    let binding: pgrx::JsonB = Spi::get_one_with_args(
        "SELECT jsonb_build_object(
             'stream_generation', scope.stream_generation,
             'membership_generation', scope.membership_generation,
             'retention_generation', scope.retention_generation,
             'registry_generation', progress.registry_generation,
             'materialized_commit_lsn', progress.materialized_commit_lsn::text,
             'key_id', key.key_id,
             'secret', key.secret
         )
         FROM sync_shared_scopes shared
         JOIN sync_scope_state scope ON scope.scope_id = shared.scope_id
         JOIN sync_wal_progress progress
           ON progress.singleton = true
          AND progress.stream_generation = scope.stream_generation
         JOIN sync_token_keys key
           ON key.purpose = 'seed_continuation'
          AND key.state = 'active'
         WHERE shared.scope_id = $1 AND shared.portable",
        &[scope_id.into()],
    )
    .unwrap()
    .expect("portable seed receipt binding");
    let values = &binding.0;
    let snapshot_boundary = match values["materialized_commit_lsn"].as_str() {
        Some(commit_lsn) => crate::seed_token::SeedSnapshotBoundary {
            position_kind: "transaction_end".to_string(),
            commit_lsn: Some(commit_lsn.to_string()),
        },
        None => crate::seed_token::SeedSnapshotBoundary {
            position_kind: "generation_start".to_string(),
            commit_lsn: None,
        },
    };
    let receipt = crate::seed_token::SeedContinuationPayload {
        kind: "portable_seed_continuation".to_string(),
        version: 1,
        key_id: values["key_id"]
            .as_str()
            .expect("portable seed continuation key ID")
            .to_string(),
        export_id: "00000000-0000-0000-0000-000000000001".to_string(),
        export_manifest_hash: "1".repeat(64),
        schema_hash,
        scope_id: scope_id.to_string(),
        registry_generation: values["registry_generation"]
            .as_i64()
            .expect("portable seed registry generation")
            .to_string(),
        membership_generation: values["membership_generation"]
            .as_i64()
            .expect("portable seed membership generation")
            .to_string(),
        retention_generation: values["retention_generation"]
            .as_i64()
            .expect("portable seed retention generation")
            .to_string(),
        stream_generation: values["stream_generation"]
            .as_str()
            .expect("portable seed stream generation")
            .to_string(),
        snapshot_boundary,
        cardinality: "0".to_string(),
        checksum: synchro_core::checksum::ChecksumObject::new(
            synchro_core::checksum::Sha256Digest::from_lower_hex(&"3".repeat(64))
                .expect("portable seed receipt checksum"),
        ),
        issued_at: "2026-08-15T00:00:00.000000Z".to_string(),
    };
    crate::seed_token::issue_continuation(
        &receipt,
        values["secret"]
            .as_str()
            .expect("portable seed continuation key"),
    )
    .expect("issue portable seed continuation receipt")
}

#[pg_test]
fn test_granted_user_scope_reaches_one_user_and_revokes() {
    setup_test_tables();
    Spi::run_with_args(
        "SELECT synchro_grant_user_scope($1, $2)",
        &["granted-user".into(), "team:alpha".into()],
    )
    .unwrap();

    let granted = connect_client(
        "granted-user",
        json!({
            "client_id": "granted-client",
            "platform": "test",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "schema": { "version": 0, "hash": "" },
            "scope_set_version": 0,
            "known_scopes": {}
        }),
    );
    assert!(granted.get("error").is_none(), "{granted}");
    let added = granted["scopes"]["add"]
        .as_array()
        .map(|scopes| {
            scopes
                .iter()
                .any(|scope| scope["id"].as_str() == Some("team:alpha"))
        })
        .unwrap_or(false);
    assert!(added, "granted scope is absent from the assignment: {granted}");

    // A granted scope reaches only the user it was granted to.
    let other = connect_client(
        "ungranted-user",
        json!({
            "client_id": "ungranted-client",
            "platform": "test",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "schema": { "version": 0, "hash": "" },
            "scope_set_version": 0,
            "known_scopes": {}
        }),
    );
    let leaked = other["scopes"]["add"]
        .as_array()
        .map(|scopes| {
            scopes
                .iter()
                .any(|scope| scope["id"].as_str() == Some("team:alpha"))
        })
        .unwrap_or(false);
    assert!(!leaked, "granted scope reached another user: {other}");

    let assigned_version = granted["scope_set_version"].as_i64().expect("scope set version");
    Spi::run_with_args(
        "SELECT synchro_revoke_user_scope($1, $2)",
        &["granted-user".into(), "team:alpha".into()],
    )
    .unwrap();

    let revoked = connect_client(
        "granted-user",
        json!({
            "client_id": "granted-client",
            "platform": "test",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "client_generation": client_generation("granted-user", "granted-client"),
            "schema": schema_ref_value(),
            "scope_set_version": assigned_version,
            "known_scopes": {
                "team:alpha": scope_cursor_ref("granted-user", "granted-client", "team:alpha", 0)
            }
        }),
    );
    assert!(revoked.get("error").is_none(), "{revoked}");
    let removed = revoked["scopes"]["remove"]
        .as_array()
        .map(|scopes| scopes.iter().any(|scope| scope.as_str() == Some("team:alpha")))
        .unwrap_or(false);
    assert!(removed, "revoked scope was not removed: {revoked}");
    assert!(
        revoked["scope_set_version"].as_i64().unwrap_or(0) > assigned_version,
        "revocation did not advance the scope set version: {revoked}"
    );
}

#[pg_test]
fn test_private_scope_is_revocable_for_one_user() {
    setup_test_tables();
    let first = register_client("private-user", "private-client");
    assert!(first.get("error").is_none(), "{first}");
    let held = first["scopes"]["add"]
        .as_array()
        .map(|scopes| {
            scopes
                .iter()
                .any(|scope| scope["id"].as_str() == Some("user:private-user"))
        })
        .unwrap_or(false);
    assert!(held, "user does not hold its own private scope: {first}");
    let held_version = first["scope_set_version"].as_i64().expect("scope set version");
    let record_id = "e5000000-0000-4000-8000-000000000001";
    Spi::run_with_args(
        "INSERT INTO test_orders (id, user_id, title) VALUES ($1::uuid, 'private-user', 'held')",
        &[record_id.into()],
    )
    .unwrap();
    insert_edge("test_orders", record_id, "user:private-user");
    insert_changelog("user:private-user", "test_orders", record_id, 1);

    Spi::run_with_args(
        "SELECT synchro_revoke_user_scope($1, $2)",
        &["private-user".into(), "user:private-user".into()],
    )
    .unwrap();
    Spi::run_with_args(
        "SELECT synchro_grant_user_scope($1, $2)",
        &["private-user".into(), "team:late-grant".into()],
    )
    .unwrap();

    // Pull reconciles the scope set. The pull tests prove one grant and one
    // revocation alone. Here the identity scope leaves and a grant arrives in
    // one pull, which advances the version once and serves no revoked row.
    let pulled = pull_client(
        "private-user",
        "private-client",
        held_version,
        json!({
            "user:private-user": scope_cursor_ref("private-user", "private-client", "user:private-user", 0)
        }),
        100,
    );
    assert!(pulled.get("error").is_none(), "{pulled}");
    assert_eq!(
        pulled["scope_updates"],
        json!({
            "add": [{ "id": "team:late-grant", "cursor": null }],
            "remove": ["user:private-user"]
        }),
        "{pulled}"
    );
    assert_eq!(pulled["scope_set_version"].as_i64(), Some(held_version + 1), "{pulled}");
    assert_eq!(pulled["changes"], json!([]), "{pulled}");
    // Rebuild does not reconcile. It serves only the stored set that the pull wrote.
    let revoked_rebuild =
        rebuild_client("private-user", "private-client", "user:private-user", None, 100);
    assert_eq!(
        revoked_rebuild["error"]["code"].as_str(),
        Some("invalid_request"),
        "{revoked_rebuild}"
    );
    let granted_rebuild =
        rebuild_client("private-user", "private-client", "team:late-grant", None, 100);
    assert!(granted_rebuild.get("error").is_none(), "{granted_rebuild}");
    assert_eq!(granted_rebuild["records"], json!([]), "{granted_rebuild}");

    let revoked = connect_client(
        "private-user",
        json!({
            "client_id": "private-client",
            "platform": "test",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "client_generation": client_generation("private-user", "private-client"),
            "schema": schema_ref_value(),
            "scope_set_version": held_version,
            "known_scopes": {
                "user:private-user": scope_cursor_ref(
                    "private-user",
                    "private-client",
                    "user:private-user",
                    0
                )
            }
        }),
    );
    assert!(revoked.get("error").is_none(), "{revoked}");
    let removed = revoked["scopes"]["remove"]
        .as_array()
        .map(|scopes| {
            scopes
                .iter()
                .any(|scope| scope.as_str() == Some("user:private-user"))
        })
        .unwrap_or(false);
    assert!(removed, "revoked private scope was not removed: {revoked}");

    // Another user keeps its own private scope.
    let other = register_client("private-other", "private-other-client");
    let other_holds = other["scopes"]["add"]
        .as_array()
        .map(|scopes| {
            scopes
                .iter()
                .any(|scope| scope["id"].as_str() == Some("user:private-other"))
        })
        .unwrap_or(false);
    assert!(other_holds, "revocation reached another user: {other}");
}

#[pg_test]
fn test_withdrawn_seeded_scope_first_connect_removes() {
    setup_test_tables();
    register_shared_scope("shared:keep", true);
    register_shared_scope("shared:withdrawn", true);

    let keep_receipt = mint_portable_seed_receipt("shared:keep");
    let withdrawn_receipt = mint_portable_seed_receipt("shared:withdrawn");
    let schema = schema_ref_value();

    // Withdraw shared:withdrawn before the seeded client connects.
    Spi::run("DELETE FROM sync_shared_scopes WHERE scope_id = 'shared:withdrawn'").unwrap();

    // 1. Authenticated withdrawn seeded scope reconciles cleanly and is emitted in scopes.remove.
    let response = connect_client(
        "seed-withdraw-user",
        json!({
            "client_id": "seed-withdraw-client",
            "platform": "ios",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "schema": schema,
            "scope_set_version": 0,
            "known_scopes": {
                "shared:keep": { "cursor": null },
                "shared:withdrawn": { "cursor": null }
            },
            "seed_receipts": {
                "shared:keep": keep_receipt,
                "shared:withdrawn": withdrawn_receipt
            }
        }),
    );
    assert!(response.get("error").is_none(), "{response}");
    let removed = response["scopes"]["remove"]
        .as_array()
        .expect("scopes.remove array");
    assert!(
        removed.iter().any(|s| s.as_str() == Some("shared:withdrawn")),
        "withdrawn seeded scope missing from scopes.remove: {response}"
    );
    assert!(
        response["scope_cursor_updates"]
            .as_object()
            .is_none_or(|updates| !updates.contains_key("shared:withdrawn")),
        "withdrawn scope must not receive a cursor update: {response}"
    );
    let withdrawn_history: i64 = Spi::get_one(
        "SELECT count(*)
         FROM sync_client_scope_history
         WHERE user_id = 'seed-withdraw-user'
           AND client_id = 'seed-withdraw-client'
           AND scope_id = 'shared:withdrawn'",
    )
    .unwrap()
    .unwrap();
    assert_eq!(withdrawn_history, 0);
    let withdrawn_checkpoints: i64 = Spi::get_one(
        "SELECT count(*)
         FROM sync_client_checkpoints
         WHERE user_id = 'seed-withdraw-user'
           AND client_id = 'seed-withdraw-client'
           AND bucket_id = 'shared:withdrawn'",
    )
    .unwrap()
    .unwrap();
    assert_eq!(withdrawn_checkpoints, 0);

    // 2. Forged/corrupted receipt for a withdrawn known scope must still fail closed.
    let tampered = connect_client(
        "seed-withdraw-user-bad-mac",
        json!({
            "client_id": "seed-withdraw-client-bad-mac",
            "platform": "ios",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "schema": schema,
            "scope_set_version": 0,
            "known_scopes": {
                "shared:keep": { "cursor": null },
                "shared:withdrawn": { "cursor": null }
            },
            "seed_receipts": {
                "shared:keep": keep_receipt,
                "shared:withdrawn": corrupt_mac(&withdrawn_receipt)
            }
        }),
    );
    assert_eq!(
        tampered["error"]["code"].as_str(),
        Some("invalid_request"),
        "{tampered}"
    );

    // 3. Invented unknown scope without a valid receipt must still fail closed.
    let invented = connect_client(
        "seed-withdraw-user-invented",
        json!({
            "client_id": "seed-withdraw-client-invented",
            "platform": "ios",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "schema": schema,
            "scope_set_version": 0,
            "known_scopes": {
                "shared:keep": { "cursor": null },
                "shared:never-existed": { "cursor": null }
            },
            "seed_receipts": {
                "shared:keep": keep_receipt
            }
        }),
    );
    assert_eq!(
        invented["error"]["code"].as_str(),
        Some("invalid_request"),
        "{invented}"
    );

    // 4. Non-null cursor on a withdrawn seeded scope must still fail closed.
    let non_null_cursor = connect_client(
        "seed-withdraw-user-nonnull",
        json!({
            "client_id": "seed-withdraw-client-nonnull",
            "platform": "ios",
            "app_version": "1.0.0",
            "protocol_version": 3,
            "schema": schema,
            "scope_set_version": 0,
            "known_scopes": {
                "shared:keep": { "cursor": null },
                "shared:withdrawn": { "cursor": "bogus-cursor" }
            },
            "seed_receipts": {
                "shared:keep": keep_receipt,
                "shared:withdrawn": withdrawn_receipt
            }
        }),
    );
    assert_eq!(
        non_null_cursor["error"]["code"].as_str(),
        Some("invalid_request"),
        "{non_null_cursor}"
    );
}

#[pg_test]
fn test_portable_seed_keyset_pagination_returns_all_rows() {
    setup_test_tables();
    register_shared_scope("catalog", true);

    let ids = [
        "10000000-0000-4000-8000-000000000001",
        "10000000-0000-4000-8000-000000000002",
        "10000000-0000-4000-8000-000000000003",
        "10000000-0000-4000-8000-000000000004",
        "10000000-0000-4000-8000-000000000005",
    ];
    for (idx, id) in ids.iter().enumerate() {
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title, internal_notes)
             VALUES ($1::uuid, 'catalog_owner', $2, 'secret')",
            &[(*id).into(), format!("Catalog Item {idx}").into()],
        )
        .unwrap();
        insert_changelog("catalog", "test_orders", id, 1);
        insert_edge("test_orders", id, "catalog");
    }

    // Backfill row_identity so keyset pagination runs on the indexed path.
    Spi::run(
        "UPDATE sync_bucket_edges edge
         SET row_identity =
             pg_catalog.convert_to('synchro:v3:row-identity:v1', 'UTF8')
             || pg_catalog.decode('00', 'hex')
             || pg_catalog.int8send(pg_catalog.octet_length(reg.table_id::text)::bigint)
             || pg_catalog.convert_to(reg.table_id::text, 'UTF8')
             || pg_catalog.int8send(pg_catalog.octet_length(reg.primary_key_field_id::text)::bigint)
             || pg_catalog.convert_to(reg.primary_key_field_id::text, 'UTF8')
             || pg_catalog.decode('0101', 'hex')
             || pg_catalog.int8send(pg_catalog.octet_length(edge.record_id)::bigint)
             || pg_catalog.convert_to(edge.record_id, 'UTF8')
         FROM sync_registry_generations gen
         JOIN sync_registry reg ON reg.registry_generation = gen.generation
         WHERE gen.state = 'active'
           AND reg.relation_id = edge.relation_id
           AND edge.bucket_id = 'catalog'",
    )
    .unwrap();

    let pages = crate::portable_seed::export_seed_keyset_pages_for_test("catalog", 2)
        .expect("keyset seed pages");
    assert_eq!(pages.len(), 3, "5 rows at limit 2 must span exactly 3 pages: {pages:?}");
    let seen_pks: Vec<String> = pages.into_iter().flatten().collect();
    assert_eq!(seen_pks.len(), 5);
    let mut sorted_expected: Vec<String> = ids.iter().map(|s| s.to_string()).collect();
    sorted_expected.sort();
    assert_eq!(seen_pks, sorted_expected);
}
