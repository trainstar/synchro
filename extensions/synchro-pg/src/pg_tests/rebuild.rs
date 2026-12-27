    #[pg_test]
    fn test_rebuild_rejects_empty_identity() {
        let response: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_rebuild($1, $2::jsonb)",
            &["".into(), "{}".into()],
        )
        .unwrap();
        let response = response.unwrap().0;

        assert_eq!(response["error"]["code"].as_str(), Some("auth_required"));
        assert_eq!(response["error"]["retryable"].as_bool(), Some(false));
    }

    #[pg_test]
    fn test_rebuild_returns_final_cursor_and_checksum() {
        setup_test_tables();
        register_shared_scope("global", true);
        connect_client(
            "user1",
            json!({
                "client_id": "client1",
                "platform": "ios",
                "app_version": "1.0.0",
                "protocol_version": 3,
                "schema": { "version": 0, "hash": "" },
                "scope_set_version": 0,
                "known_scopes": {}
            }),
        );

        Spi::run(
            "INSERT INTO test_products (id, name, price)
             VALUES ('33333333-3333-3333-3333-333333333333', 'Push Up', 0)",
        )
        .unwrap();
        insert_edge(
            "test_products",
            "33333333-3333-3333-3333-333333333333",
            "global",
        );
        insert_changelog(
            "global",
            "test_products",
            "33333333-3333-3333-3333-333333333333",
            1,
        );

        let resp = rebuild_client("user1", "client1", "global", None, 100);

        assert_eq!(resp["scope"].as_str(), Some("global"), "{resp}");
        assert_eq!(resp["has_more"].as_bool(), Some(false));
        assert!(resp["final_scope_cursor"].as_str().is_some());
        assert_eq!(resp["checksum"]["algorithm"].as_str(), Some("sha256"));
        assert!(resp["cursor"].is_null());

        let records = resp["records"].as_array().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0]["table"].as_str(),
            Some(table_id("test_products").as_str())
        );
        assert_eq!(
            records[0]["row"][field_id("test_products", "name")].as_str(),
            Some("Push Up")
        );
        let expected_version =
            current_row_version("test_products", "33333333-3333-3333-3333-333333333333");
        assert_eq!(
            records[0]["server_version"].as_str(),
            Some(expected_version.as_str())
        );
    }

    #[pg_test]
    fn test_rebuild_missing_row_version_fails_closed() {
        setup_test_tables();
        register_shared_scope("global", true);
        register_client("user1", "client1");
        register_client("user1", "client2");
        let record_id = "34343434-3434-3434-3434-343434343434";

        Spi::run_with_args(
            "INSERT INTO test_products (id, name, price)
             VALUES ($1::uuid, 'Missing version', 0)",
            &[record_id.into()],
        )
        .unwrap();
        insert_edge("test_products", record_id, "global");
        insert_changelog("global", "test_products", record_id, 1);
        let baseline = rebuild_client("user1", "client1", "global", None, 100);
        assert!(baseline["error"].is_null(), "{baseline}");
        let records = baseline["records"].as_array().expect("baseline records");
        assert_eq!(records.len(), 1, "{baseline}");
        assert_eq!(
            records[0]["server_version"].as_str(),
            Some(current_row_version("test_products", record_id).as_str())
        );

        // Rebuild takes each version from the scope edge and the captured row.
        let removed: Option<i64> = Spi::get_one_with_args(
            "WITH removed AS (
                 UPDATE sync_bucket_edges SET row_version = NULL
                 WHERE record_id = $1 AND bucket_id = 'global'
                 RETURNING 1
             )
             SELECT count(*) FROM removed",
            &[record_id.into()],
        )
        .unwrap();
        assert_eq!(removed, Some(1));

        // A second client stages a new session. The first client's session
        // would reuse its staged snapshot.
        let response = rebuild_client("user1", "client2", "global", None, 100);
        assert_eq!(
            response["error"]["code"].as_str(),
            Some("sync_integrity_failure")
        );
        assert_eq!(response["error"]["retryable"].as_bool(), Some(false));
    }

    #[pg_test]
    fn test_rebuild_checks_each_row_digest_from_one_generation() {
        setup_test_tables();
        register_client("u1", "c1");
        register_client("u1", "c2");
        let valid_id = "bde20000-0000-0000-0000-000000000001";
        let corrupted_id = "bde20000-0000-0000-0000-000000000002";
        for (record_id, title) in [(valid_id, "Valid digest"), (corrupted_id, "Corrupted digest")] {
            Spi::run_with_args(
                "INSERT INTO test_orders (id, user_id, title) VALUES ($1::uuid, 'u1', $2)",
                &[record_id.into(), title.into()],
            )
            .unwrap();
            insert_edge("test_orders", record_id, "user:u1");
            insert_changelog("user:u1", "test_orders", record_id, 1);
        }

        let baseline = rebuild_client("u1", "c1", "user:u1", None, 100);
        assert!(baseline["error"].is_null(), "{baseline}");
        let records = baseline["records"].as_array().expect("baseline records");
        assert_eq!(records.len(), 2, "{baseline}");
        let primary_key_field_id = field_id("test_orders", "id");
        assert_eq!(records[0]["pk"][&primary_key_field_id].as_str(), Some(valid_id));
        assert_eq!(records[1]["pk"][&primary_key_field_id].as_str(), Some(corrupted_id));
        assert_eq!(baseline["has_more"].as_bool(), Some(false));
        assert!(baseline["final_scope_cursor"].as_str().is_some());
        assert_eq!(baseline["checksum"]["algorithm"].as_str(), Some("sha256"));
        assert_ne!(
            records[1]["row_checksum"]["digest"].as_str(),
            Some("a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5")
        );

        // Preserve all source fields and the first row's checksum.
        let source_state_query =
            "SELECT jsonb_build_object(
                 'generations', count(DISTINCT captured.registry_generation),
                 'rows', jsonb_agg(jsonb_build_object(
                     'record_id', edge.record_id,
                     'captured', to_jsonb(captured) -
                         CASE WHEN edge.record_id = $2 THEN 'checksum' ELSE '' END,
                     'edge', to_jsonb(edge) -
                         CASE WHEN edge.record_id = $2 THEN 'checksum' ELSE '' END
                 ) ORDER BY edge.relation_id, edge.record_id)
             )
             FROM sync_bucket_edges edge
             JOIN sync_captured_rows captured
               ON captured.relation_id = edge.relation_id
              AND captured.record_id = edge.record_id
             WHERE edge.table_name = 'test_orders'
               AND edge.bucket_id = 'user:u1'
               AND edge.record_id IN ($1, $2)";
        let before: pgrx::JsonB = Spi::get_one_with_args(
            source_state_query,
            &[valid_id.into(), corrupted_id.into()],
        )
        .unwrap()
        .expect("source rows before corruption");
        assert_eq!(before.0["generations"].as_i64(), Some(1));
        assert_eq!(before.0["rows"].as_array().unwrap().len(), 2);
        assert_eq!(before.0["rows"][0]["record_id"].as_str(), Some(valid_id));
        assert_eq!(before.0["rows"][1]["record_id"].as_str(), Some(corrupted_id));

        // Match both checksums so per-row digest verification must reject them.
        let changed: pgrx::JsonB = Spi::get_one_with_args(
            "WITH captured_changed AS (
                 UPDATE sync_captured_rows captured
                 SET checksum = decode(repeat('a5', 32), 'hex')
                 FROM sync_bucket_edges edge
                 WHERE edge.table_name = 'test_orders'
                   AND edge.bucket_id = 'user:u1'
                   AND edge.record_id = $1
                   AND captured.relation_id = edge.relation_id
                   AND captured.record_id = edge.record_id
                 RETURNING captured.record_id
             ), edge_changed AS (
                 UPDATE sync_bucket_edges
                 SET checksum = decode(repeat('a5', 32), 'hex')
                 WHERE table_name = 'test_orders'
                   AND bucket_id = 'user:u1'
                   AND record_id = $1
                 RETURNING record_id
             )
             SELECT jsonb_build_object(
                 'captured', (SELECT jsonb_agg(record_id) FROM captured_changed),
                 'edges', (SELECT jsonb_agg(record_id) FROM edge_changed)
             )",
            &[corrupted_id.into()],
        )
        .unwrap()
        .expect("corrupted row counts");
        assert_eq!(changed.0["captured"], json!([corrupted_id]));
        assert_eq!(changed.0["edges"], json!([corrupted_id]));
        let after: pgrx::JsonB = Spi::get_one_with_args(
            source_state_query,
            &[valid_id.into(), corrupted_id.into()],
        )
        .unwrap()
        .expect("source rows after corruption");
        assert_eq!(after.0, before.0);

        // The second client requires a fresh snapshot after corruption.
        let response = rebuild_client("u1", "c2", "user:u1", None, 100);
        assert_eq!(
            response["error"]["code"].as_str(),
            Some("sync_integrity_failure"),
            "{response}"
        );
        assert_eq!(response["error"]["retryable"].as_bool(), Some(false));
        let staged_sessions: Option<i64> = Spi::get_one(
            "SELECT count(*) FROM sync_rebuild_sessions
             WHERE user_id = 'u1' AND client_id = 'c2' AND scope_id = 'user:u1'",
        )
        .unwrap();
        assert_eq!(staged_sessions, Some(0));
    }

    #[pg_test]
    fn test_rebuild_cursor_pagination() {
        setup_test_tables();
        register_client("u1", "c1");

        for i in 1..=3 {
            let id = format!("b000000{i}-0000-0000-0000-000000000000");
            Spi::run_with_args(
                "INSERT INTO test_orders (id, user_id, title) VALUES ($1::uuid, 'u1', $2)",
                &[id.as_str().into(), format!("Rebuild {i}").as_str().into()],
            )
            .unwrap();
            insert_edge("test_orders", &id, "user:u1");
            insert_changelog("user:u1", "test_orders", &id, 1);
        }

        let first = rebuild_client("u1", "c1", "user:u1", None, 2);
        assert_eq!(first["has_more"].as_bool(), Some(true), "{first}");
        let cursor = first["cursor"].as_str().unwrap();
        assert!(!cursor.is_empty());

        let second = rebuild_client("u1", "c1", "user:u1", Some(cursor), 2);
        assert!(!second["records"].as_array().unwrap().is_empty());
    }

    #[pg_test]
    fn test_rebuild_verify_only_key_accepts_existing_cursor() {
        let cursor = paginated_rebuild_cursor();

        Spi::run(
            "UPDATE sync_token_keys
             SET state = 'verify_only'
             WHERE purpose = 'rebuild_cursor' AND state = 'active';
             INSERT INTO sync_token_keys (key_id, purpose, secret, state)
             VALUES (
                 'rebuild-cursor-v2', 'rebuild_cursor',
                 '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',
                 'active'
             )",
        )
        .unwrap();

        let replay = rebuild_client("u1", "c1", "user:u1", None, 2);
        assert_eq!(replay["cursor"], cursor);
        let second = rebuild_client("u1", "c1", "user:u1", Some(&cursor), 2);
        assert!(second["error"].is_null(), "{second}");
        assert!(!second["records"].as_array().unwrap().is_empty());
    }

    #[pg_test]
    fn test_rebuild_retired_key_rejects_existing_cursor() {
        let cursor = paginated_rebuild_cursor();

        Spi::run(
            "UPDATE sync_token_keys
             SET state = 'retired', retired_at = now()
             WHERE purpose = 'rebuild_cursor' AND state = 'active'",
        )
        .unwrap();

        let replay = rebuild_client("u1", "c1", "user:u1", None, 2);
        assert_eq!(replay["error"]["code"], "sync_integrity_failure");
        let response = rebuild_client("u1", "c1", "user:u1", Some(&cursor), 2);
        assert_eq!(response["error"]["code"].as_str(), Some("invalid_request"));
    }

    #[pg_test]
    fn test_rebuild_rejects_noncanonical_cursor_payload() {
        let cursor = paginated_rebuild_cursor();
        let mut parts = cursor.split('.');
        assert_eq!(parts.next(), Some("v3"));
        assert_eq!(parts.next(), Some("rebuild"));
        let payload_segment = parts.next().expect("rebuild payload");
        assert!(parts.next().is_some());
        assert!(parts.next().is_none());

        use base64::Engine;
        use hmac::Mac;

        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload_segment)
            .expect("encoded rebuild payload");
        let noncanonical_payload = format!("{} ", String::from_utf8(payload).unwrap());
        let noncanonical_segment = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(noncanonical_payload.as_bytes());
        let secret: String = Spi::get_one(
            "SELECT secret FROM sync_token_keys
             WHERE purpose = 'rebuild_cursor' AND state = 'active'",
        )
        .unwrap()
        .expect("active rebuild key");
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes())
            .expect("rebuild key supports HMAC");
        mac.update(format!("v3.rebuild.{noncanonical_segment}").as_bytes());
        let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(mac.finalize().into_bytes());
        let noncanonical_cursor = format!("v3.rebuild.{noncanonical_segment}.{signature}");

        let response = rebuild_client("u1", "c1", "user:u1", Some(&noncanonical_cursor), 2);
        assert_eq!(response["error"]["code"].as_str(), Some("invalid_request"));
    }

    fn paginated_rebuild_cursor() -> String {
        setup_test_tables();
        register_client("u1", "c1");
        for i in 1..=3 {
            let id = format!("b000000{i}-0000-0000-0000-000000000000");
            Spi::run_with_args(
                "INSERT INTO test_orders (id, user_id, title) VALUES ($1::uuid, 'u1', $2)",
                &[id.as_str().into(), format!("Rebuild {i}").as_str().into()],
            )
            .unwrap();
            insert_edge("test_orders", &id, "user:u1");
            insert_changelog("user:u1", "test_orders", &id, 1);
        }
        let first = rebuild_client("u1", "c1", "user:u1", None, 2);
        assert_eq!(first["has_more"].as_bool(), Some(true), "{first}");
        first["cursor"]
            .as_str()
            .expect("paginated rebuild cursor")
            .to_string()
    }

    #[pg_test]
    fn test_rebuild_rejects_membership_of_soft_deleted_row() {
        setup_test_tables();
        register_client("u1", "c1");
        register_client("u1", "c2");
        let live = "bde10000-0000-0000-0000-000000000001";
        let deleted = "bde10000-1111-1111-1111-111111111111";
        for (record_id, title) in [(live, "Live"), (deleted, "Deleted")] {
            Spi::run_with_args(
                "INSERT INTO test_orders (id, user_id, title) VALUES ($1::uuid, 'u1', $2)",
                &[record_id.into(), title.into()],
            )
            .unwrap();
            insert_changelog("user:u1", "test_orders", record_id, 1);
            insert_edge("test_orders", record_id, "user:u1");
        }
        let primary_key_field_id = field_id("test_orders", "id");
        let rebuilt_keys = |response: &Value| -> Vec<String> {
            let mut keys: Vec<String> = response["records"]
                .as_array()
                .unwrap_or_else(|| panic!("{response}"))
                .iter()
                .map(|record| {
                    record["pk"][&primary_key_field_id]
                        .as_str()
                        .unwrap_or_else(|| panic!("{response}"))
                        .to_string()
                })
                .collect();
            keys.sort();
            keys
        };
        let baseline = rebuild_client("u1", "c1", "user:u1", None, 100);
        assert_eq!(rebuilt_keys(&baseline), vec![live, deleted], "{baseline}");

        // Keep the edge consistent with the captured tombstone, so only the
        // tombstone guard can reject the rebuild.
        Spi::run_with_args(
            "UPDATE test_orders SET deleted_at = now() WHERE id = $1::uuid",
            &[deleted.into()],
        )
        .unwrap();
        insert_changelog("user:u1", "test_orders", deleted, 3);
        let aligned: Option<i64> = Spi::get_one_with_args(
            "WITH aligned AS (
                 UPDATE sync_bucket_edges edge
                 SET checksum = captured.checksum, row_version = captured.row_version
                 FROM sync_captured_rows captured
                 WHERE edge.bucket_id = 'user:u1'
                   AND edge.record_id = $1
                   AND captured.relation_id = edge.relation_id
                   AND captured.record_id = edge.record_id
                   AND captured.deleted
                 RETURNING 1
             )
             SELECT count(*) FROM aligned",
            &[deleted.into()],
        )
        .unwrap();
        assert_eq!(aligned, Some(1));

        // A second client stages a new session from the changed state.
        let response = rebuild_client("u1", "c2", "user:u1", None, 100);
        assert_eq!(
            response["error"]["code"].as_str(),
            Some("sync_integrity_failure"),
            "{response}"
        );
    }

    #[pg_test]
    fn test_rebuild_final_scope_cursor_is_not_acknowledged() {
        setup_pull_fixtures();

        let resp = rebuild_client("u1", "c1", "user:u1", None, 1000);
        assert_eq!(resp["has_more"].as_bool(), Some(false), "{resp}");
        let final_scope_cursor = resp["final_scope_cursor"].as_str().unwrap();

        let stored: Option<String> = Spi::get_one_with_args(
            "SELECT position_kind FROM sync_client_checkpoints
             WHERE user_id = $1 AND client_id = $2 AND bucket_id = 'user:u1'",
            &["u1".into(), "c1".into()],
        )
        .unwrap();
        Spi::connect(|client| {
            let context = test_scope_cursor_context(client, "u1", "c1", "user:u1");
            match crate::cursor_token::parse_scope_cursor(client, &context, final_scope_cursor)
                .expect("final scope cursor should decode for rebuilt scope")
            {
                crate::cursor_token::ParsedScopeCursor::Current(_) => {
                    Ok::<(), pgrx::spi::Error>(())
                }
                crate::cursor_token::ParsedScopeCursor::Stale => {
                    panic!("rebuilt final scope cursor must not be stale")
                }
            }
        })
        .unwrap();
        assert_eq!(stored.as_deref(), Some("generation_start"));
    }

    #[pg_test]
    fn test_rebuild_preserves_unrelated_scope_checkpoint() {
        setup_test_tables();
        register_shared_scope("global", true);
        register_client("u1", "c1");
        Spi::run(
            "UPDATE sync_client_checkpoints
             SET position_kind = 'transaction_end', commit_lsn = '0/30',
                 event_ordinal = NULL, effect_ordinal = NULL,
                 updated_at = '2026-07-18T13:59:01Z'::timestamptz
             WHERE user_id = 'u1' AND client_id = 'c1' AND bucket_id = 'global'",
        )
        .unwrap();
        let before: String = Spi::get_one(
            "SELECT to_jsonb(checkpoint)::text
             FROM sync_client_checkpoints checkpoint
             WHERE user_id = 'u1' AND client_id = 'c1' AND bucket_id = 'global'",
        )
        .unwrap()
        .expect("unrelated checkpoint before rebuild");

        let response = rebuild_client("u1", "c1", "user:u1", None, 1000);
        assert_eq!(response["has_more"].as_bool(), Some(false), "{response}");
        let after: String = Spi::get_one(
            "SELECT to_jsonb(checkpoint)::text
             FROM sync_client_checkpoints checkpoint
             WHERE user_id = 'u1' AND client_id = 'c1' AND bucket_id = 'global'",
        )
        .unwrap()
        .expect("unrelated checkpoint after rebuild");

        assert_eq!(after, before);
    }

    #[pg_test]
    fn test_rebuild_unsubscribed_errors() {
        setup_test_tables();
        register_client("u1", "c1");

        let resp = rebuild_client("u1", "c1", "team:other", None, 100);
        assert_eq!(resp["error"]["code"].as_str(), Some("invalid_request"));
    }

    #[pg_test]
    fn test_rebuild_generation_precedes_schema_mismatch() {
        setup_test_tables();
        register_client("u1", "c1");
        let (schema_version, schema_hash) = latest_schema_ref();
        let response: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_rebuild($1, $2::jsonb)",
            &[
                "u1".into(),
                json!({
                    "client_id": "c1",
                    "client_generation": 2,
                    "schema": { "version": schema_version + 1, "hash": schema_hash },
                    "scope": "user:u1",
                    "rebuild_id": test_uuid("rebuild-generation-precedence"),
                    "cursor": null,
                    "limit": 100
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap();
        let response = response.unwrap().0;

        assert_eq!(
            response["error"]["code"].as_str(),
            Some("client_generation_expired")
        );
        assert_eq!(response["error"]["current_client_generation"], 1);
    }

    #[pg_test]
    fn test_rebuild_revoked_scope_blocks_before_reconcile() {
        setup_test_tables();
        Spi::run("SELECT synchro.synchro_grant_user_scope('u1', 'team:secret')").unwrap();
        connect_client(
            "u1",
            json!({
                "client_id": "c1",
                "platform": "ios",
                "app_version": "1.0.0",
                "protocol_version": 3,
                "schema": { "version": 0, "hash": "" },
                "scope_set_version": 0,
                "known_scopes": {}
            }),
        );

        for (id, name) in [
            ("41414141-4141-4141-4141-414141414141", "Secret One"),
            ("42424242-4242-4242-4242-424242424242", "Secret Two"),
        ] {
            Spi::run_with_args(
                "INSERT INTO test_products (id, name, price) VALUES ($1::uuid, $2, 10)",
                &[id.into(), name.into()],
            )
            .unwrap();
            insert_edge("test_products", id, "team:secret");
            insert_changelog("team:secret", "test_products", id, 1);
        }

        let (schema_version, schema_hash) = latest_schema_ref();
        let active_rebuild_id = test_uuid("rebuild-revoked-active");
        let page0: pgrx::JsonB = Spi::get_one_with_args(
            "SELECT synchro_rebuild($1, $2::jsonb)",
            &[
                "u1".into(),
                json!({
                    "client_id": "c1",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope": "team:secret",
                    "rebuild_id": active_rebuild_id,
                    "cursor": null,
                    "limit": 1
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(page0.0["has_more"].as_bool(), Some(true), "{}", page0.0);
        let continuation_cursor = page0.0["cursor"]
            .as_str()
            .expect("page0 continuation cursor")
            .to_string();

        // Revoke authoritative access without connecting or pulling first.
        Spi::run("SELECT synchro.synchro_revoke_user_scope('u1', 'team:secret')").unwrap();

        // Fresh rebuild must reject with invalid_request and stage no session.
        let fresh_rebuild_id = test_uuid("rebuild-revoked-fresh");
        let fresh: pgrx::JsonB = Spi::get_one_with_args(
            "SELECT synchro_rebuild($1, $2::jsonb)",
            &[
                "u1".into(),
                json!({
                    "client_id": "c1",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope": "team:secret",
                    "rebuild_id": fresh_rebuild_id,
                    "cursor": null,
                    "limit": 1
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            fresh.0["error"]["code"].as_str(),
            Some("invalid_request"),
            "{}",
            fresh.0
        );
        let fresh_sessions: i64 = Spi::get_one_with_args(
            "SELECT count(*) FROM sync_rebuild_sessions WHERE rebuild_id = $1::uuid",
            &[fresh_rebuild_id.into()],
        )
        .unwrap()
        .unwrap();
        assert_eq!(fresh_sessions, 0);

        // Continuation of the active session must fail with rebuild_restart_required and leak no rows.
        let cont: pgrx::JsonB = Spi::get_one_with_args(
            "SELECT synchro_rebuild($1, $2::jsonb)",
            &[
                "u1".into(),
                json!({
                    "client_id": "c1",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope": "team:secret",
                    "rebuild_id": active_rebuild_id,
                    "cursor": continuation_cursor,
                    "limit": 1
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            cont.0["error"]["code"].as_str(),
            Some("rebuild_restart_required"),
            "{}",
            cont.0
        );
        assert_eq!(cont.0["error"]["scope_id"].as_str(), Some("team:secret"));
        assert_eq!(cont.0["error"]["retryable"].as_bool(), Some(false));
        assert!(cont.0.get("records").is_none());
        assert!(cont.0.get("cursor").is_none());
        assert!(cont.0.get("checksum").is_none());

        // Retrying cached page 0 for the revoked session must also fail without leaking rows.
        let retry_page0: pgrx::JsonB = Spi::get_one_with_args(
            "SELECT synchro_rebuild($1, $2::jsonb)",
            &[
                "u1".into(),
                json!({
                    "client_id": "c1",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope": "team:secret",
                    "rebuild_id": active_rebuild_id,
                    "cursor": null,
                    "limit": 1
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            retry_page0.0["error"]["code"].as_str(),
            Some("rebuild_restart_required"),
            "{}",
            retry_page0.0
        );
        assert!(retry_page0.0.get("records").is_none());
    }

    #[pg_test]
    fn test_rebuild_across_staging_chunks_and_page_replay() {
        setup_test_tables();
        bind_test_wal_progress();
        register_client("u1", "c1");
        Spi::run("SELECT tests.materialize_test_orders_inserts(1, 1001, 256)").unwrap();
        let first = rebuild_client("u1", "c1", "user:u1", None, 1000);
        assert!(first["error"].is_null(), "{}", first["error"]);
        assert_eq!(first["records"].as_array().unwrap().len(), 1000);
        assert!(first["checksum"].is_null());
        assert_eq!(Spi::get_one::<i64>(
            "SELECT count(*) FROM sync_rebuild_staged_rows"
        ).unwrap(), Some(0));
        assert_eq!(Spi::get_one::<i64>(
            "SELECT sum(row_count) FROM sync_rebuild_chunks"
        ).unwrap(), Some(1001));
        assert_eq!(Spi::get_one::<i64>(
            "SELECT count(*) FROM sync_rebuild_pages"
        ).unwrap(), Some(1));
        assert_eq!(first, rebuild_client("u1", "c1", "user:u1", None, 1000));
        let last = rebuild_client("u1", "c1", "user:u1", first["cursor"].as_str(), 1000);
        assert_eq!(last["records"].as_array().unwrap().len(), 1);
        assert!(last["checksum"].is_object());
        assert_eq!(last["has_more"], false);
        let id = field_id("test_orders", "id");
        for (offset, record) in first["records"].as_array().unwrap().iter()
            .chain(last["records"].as_array().unwrap()).enumerate() {
            assert_eq!(record["pk"][&id], format!("31000000-0000-4000-8000-{:012x}", offset+1));
        }
    }

    #[pg_test]
    fn unnest_rejects_unequal_column_lengths_before_binding() {
        let values = vec![1_i64, 2];
        let short = vec![true];
        assert!(crate::spi_helpers::checked_arrays!(2, values, short).is_err());
    }

    #[pg_test]
    fn test_snapshot_column_cache_checks_type_and_descriptor() {
        Spi::connect(|client| {
            let snapshot = crate::read_snapshot::PinnedReadSnapshot::capture(client);
            let rows = snapshot.select("SELECT 7::bigint AS value UNION ALL SELECT NULL", &[]).unwrap();
            let mut iter = rows.iter();
            let row = iter.next().unwrap();
            assert_eq!(row.get_by_name::<i64, _>("value").unwrap(), Some(7));
            assert!(row.get_by_name::<String, _>("value").is_err());
            assert_eq!(iter.next().unwrap().get_by_name::<i64, _>("value").unwrap(), None);
            let other = snapshot.select("SELECT 9::bigint AS other, 'abc'::text AS value", &[]).unwrap();
            let row = other.first().unwrap();
            assert_eq!(row.get_by_name::<String, _>("value").unwrap().as_deref(), Some("abc"));
            assert!(row.get_by_name::<i64, _>("value").is_err());
        });
    }

    fn rebuild_wire_request(limit: i32, label: &str) -> Value {
        json!({
            "client_id": "c1",
            "client_generation": 1,
            "schema": schema_ref_value(),
            "scope": "user:u1",
            "rebuild_id": test_uuid(label),
            "cursor": null,
            "limit": limit,
        })
    }

    fn rebuild_wire(request: &Value) -> Vec<u8> {
        Spi::get_one_with_args(
            "SELECT synchro.synchro_rebuild_wire('u1', $1::jsonb)",
            &[request.to_string().into()],
        ).unwrap().unwrap()
    }

    fn check_wire_page(request: &Value) -> Value {
        let bytes = rebuild_wire(request);
        let json: pgrx::JsonB = Spi::get_one_with_args(
            "SELECT synchro.synchro_rebuild('u1', $1::jsonb)",
            &[request.to_string().into()],
        ).unwrap().unwrap();
        assert!(json.0.get("error").is_none(), "{}", json.0["error"]);
        assert!(bytes == serde_json_canonicalizer::to_vec(&json.0).unwrap());
        assert!(bytes == rebuild_wire(request));
        json.0
    }

    #[pg_test]
    fn test_rebuild_wire_page_boundaries() {
        setup_test_tables();
        bind_test_wal_progress();
        register_client("u1", "c1");
        let mut previous = 0;
        let id = field_id("test_orders", "id");
        for (index, total) in [0usize, 1, 999, 1000, 1001, 5000].into_iter().enumerate() {
            if total > previous {
                Spi::run(&format!("SELECT tests.materialize_test_orders_inserts({}, {}, {})",
                    previous+1, total-previous, 256*(index+1))).unwrap();
            }
            let mut request = rebuild_wire_request(1000, &format!("rows:{total}"));
            let mut seen = 0;
            loop {
                let page = check_wire_page(&request);
                let records = page["records"].as_array().unwrap();
                assert_eq!(records.len(), (total-seen).min(1000));
                for record in records {
                    seen += 1;
                    assert_eq!(record["pk"][&id], format!("31000000-0000-4000-8000-{seen:012x}"));
                }
                assert_eq!(page["has_more"], seen < total);
                if seen == total {
                    assert_eq!(page.get("cursor"), Some(&Value::Null));
                    assert!(page["checksum"].is_object());
                    assert!(page["final_scope_cursor"].is_string());
                    break;
                }
                assert!(page.get("checksum").is_none());
                assert!(page.get("final_scope_cursor").is_none());
                request["cursor"] = page["cursor"].clone();
            }
            let chunks = Spi::get_one_with_args::<i64>(
                "SELECT count(*) FROM sync_rebuild_chunks JOIN sync_rebuild_sessions USING(session_id)
                 WHERE rebuild_id = $1::uuid", &[request["rebuild_id"].as_str().unwrap().into()]
            ).unwrap().unwrap();
            assert_eq!(chunks, total.div_ceil(1000) as i64);
            previous = total;
        }
        let rejected: Value = serde_json::from_slice(&rebuild_wire(&rebuild_wire_request(1001, "above-limit"))).unwrap();
        assert_eq!(rejected["error"]["code"], "invalid_request");
    }

    #[pg_test]
    fn test_rebuild_spill_matches_memory_and_recovers_from_temp_limit() {
        setup_test_tables();
        bind_test_wal_progress();
        register_client("u1", "c1");
        Spi::run("SELECT tests.materialize_test_orders_inserts(1, 1001, 256);
                  SET LOCAL work_mem = '16MB'; SET LOCAL temp_file_limit = 0").unwrap();
        let mut memory = rebuild_wire_request(501, "in-memory");
        let first = check_wire_page(&memory);
        memory["cursor"] = first["cursor"].clone();
        let last = check_wire_page(&memory);
        assert_eq!(first["records"].as_array().unwrap().len(), 501);
        assert_eq!(last["records"].as_array().unwrap().len(), 500);
        assert!(last["checksum"].is_object());

        // Prove that the low budget requires a spill and leaves no partial session.
        let mut spill = rebuild_wire_request(501, "spilled");
        Spi::run(&format!(
            "SET LOCAL work_mem = '64kB';
             DO $spill$ BEGIN
                PERFORM synchro.synchro_rebuild_wire('u1', '{}'::jsonb);
                RAISE EXCEPTION 'expected temp file limit';
             EXCEPTION WHEN configuration_limit_exceeded THEN NULL;
             END $spill$;
             SET LOCAL temp_file_limit = DEFAULT", spill
        )).unwrap();
        assert_eq!(Spi::get_one::<i64>("SELECT count(*) FROM sync_rebuild_sessions").unwrap(), Some(1));
        for expected in [first, last] {
            let page = check_wire_page(&spill);
            assert_eq!(page["records"], expected["records"]);
            assert_eq!(page["checksum"], expected["checksum"]);
            assert_eq!(page["has_more"], expected["has_more"]);
            spill["cursor"] = page["cursor"].clone();
        }
        assert!(spill["cursor"].is_null());
    }

    #[pg_test]
    fn test_rebuild_oversized_record_selects_legacy_for_all_pages() {
        setup_test_tables();
        register_client("u1", "c1");
        // Each control character expands to six bytes in canonical JSON.
        for (i, len) in [1, 11 * 1024 * 1024].into_iter().enumerate() {
            let id = format!("31000000-0000-4000-8000-{i:012x}");
            Spi::run_with_args(
                "INSERT INTO test_orders(id, user_id, title) VALUES ($1::uuid, 'u1', repeat(chr(1), $2))",
                &[id.as_str().into(), len.into()]).unwrap();
            insert_edge("test_orders", &id, "user:u1");
            insert_changelog("user:u1", "test_orders", &id, 1);
        }
        let mut request = rebuild_wire_request(1, "legacy-oversize");
        let page = check_wire_page(&request);
        assert!(page["cursor"].is_string());
        assert_eq!(Spi::get_one::<bool>(
            "SELECT storage_version = 1 AND staged_row_count = 2
                 AND (SELECT count(*) FROM sync_rebuild_staged_rows) = 2
                 AND NOT EXISTS (SELECT FROM sync_rebuild_chunks)
             FROM sync_rebuild_sessions"
        ).unwrap(), Some(true));
        request["cursor"] = page["cursor"].clone();
        let bytes = rebuild_wire(&request);
        assert!(bytes.len() > 64 * 1024 * 1024);
        assert!(bytes == rebuild_wire(&request));
        let last: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(last["checksum"].is_object());
        assert_eq!(last["records"][0]["row"][field_id("test_orders", "title")].as_str().unwrap().len(), 11 * 1024 * 1024);
    }

    #[pg_test]
    fn test_rebuild_wire_float_escaping_and_single_record_pages() {
        setup_portable_type_contract_table();
        register_client("u1", "c1");
        let table = "test_portable_type_contract";
        let label = "quote \" slash / backslash \\ \n\u{0001} <&> 😀 \u{2028}";
        let cases = float_wire_cases();
        for (index, (value, _)) in cases.iter().enumerate() {
            let id = format!("31000000-0000-4000-8000-{index:012x}");
            Spi::run_with_args(
                "INSERT INTO test_portable_type_contract(id, user_id, label, col_double)
                 VALUES ($1::uuid, 'u1', $2, $3)",
                &[id.as_str().into(), label.into(), (*value).into()]
            ).unwrap();
            insert_edge(table, &id, "user:u1");
            insert_changelog("user:u1", table, &id, 1);
        }
        let mut request = rebuild_wire_request(1, "wire-float");
        let field = field_id(table, "col_double");
        for (index, (_, text)) in cases.iter().enumerate() {
            let page = check_wire_page(&request);
            assert_eq!(page["records"].as_array().unwrap().len(), 1);
            let record = &page["records"][0];
            assert_eq!(record["row"][field_id(table, "label")], label);
            let bytes = String::from_utf8(rebuild_wire(&request)).unwrap();
            assert!(bytes.contains(&format!("\"{field}\":{text}")));
            assert_eq!(record["row_checksum"], float_oracle_checksum(table, &record["row"], text,
                &format!("31000000-0000-4000-8000-{index:012x}"), record["server_version"].as_str().unwrap(),
                request["schema"]["hash"].as_str().unwrap()));
            request["cursor"] = page["cursor"].clone();
        }
        assert!(request["cursor"].is_null());
    }

    #[pg_test]
    fn test_rebuild_oversized_record_splits_page_without_splitting_row() {
        setup_test_tables();
        register_client("u1", "c1");
        for (i, len) in [17, 1_100_000, 23].into_iter().enumerate() {
            let id = format!("31000000-0000-4000-8000-{i:012x}");
            Spi::run_with_args(
                "INSERT INTO test_orders(id, user_id, title) VALUES ($1::uuid, 'u1', repeat('x', $2))",
                &[id.as_str().into(), len.into()]).unwrap();
            insert_edge("test_orders", &id, "user:u1");
            insert_changelog("user:u1", "test_orders", &id, 1);
        }
        let request = rebuild_wire_request(3, "large");
        let page = check_wire_page(&request);
        let field = field_id("test_orders", "title");
        assert_eq!(page["records"].as_array().unwrap().len(), 3);
        assert_eq!(page["records"][1]["row"][field].as_str().unwrap().len(), 1_100_000);
        assert_eq!(Spi::get_one::<i64>("SELECT count(*) FROM sync_rebuild_chunks WHERE row_count=1").unwrap(), Some(3));
        assert_eq!(Spi::get_one::<bool>("SELECT response IS NULL AND page_meta->'records'='[]'::jsonb AND record_count=3 FROM sync_rebuild_pages").unwrap(), Some(true));
    }

    #[pg_test]
    fn test_rebuild_rejects_corrupt_or_missing_issued_storage() {
        setup_test_tables();
        bind_test_wal_progress();
        register_client("u1", "c1");
        Spi::run("SELECT tests.materialize_test_orders_inserts(1, 3, 256)").unwrap();
        for (index, corruption) in [
            "UPDATE sync_rebuild_chunks SET content_sha256 = sha256('bad') WHERE first_ordinal=2",
            "UPDATE sync_rebuild_chunks SET records = '[]' WHERE first_ordinal=2",
            "DELETE FROM sync_rebuild_chunks WHERE first_ordinal=2",
            "UPDATE sync_rebuild_chunks SET row_count=2 WHERE first_ordinal=2",
            "UPDATE sync_rebuild_pages SET record_count=2 WHERE next_row_ordinal=2",
            "UPDATE sync_rebuild_pages SET response_sha256=sha256('bad') WHERE next_row_ordinal=2",
            "DELETE FROM sync_rebuild_pages WHERE next_row_ordinal=2",
        ].iter().enumerate() {
            let mut req = rebuild_wire_request(2, &format!("corruption:{index}"));
            req["cursor"] = check_wire_page(&req)["cursor"].clone();
            let page = check_wire_page(&req);
            assert_eq!(page["has_more"], false);
            Spi::run(&format!(
                "ALTER TABLE sync_rebuild_chunks DISABLE TRIGGER USER;
                 ALTER TABLE sync_rebuild_pages DISABLE TRIGGER USER;
                 {corruption} AND session_id IN (SELECT session_id FROM sync_rebuild_sessions WHERE rebuild_id='{}');
                 ALTER TABLE sync_rebuild_pages ENABLE TRIGGER USER;
                 ALTER TABLE sync_rebuild_chunks ENABLE TRIGGER USER",
                req["rebuild_id"].as_str().unwrap()
            )).unwrap();
            for _ in 0..2 {
                let error: Value = serde_json::from_slice(&rebuild_wire(&req)).unwrap();
                assert_eq!(error["error"]["code"], "sync_integrity_failure", "{corruption}");
                assert!(error.get("records").is_none());
            }
        }
    }

    #[pg_test]
    fn test_rebuild_chunk_guards_and_retired_client_cleanup() {
        paginated_rebuild_cursor();
        Spi::run(
            "DO $guard$
             BEGIN
                BEGIN
                    DELETE FROM sync_rebuild_chunks;
                    RAISE EXCEPTION 'deleted live payload';
                EXCEPTION WHEN SQLSTATE '55000' THEN NULL;
                END;
                BEGIN
                    UPDATE sync_rebuild_chunks SET row_count = 9;
                    RAISE EXCEPTION 'updated live payload';
                EXCEPTION WHEN SQLSTATE '55000' THEN NULL;
                END;
                BEGIN
                    UPDATE sync_rebuild_sessions SET last_issued_ordinal = 2;
                    RAISE EXCEPTION 'advanced without issuance';
                EXCEPTION WHEN SQLSTATE '55000' THEN NULL;
                END;
                BEGIN
                    INSERT INTO sync_rebuild_pages(session_id,next_row_ordinal,response,page_meta,record_count,response_sha256)
                    SELECT session_id,2,'{}',page_meta,1,response_sha256 FROM sync_rebuild_pages;
                    RAISE EXCEPTION 'accepted mixed envelope';
                EXCEPTION WHEN check_violation THEN NULL;
                END;
             END $guard$;
             INSERT INTO sync_client_retirements(user_id, client_id) VALUES ('u1','c1');
             SELECT synchro_compact('30 days', 100)"
        ).unwrap();
        assert_eq!(Spi::get_one::<bool>(
            "SELECT NOT EXISTS (SELECT FROM sync_rebuild_sessions)
                AND NOT EXISTS (SELECT FROM sync_rebuild_pages)
                AND NOT EXISTS (SELECT FROM sync_rebuild_chunks)"
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn test_rebuild_legacy_pages_drain_alongside_chunk_pages() {
        setup_test_tables();
        bind_test_wal_progress();
        register_client("u1", "c1");
        Spi::run("SELECT tests.materialize_test_orders_inserts(1, 3, 256)").unwrap();
        let mut legacy = rebuild_wire_request(2, "legacy");
        let first = check_wire_page(&legacy);
        // Preserve the signed continuation while restoring the rc.4 row layout.
        Spi::run(
            "INSERT INTO sync_rebuild_staged_rows
             SELECT c.session_id, c.first_ordinal + r.n - 1, r.rec->>'table',
                    e.row_identity, r.rec->'pk', r.rec->'row', e.checksum, e.row_version::text
             FROM sync_rebuild_chunks c
             CROSS JOIN LATERAL jsonb_array_elements(convert_from(c.records, 'UTF8')::jsonb)
                 WITH ORDINALITY r(rec,n)
             JOIN sync_bucket_edges e ON e.record_id = (SELECT value FROM jsonb_each_text(r.rec->'pk'));
             ALTER TABLE sync_rebuild_sessions DISABLE TRIGGER USER;
             ALTER TABLE sync_rebuild_pages DISABLE TRIGGER USER;
             ALTER TABLE sync_rebuild_chunks DISABLE TRIGGER USER;
             UPDATE sync_rebuild_sessions SET storage_version=1, last_issued_ordinal=NULL;
             UPDATE sync_rebuild_pages p
             SET response=jsonb_set(page_meta, '{records}', convert_from(c.records,'UTF8')::jsonb),
                 page_meta=NULL, record_count=NULL, response_sha256=NULL
             FROM sync_rebuild_chunks c WHERE c.first_ordinal=p.next_row_ordinal;
             DELETE FROM sync_rebuild_chunks;
             ALTER TABLE sync_rebuild_chunks ENABLE TRIGGER USER;
             ALTER TABLE sync_rebuild_pages ENABLE TRIGGER USER;
             ALTER TABLE sync_rebuild_sessions ENABLE TRIGGER USER"
        ).unwrap();
        let mut current = rebuild_wire_request(2, "current");
        let current_first = check_wire_page(&current);
        assert_eq!(first, check_wire_page(&legacy));
        assert_eq!(first["records"], current_first["records"]);
        legacy["cursor"] = first["cursor"].clone();
        current["cursor"] = current_first["cursor"].clone();
        let old_last = check_wire_page(&legacy);
        let new_last = check_wire_page(&current);
        assert_eq!(old_last["records"], new_last["records"]);
        assert_eq!(old_last["checksum"], new_last["checksum"]);
        assert_eq!(Spi::get_one::<bool>(
            "SELECT count(response)=2 AND count(page_meta)=2 FROM sync_rebuild_pages"
        ).unwrap(), Some(true));
        Spi::run("INSERT INTO sync_client_retirements(user_id,client_id) VALUES ('u1','c1');
                  SELECT synchro_compact('30 days',100)").unwrap();
        assert_eq!(Spi::get_one::<i64>("SELECT count(*) FROM sync_rebuild_sessions").unwrap(), Some(0));
    }

    #[pg_test]
    fn test_rebuild_late_insert_failure_rolls_back_entire_snapshot() {
        setup_test_tables();
        bind_test_wal_progress();
        register_client("u1", "c1");
        Spi::run("SELECT tests.materialize_test_orders_inserts(1, 3, 256)").unwrap();
        let request = rebuild_wire_request(1, "rollback");
        Spi::run(&format!(
            "ALTER TABLE synchro.sync_rebuild_chunks ADD CONSTRAINT fail_last CHECK(first_ordinal < 2);
             DO $rollback$ BEGIN
                PERFORM synchro.synchro_rebuild_wire('u1', '{}'::jsonb);
                RAISE EXCEPTION 'accepted incomplete staging';
             EXCEPTION WHEN check_violation THEN NULL;
             END $rollback$;
             ALTER TABLE synchro.sync_rebuild_chunks DROP CONSTRAINT fail_last", request
        )).unwrap();
        assert_eq!(Spi::get_one::<bool>(
            "SELECT NOT EXISTS (SELECT FROM sync_rebuild_sessions)
                AND NOT EXISTS (SELECT FROM sync_rebuild_pages)
                AND NOT EXISTS (SELECT FROM sync_rebuild_chunks)"
        ).unwrap(), Some(true));
        assert!(check_wire_page(&request)["cursor"].is_string());
    }
