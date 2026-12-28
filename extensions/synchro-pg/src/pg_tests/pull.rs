    #[pg_test]
    fn test_pull_rejects_empty_identity() {
        let response: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_pull($1, $2::jsonb)",
            &["".into(), "{}".into()],
        )
        .unwrap();
        let response = response.unwrap().0;

        assert_eq!(response["error"]["code"].as_str(), Some("auth_required"));
        assert_eq!(response["error"]["retryable"].as_bool(), Some(false));
    }

    #[pg_test]
    fn test_pull_returns_upsert_and_scope_cursor() {
        setup_test_tables();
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
            "INSERT INTO test_orders (id, user_id, title, amount)
             VALUES ('11111111-1111-1111-1111-111111111111', 'user1', 'Morning Run', 10)",
        )
        .unwrap();
        insert_edge(
            "test_orders",
            "11111111-1111-1111-1111-111111111111",
            "user:user1",
        );
        insert_changelog(
            "user:user1",
            "test_orders",
            "11111111-1111-1111-1111-111111111111",
            1,
        );

        let (schema_version, schema_hash) = latest_schema_ref();
        let resp: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_pull($1, $2::jsonb)",
            &[
                "user1".into(),
                json!({
                    "client_id": "client1",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope_set_version": 1,
                    "scopes": {
                        "user:user1": scope_cursor_ref("user1", "client1", "user:user1", 0)
                    },
                    "limit": 100
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap();
        let resp = resp.unwrap().0;

        let changes = resp["changes"].as_array().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["scope"].as_str(), Some("user:user1"));
        assert_eq!(
            changes[0]["table"].as_str(),
            Some(table_id("test_orders").as_str())
        );
        assert_eq!(changes[0]["op"].as_str(), Some("upsert"));
        assert_eq!(
            changes[0]["row"][field_id("test_orders", "title")].as_str(),
            Some("Morning Run")
        );
        assert_eq!(resp["scope_set_version"].as_i64(), Some(1));
        assert!(resp["scope_cursors"]["user:user1"].as_str().is_some());
        assert_eq!(resp["rebuild"].as_array().unwrap().len(), 0);
        assert_eq!(
            resp["checksums"]["user:user1"]["algorithm"].as_str(),
            Some("sha256")
        );
    }

    #[pg_test]
    fn test_same_schema_bootstrap_uses_manifest_hash() {
        setup_test_tables();
        let table = create_capture_dependency_table(true);
        Spi::run(&format!(
            "SELECT synchro.synchro_register_capture_dependency(
                 'public.{table}', ARRAY['id']::text[], ARRAY['target_id']::text[]
             )"
        ))
        .expect("stage same-schema projection bootstrap generation");
        configure_reset_test_slot("synchro_same_schema_old");

        let target_generation: i64 = Spi::get_one(&format!(
            "SELECT generation.generation
             FROM synchro.sync_registry registry
             JOIN synchro.sync_registry_generations generation
               ON generation.generation = registry.registry_generation
             WHERE registry.physical_relation_oid = 'public.{table}'::regclass
               AND generation.state = 'pending' AND generation.validated"
        ))
        .expect("load same-schema projection bootstrap generation")
        .expect("same-schema projection bootstrap generation");
        let (_, expected_hash) = latest_schema_ref();
        let prepared = Spi::connect_mut(|client| {
            crate::stream_reset::prepare_projection_bootstrap_for_test(
                client,
                target_generation,
                "synchro_same_schema_candidate",
            )
        })
        .expect("prepare same-schema projection bootstrap");
        assert!(prepared["schema_hash"].is_null());

        let actual_hash = Spi::connect(|client| {
            crate::pull::schema_hash_for_generation(client, target_generation)
        })
        .expect("load inherited schema hash");
        assert_eq!(actual_hash.to_lower_hex(), expected_hash);
    }

    #[pg_test]
    fn test_synced_projection_serializes_json_values_as_canonical_text() {
        setup_portable_type_contract_table();
        let record_id = "10101010-1010-4010-8010-101010101010";
        Spi::run_with_args(
            "INSERT INTO test_portable_type_contract (
                 id, user_id, label, col_json, col_text_array, col_int_array
             ) VALUES (
                 $1::uuid, 'projection-user', 'portable JSON',
                 '{\"b\":2,\"a\":1}'::jsonb, ARRAY['alpha', 'beta'], ARRAY[1, 2]
             )",
            &[record_id.into()],
        )
        .unwrap();

        let row_data = Spi::connect(|client| {
            let registry = crate::registry::load_registry_from_client(client)?;
            let table = registry
                .iter()
                .find(|table| table.table_name == "test_portable_type_contract")
                .expect("portable type registration");
            assert!(
                table
                    .fields
                    .iter()
                    .find(|field| field.physical_column == "col_json")
                    .expect("native JSON field")
                    .native_json
            );
            assert!(
                table
                    .fields
                    .iter()
                    .filter(|field| {
                        matches!(
                            field.physical_column.as_str(),
                            "col_text_array" | "col_int_array"
                        )
                    })
                    .all(|field| !field.native_json)
            );
            let projection = crate::pull::synced_row_projection_sql(table, "source");
            let query = format!(
                "SELECT {projection} AS row_data
                 FROM test_portable_type_contract source
                 WHERE source.id = $1::uuid"
            );
            let mut row_data = client
                .select(&query, None, &[record_id.into()])?
                .first()
                .get_by_name::<pgrx::JsonB, &str>("row_data")?
                .expect("projected row")
                .0;
            crate::pull::canonicalize_synced_row_data(table, &mut row_data)
                .expect("canonical projected row");
            Ok::<_, pgrx::spi::Error>(row_data)
        })
        .unwrap();

        assert_eq!(
            row_data[field_id("test_portable_type_contract", "col_json")].as_str(),
            Some("{\"a\":1,\"b\":2}")
        );
        assert_eq!(
            row_data[field_id("test_portable_type_contract", "col_text_array")].as_str(),
            Some("[\"alpha\",\"beta\"]")
        );
        assert_eq!(
            row_data[field_id("test_portable_type_contract", "col_int_array")].as_str(),
            Some("[1,2]")
        );
    }

    #[pg_test]
    fn test_pull_reads_immutable_captured_projection() {
        setup_test_tables();
        register_client("u1", "c1");
        let record_id = "13131313-1313-1313-1313-131313131313";

        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title)
             VALUES ($1::uuid, 'u1', 'captured title')",
            &[record_id.into()],
        )
        .unwrap();
        insert_edge("test_orders", record_id, "user:u1");
        insert_changelog("user:u1", "test_orders", record_id, 1);
        let captured_version: Option<String> = Spi::get_one_with_args(
            "SELECT row_version::text
             FROM sync_captured_projections
             WHERE record_id = $1 AND image_kind = 'after'",
            &[record_id.into()],
        )
        .unwrap();

        Spi::run_with_args(
            "UPDATE test_orders SET title = 'later live title' WHERE id = $1::uuid",
            &[record_id.into()],
        )
        .unwrap();

        let response = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );
        let change = &response["changes"][0];
        assert_eq!(
            change["row"][field_id("test_orders", "title")].as_str(),
            Some("captured title")
        );
        assert_eq!(
            change["server_version"].as_str(),
            captured_version.as_deref()
        );
    }

    #[pg_test]
    fn test_pull_matches_projection_record_with_shared_event() {
        setup_pull_fixtures();
        let first_id = "a1111111-1111-1111-1111-111111111111";
        let second_id = "a2222222-2222-2222-2222-222222222222";

        Spi::run_with_args(
            "UPDATE sync_captured_projections target
             SET commit_lsn = source.commit_lsn,
                 event_ordinal = source.event_ordinal
             FROM sync_captured_projections source
             WHERE source.record_id = $1
               AND target.record_id = $2
               AND source.image_kind = 'after'
               AND target.image_kind = 'after';
             UPDATE sync_changelog target
             SET commit_lsn = source.commit_lsn,
                 event_ordinal = source.event_ordinal,
                 effect_ordinal = 1
             FROM sync_changelog source
             WHERE source.record_id = $1
               AND target.record_id = $2;
             UPDATE sync_wal_transactions transaction
             SET effect_count = 2
             FROM sync_changelog source
             WHERE source.record_id = $1
               AND transaction.stream_generation = source.stream_generation
               AND transaction.commit_lsn = source.commit_lsn",
            &[first_id.into(), second_id.into()],
        )
        .unwrap();

        let response = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );
        assert!(response.get("error").is_none(), "{response}");
        let changes = response["changes"].as_array().expect("pull changes");
        assert_eq!(changes.len(), 2);
        let id_field = field_id("test_orders", "id");
        let title_field = field_id("test_orders", "title");
        for (record_id, title) in [(first_id, "Order 1"), (second_id, "Order 2")] {
            let change = changes
                .iter()
                .find(|change| change["row"][&id_field].as_str() == Some(record_id))
                .expect("pull change for shared-event record");
            assert_eq!(change["row"][&title_field].as_str(), Some(title));
        }
    }

    #[pg_test]
    fn test_pull_missing_projection_fails_without_progress() {
        setup_test_tables();
        register_client("u1", "c1");
        let record_id = "14141414-1414-1414-1414-141414141414";

        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title)
             VALUES ($1::uuid, 'u1', 'missing projection')",
            &[record_id.into()],
        )
        .unwrap();
        insert_edge("test_orders", record_id, "user:u1");
        insert_changelog("user:u1", "test_orders", record_id, 1);
        Spi::run_with_args(
            "DELETE FROM sync_captured_projections WHERE record_id = $1",
            &[record_id.into()],
        )
        .unwrap();

        let response = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );
        assert_eq!(
            response["error"]["code"].as_str(),
            Some("sync_integrity_failure")
        );
        assert_eq!(response["error"]["retryable"].as_bool(), Some(false));
        assert!(response.get("changes").is_none());
        assert!(response.get("scope_cursors").is_none());
        assert!(response.get("checksums").is_none());
        let checkpoint: Option<String> = Spi::get_one(
            "SELECT position_kind
             FROM sync_client_checkpoints
             WHERE user_id = 'u1' AND client_id = 'c1' AND bucket_id = 'user:u1'",
        )
        .unwrap();
        assert_eq!(checkpoint.as_deref(), Some("generation_start"));
    }

    #[pg_test]
    fn test_pull_integrity_failure_preserves_scope_assignment_state() {
        setup_test_tables();
        register_client("u1", "c1");
        let client_state = || -> Value {
            Spi::get_one_with_args::<pgrx::JsonB>(
                "SELECT jsonb_build_object(
                     'bucket_subs', bucket_subs,
                     'scope_set_version', scope_set_version
                 )
                 FROM sync_clients
                 WHERE user_id = $1 AND client_id = $2",
                &["u1".into(), "c1".into()],
            )
            .unwrap()
            .expect("client assignment state")
            .0
        };
        let assignment_history = || -> Value {
            Spi::get_one_with_args::<pgrx::JsonB>(
                "SELECT COALESCE(
                     jsonb_agg(to_jsonb(history) ORDER BY scope_set_version, scope_id),
                     '[]'::jsonb
                 )
                 FROM sync_client_scope_history AS history
                 WHERE user_id = $1 AND client_id = $2",
                &["u1".into(), "c1".into()],
            )
            .unwrap()
            .expect("client assignment history")
            .0
        };
        let client_before = client_state();
        let history_before = assignment_history();
        let record_id = "14151515-1415-4415-8415-141514151415";

        Spi::run("SELECT synchro_grant_user_scope('u1', 'team:alpha')").unwrap();
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title)
             VALUES ($1::uuid, 'u1', 'missing projection after assignment')",
            &[record_id.into()],
        )
        .unwrap();
        insert_edge("test_orders", record_id, "user:u1");
        insert_changelog("user:u1", "test_orders", record_id, 1);
        Spi::run_with_args(
            "DELETE FROM sync_captured_projections WHERE record_id = $1",
            &[record_id.into()],
        )
        .unwrap();

        let response = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );

        assert_eq!(
            response["error"]["code"].as_str(),
            Some("sync_integrity_failure")
        );
        assert_eq!(client_state(), client_before);
        assert_eq!(assignment_history(), history_before);
    }

    #[pg_test]
    fn test_bucket_checksum_rejects_relation_table_mismatch() {
        setup_test_tables();
        let record_id = "15151515-1515-1515-1515-151515151515";
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title)
             VALUES ($1::uuid, 'checksum-user', 'relation mismatch')",
            &[record_id.into()],
        )
        .unwrap();
        insert_edge("test_orders", record_id, "user:checksum-user");
        Spi::run_with_args(
            "UPDATE sync_bucket_edges
             SET relation_id = 'ffffffff-ffff-4fff-8fff-ffffffffffff'::uuid
             WHERE table_name = 'test_orders' AND record_id = $1",
            &[record_id.into()],
        )
        .unwrap();

        let result = Spi::connect_mut(|client| {
            crate::pull::compute_bucket_checksums(client, &["user:checksum-user".to_string()])
        });
        assert!(result.is_err(), "checksum calculation must bind table to relation");
    }

    #[pg_test]
    fn test_scope_digest_mixed_upsert_invalidates_both_transition_sets() {
        setup_test_tables();
        Spi::run(
            "INSERT INTO sync_bucket_edges (relation_id, table_name, record_id, bucket_id, checksum)
             VALUES (gen_random_uuid(), 'test_orders', '1', 'cache:a', decode(repeat('aa',32),'hex'));
             INSERT INTO sync_scope_digest_cache AS cache (scope_id, edge_change_xid, schema_hash, digest)
             SELECT scope, pg_current_xact_id(), decode(repeat('ab',32),'hex'), decode(repeat('cd',32),'hex')
             FROM unnest(ARRAY['cache:a','cache:b','cache:c','cache:other']) scope
             ON CONFLICT (scope_id) DO UPDATE SET schema_hash = EXCLUDED.schema_hash, digest = EXCLUDED.digest;
             INSERT INTO sync_bucket_edges (relation_id, table_name, record_id, bucket_id, checksum)
             SELECT gen_random_uuid(), 'test_orders', id, scope, decode(repeat('bb',32),'hex')
             FROM (VALUES ('1','cache:a'), ('2','cache:c'), ('3','cache:c')) AS input(id,scope)
             ON CONFLICT (table_name,record_id,bucket_id) DO UPDATE SET bucket_id = 'cache:b'",
        ).unwrap();
        assert_eq!(Spi::get_one::<i64>(
            "SELECT count(*) FROM sync_scope_digest_cache
             WHERE scope_id IN ('cache:a','cache:b','cache:c')
               AND digest IS NULL AND schema_hash IS NULL"
        ).unwrap(), Some(3));
        assert_eq!(Spi::get_one::<bool>(
            "SELECT digest IS NOT NULL FROM sync_scope_digest_cache WHERE scope_id = 'cache:other'"
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn test_scope_digest_cache_invalidates_edge_changes() {
        setup_test_tables();
        let record_id = "16151515-1515-4515-8515-151515151515";
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title)
             VALUES ($1::uuid, 'cache-user', 'cached row')",
            &[record_id.into()],
        )
        .unwrap();
        insert_edge("test_orders", record_id, "user:cache-old");
        let scopes = ["user:cache-old".to_string(), "user:cache-new".to_string()];

        let before =
            Spi::connect_mut(|client| crate::pull::compute_bucket_checksums(client, &scopes))
                .expect("compute initial cached scope digests");
        let valid_cache_rows: i64 = Spi::get_one(
            "SELECT count(*) FROM sync_scope_digest_cache
             WHERE scope_id = ANY(ARRAY['user:cache-old', 'user:cache-new'])
               AND schema_hash IS NOT NULL AND digest IS NOT NULL",
        )
        .unwrap()
        .unwrap();
        assert_eq!(valid_cache_rows, 2);

        Spi::run_with_args(
            "UPDATE sync_bucket_edges SET bucket_id = 'user:cache-new'
             WHERE table_name = 'test_orders' AND record_id = $1",
            &[record_id.into()],
        )
        .unwrap();
        let invalid_cache_rows: i64 = Spi::get_one(
            "SELECT count(*) FROM sync_scope_digest_cache
             WHERE scope_id = ANY(ARRAY['user:cache-old', 'user:cache-new'])
               AND schema_hash IS NULL AND digest IS NULL",
        )
        .unwrap()
        .unwrap();
        assert_eq!(invalid_cache_rows, 2);

        let moved =
            Spi::connect_mut(|client| crate::pull::compute_bucket_checksums(client, &scopes))
                .expect("recompute moved scope digests");
        assert_ne!(before["user:cache-old"], moved["user:cache-old"]);
        assert_ne!(before["user:cache-new"], moved["user:cache-new"]);

        Spi::run_with_args(
            "DELETE FROM sync_bucket_edges
             WHERE table_name = 'test_orders' AND record_id = $1",
            &[record_id.into()],
        )
        .unwrap();
        let digest_is_null: bool = Spi::get_one(
            "SELECT digest IS NULL FROM sync_scope_digest_cache
             WHERE scope_id = 'user:cache-new'",
        )
        .unwrap()
        .unwrap();
        assert!(digest_is_null);
    }

    #[pg_test]
    fn test_scope_digest_cache_recomputes_for_schema_hash_mismatch() {
        setup_test_tables();
        let scope_id = "user:cache-schema".to_string();
        let initial = Spi::connect_mut(|client| {
            crate::pull::compute_bucket_checksums(client, std::slice::from_ref(&scope_id))
        })
        .expect("compute initial scope digest");
        Spi::run_with_args(
            "UPDATE sync_scope_digest_cache
             SET schema_hash = decode(repeat('00', 32), 'hex'),
                 digest = decode(repeat('00', 32), 'hex')
             WHERE scope_id = $1",
            &[scope_id.as_str().into()],
        )
        .unwrap();

        let recomputed = Spi::connect_mut(|client| {
            crate::pull::compute_bucket_checksums(client, std::slice::from_ref(&scope_id))
        })
        .expect("recompute scope digest for current schema");
        assert_eq!(initial, recomputed);
        let (_, schema_hash) = latest_schema_ref();
        let cached_schema_hash: String = Spi::get_one_with_args(
            "SELECT encode(schema_hash, 'hex') FROM sync_scope_digest_cache WHERE scope_id = $1",
            &[scope_id.as_str().into()],
        )
        .unwrap()
        .unwrap();
        assert_eq!(cached_schema_hash, schema_hash);
    }

    #[pg_test]
    fn test_scope_digest_cache_fill_uses_writable_spi() {
        // A digest needs the current manifest. Publish it in this transaction,
        // so the test does not depend on a manifest that another test commits.
        Spi::run("SELECT synchro_schema_manifest()").expect("publish current schema manifest");
        let checksums = Spi::connect_mut(|client| {
            crate::pull::compute_bucket_checksums(client, &["debug:cold".to_string()])
        })
        .expect("cold scope digest");
        assert!(checksums.contains_key("debug:cold"));
    }

    #[pg_test]
    fn test_pull_delete_omits_tombstone_row() {
        setup_test_tables();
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
            "INSERT INTO test_orders (id, user_id, title, updated_at, deleted_at)
             VALUES (
                '12121212-1212-1212-1212-121212121212',
                'user1',
                'Soft Deleted Secret',
                '2026-01-04T00:00:00Z'::timestamptz,
                '2026-01-04T00:00:00Z'::timestamptz
             )",
        )
        .unwrap();
        insert_changelog(
            "user:user1",
            "test_orders",
            "12121212-1212-1212-1212-121212121212",
            3,
        );

        let (schema_version, schema_hash) = latest_schema_ref();
        let resp: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_pull($1, $2::jsonb)",
            &[
                "user1".into(),
                json!({
                    "client_id": "client1",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope_set_version": 1,
                    "scopes": {
                        "user:user1": scope_cursor_ref("user1", "client1", "user:user1", 0)
                    },
                    "limit": 100
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap();
        let resp = resp.unwrap().0;

        let changes = resp["changes"].as_array().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["op"].as_str(), Some("delete"));
        assert!(changes[0].get("row").is_none() || changes[0]["row"].is_null());
        assert!(changes[0].get("row_checksum").is_none() || changes[0]["row_checksum"].is_null());
        assert!(changes[0]["server_version"].as_str().is_some());
        assert_eq!(
            changes[0]["pk"][field_id("test_orders", "id")].as_str(),
            Some("12121212-1212-1212-1212-121212121212")
        );

        // Corrupting the internal tombstone digest must still fail closed.
        Spi::run(
            "UPDATE sync_captured_projections
             SET checksum = decode(repeat('00', 32), 'hex')
             WHERE record_id = '12121212-1212-1212-1212-121212121212'",
        )
        .unwrap();
        let tampered: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_pull($1, $2::jsonb)",
            &[
                "user1".into(),
                json!({
                    "client_id": "client1",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope_set_version": 1,
                    "scopes": {
                        "user:user1": scope_cursor_ref("user1", "client1", "user:user1", 0)
                    },
                    "limit": 100
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap();
        let tampered = tampered.unwrap().0;
        assert_eq!(
            tampered["error"]["code"].as_str(),
            Some("sync_integrity_failure"),
            "{tampered}"
        );
    }

    #[pg_test]
    fn test_pull_requests_rebuild_for_scope_without_cursor() {
        setup_test_tables();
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
            "INSERT INTO test_orders (id, user_id, title, amount)
             VALUES ('22222222-2222-2222-2222-222222222222', 'user1', 'Needs Rebuild', 11)",
        )
        .unwrap();
        insert_edge(
            "test_orders",
            "22222222-2222-2222-2222-222222222222",
            "user:user1",
        );
        insert_changelog(
            "user:user1",
            "test_orders",
            "22222222-2222-2222-2222-222222222222",
            1,
        );

        let (schema_version, schema_hash) = latest_schema_ref();
        let resp: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_pull($1, $2::jsonb)",
            &[
                "user1".into(),
                json!({
                    "client_id": "client1",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope_set_version": 1,
                    "scopes": {
                        "user:user1": { "cursor": null }
                    },
                    "limit": 100
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap();
        let resp = resp.unwrap().0;

        assert_eq!(resp["changes"].as_array().unwrap().len(), 0);
        assert_eq!(resp["rebuild"].as_array().unwrap().len(), 1);
        assert_eq!(resp["rebuild"][0].as_str(), Some("user:user1"));
    }

    #[pg_test]
    fn test_pull_redacts_invalid_cursor_parser_details() {
        setup_pull_fixtures();

        let response = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": { "cursor": "synchro.v1.invalid" } }),
            100,
        );

        assert_eq!(response["error"]["code"].as_str(), Some("invalid_request"));
        assert_eq!(response["error"]["message"].as_str(), Some("invalid scope cursor"));
    }

    #[pg_test]
    fn test_pull_pagination_has_more() {
        setup_pull_fixtures();

        let resp = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            1,
        );
        assert_eq!(resp["has_more"].as_bool(), Some(true));
        assert_eq!(resp["changes"].as_array().unwrap().len(), 1);

        let next = |page: &Value| {
            pull_client(
                "u1",
                "c1",
                1,
                json!({ "user:u1": { "cursor": page["scope_cursors"]["user:u1"] } }),
                1,
            )
        };
        let second = next(&resp);
        assert_eq!(second["has_more"], false, "{second}");
        assert_eq!(second["changes"].as_array().unwrap().len(), 1);
        assert_ne!(second["changes"][0]["pk"], resp["changes"][0]["pk"]);

        let empty = next(&second);
        assert_eq!(empty["changes"], json!([]), "{empty}");
        assert_eq!(empty["has_more"], false);
        assert!(empty["scope_cursors"]["user:u1"].is_string());
    }

    #[pg_test]
    fn pull_orders_tied_scopes_bytewise_before_limit() {
        setup_test_tables();
        Spi::run(
            r#"ALTER TABLE synchro.sync_changelog
                   ALTER COLUMN bucket_id TYPE text COLLATE "en-US-x-icu";
               CREATE TABLE public.tied_scopes (id integer PRIMARY KEY, label text NOT NULL);
               SELECT tests.register_test_table(
                   'tied_scopes', $$SELECT unnest(ARRAY['a','b','Z'])$$, 'multi_scope'
               )"#,
        ).unwrap();
        activate_pending_registry_for_test();
        bind_test_wal_progress();
        for scope in ["a", "b", "Z"] {
            register_shared_scope(scope, false);
        }
        register_client("u1", "c1");
        Spi::run("INSERT INTO public.tied_scopes VALUES (7, 'shared')").unwrap();
        materialize_fenced_images(5, vec![TupleImage::from([
            ("id".into(), TupleValue::Text(b"7".to_vec())),
            ("label".into(), TupleValue::Text(b"shared".to_vec())),
        ])]).unwrap();
        let mut scopes = json!({});
        for scope in ["user:u1", "a", "b", "Z"] {
            scopes[scope] = scope_cursor_ref("u1", "c1", scope, 0);
        }
        let response = pull_client("u1", "c1", 1, scopes, 1);
        assert_eq!(response["changes"][0]["scope"], "Z", "{response}");
        assert_eq!(response["has_more"], true);
    }

    #[pg_test]
    fn test_pull_applies_limit_after_each_scope_is_eligible() {
        setup_test_tables();
        register_shared_scope("global", false);
        register_client("u1", "c1");

        let user_ids = [
            "d1000000-0000-0000-0000-000000000001",
            "d1000000-0000-0000-0000-000000000002",
            "d1000000-0000-0000-0000-000000000003",
        ];
        for (index, record_id) in user_ids.iter().enumerate() {
            Spi::run_with_args(
                "INSERT INTO test_orders (id, user_id, title) VALUES ($1::uuid, 'u1', $2)",
                &[
                    (*record_id).into(),
                    format!("old user change {index}").as_str().into(),
                ],
            )
            .unwrap();
            insert_changelog("user:u1", "test_orders", record_id, 1);
            insert_edge("test_orders", record_id, "user:u1");
        }
        let user_checkpoint: i64 =
            Spi::get_one("SELECT MAX(seq) FROM sync_changelog WHERE bucket_id = 'user:u1'")
                .unwrap()
                .expect("user checkpoint sequence");

        let product_id = "d2000000-0000-0000-0000-000000000001";
        Spi::run_with_args(
            "INSERT INTO test_products (id, name) VALUES ($1::uuid, 'eligible product')",
            &[product_id.into()],
        )
        .unwrap();
        insert_changelog("global", "test_products", product_id, 1);
        insert_edge("test_products", product_id, "global");

        let response = pull_client(
            "u1",
            "c1",
            1,
            json!({
                "user:u1": scope_cursor_ref("u1", "c1", "user:u1", user_checkpoint),
                "global": scope_cursor_ref("u1", "c1", "global", 0)
            }),
            1,
        );

        assert_eq!(response["changes"].as_array().unwrap().len(), 1);
        assert_eq!(response["changes"][0]["scope"].as_str(), Some("global"));
        assert_eq!(response["has_more"].as_bool(), Some(false));
    }

    #[pg_test]
    fn test_pull_deduplicates_through_boundary_before_limit() {
        setup_test_tables();
        register_client("u1", "c1");
        let record_id = "d3000000-0000-0000-0000-000000000001";
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title) VALUES ($1::uuid, 'u1', 'first')",
            &[record_id.into()],
        )
        .unwrap();
        insert_changelog("user:u1", "test_orders", record_id, 1);
        for title in ["second", "final"] {
            Spi::run_with_args(
                "UPDATE test_orders SET title = $2 WHERE id = $1::uuid",
                &[record_id.into(), title.into()],
            )
            .unwrap();
            insert_changelog("user:u1", "test_orders", record_id, 2);
        }
        insert_edge("test_orders", record_id, "user:u1");

        let response = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            1,
        );

        assert_eq!(response["changes"].as_array().unwrap().len(), 1);
        assert_eq!(
            response["changes"][0]["row"][field_id("test_orders", "title")].as_str(),
            Some("final")
        );
        assert_eq!(response["has_more"].as_bool(), Some(false));
    }

    #[pg_test]
    fn test_pull_rejects_future_scope_set_version() {
        setup_test_tables();
        register_client("u1", "c1");

        let response = pull_client(
            "u1",
            "c1",
            2,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );

        assert_eq!(response["error"]["code"].as_str(), Some("invalid_request"));
        assert!(response.get("changes").is_none());
    }

    #[pg_test]
    fn test_pull_exclude_columns_stripped() {
        setup_pull_fixtures();

        let resp = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );

        let mut expected_fields: Vec<String> = [
            "id",
            "user_id",
            "title",
            "amount",
            "created_at",
            "updated_at",
            "deleted_at",
        ]
        .into_iter()
        .map(|column| field_id("test_orders", column))
        .collect();
        expected_fields.sort();
        let orders = table_id("test_orders");
        let rows: Vec<&serde_json::Map<String, Value>> = resp["changes"]
            .as_array()
            .unwrap_or_else(|| panic!("{resp}"))
            .iter()
            .filter(|change| change["table"].as_str() == Some(orders.as_str()))
            .map(|change| change["row"].as_object().expect("logical row object"))
            .collect();
        assert_eq!(rows.len(), 2, "{resp}");
        for row in rows {
            let mut fields: Vec<String> = row.keys().cloned().collect();
            fields.sort();
            assert_eq!(fields, expected_fields);
        }
    }

    #[pg_test]
    fn test_pull_sync_columns_strip_non_synced_fields() {
        setup_sync_columns_table();
        register_client("u1", "c1");

        Spi::run(
            "INSERT INTO test_sync_columns_items (id, user_id, title, search_vector, internal_notes)
             VALUES (
                '44444444-4444-4444-4444-444444444444',
                'u1',
                'Projection test',
                'fts data',
                'server secret'
             )",
        )
        .unwrap();
        insert_edge(
            "test_sync_columns_items",
            "44444444-4444-4444-4444-444444444444",
            "user:u1",
        );
        insert_changelog(
            "user:u1",
            "test_sync_columns_items",
            "44444444-4444-4444-4444-444444444444",
            1,
        );

        let resp = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );

        let change = resp["changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|change| {
                change["table"].as_str() == Some(table_id("test_sync_columns_items").as_str())
            })
            .expect("test_sync_columns_items should be present in pull response");
        let row = &change["row"];
        assert_eq!(
            row[field_id("test_sync_columns_items", "title")].as_str(),
            Some("Projection test")
        );
        let expected_fields = ["id", "user_id", "title", "updated_at", "deleted_at"]
            .map(|column| field_id("test_sync_columns_items", column));
        let row = row.as_object().expect("logical row object");
        assert_eq!(row.len(), expected_fields.len());
        assert!(row.keys().all(|key| expected_fields.contains(key)));
    }

    #[pg_test]
    fn test_pull_bucket_isolation() {
        setup_test_tables();
        register_client("u1", "c1");
        register_client("u2", "c2");

        Spi::run(
            "INSERT INTO test_orders (id, user_id, title) VALUES
             ('a00000a1-1111-1111-1111-111111111111', 'u1', 'User1 Order'),
             ('a00000a2-2222-2222-2222-222222222222', 'u2', 'User2 Order')",
        )
        .unwrap();

        insert_changelog(
            "user:u1",
            "test_orders",
            "a00000a1-1111-1111-1111-111111111111",
            1,
        );
        insert_changelog(
            "user:u2",
            "test_orders",
            "a00000a2-2222-2222-2222-222222222222",
            1,
        );
        insert_edge(
            "test_orders",
            "a00000a1-1111-1111-1111-111111111111",
            "user:u1",
        );
        insert_edge(
            "test_orders",
            "a00000a2-2222-2222-2222-222222222222",
            "user:u2",
        );

        let resp = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );

        let primary_key_field_id = primary_key_field_id("test_orders");
        let pulled: Vec<&str> = resp["changes"]
            .as_array()
            .unwrap_or_else(|| panic!("{resp}"))
            .iter()
            .map(|change| {
                change["pk"][&primary_key_field_id]
                    .as_str()
                    .unwrap_or_else(|| panic!("{resp}"))
            })
            .collect();
        assert_eq!(pulled, vec!["a00000a1-1111-1111-1111-111111111111"], "{resp}");
    }

    #[pg_test]
    fn test_pull_scope_updates_added() {
        setup_test_tables();
        register_client("u1", "c1");

        let resp = pull_client("u1", "c1", 0, json!({}), 100);
        let added = resp["scope_updates"]["add"].as_array().unwrap();
        assert!(
            added
                .iter()
                .any(|scope| scope["id"].as_str() == Some("user:u1")),
            "user:u1 should be present in scope updates"
        );
    }

    #[pg_test]
    fn test_pull_scope_updates_removed() {
        setup_test_tables();
        register_shared_scope("shared:public", false);
        register_client("u1", "c1");

        let scopes = client_scope_ids("u1", "c1")
            .into_iter()
            .map(|scope_id| {
                let cursor = issued_scope_cursor("u1", "c1", &scope_id, 0);
                (scope_id, json!({ "cursor": cursor }))
            })
            .collect::<serde_json::Map<String, Value>>();
        Spi::run_with_args(
            "SELECT synchro_unregister_shared_scope($1)",
            &["shared:public".into()],
        )
        .unwrap();

        let resp = pull_client("u1", "c1", 1, Value::Object(scopes), 100);

        assert_eq!(resp["scope_set_version"].as_i64(), Some(2));
        assert_eq!(resp["scope_updates"]["add"], json!([]));
        assert_eq!(resp["scope_updates"]["remove"], json!(["shared:public"]));
    }

    #[pg_test]
    fn test_pull_rejects_scope_without_assignment_history() {
        setup_test_tables();
        register_client("u1", "c1");

        let resp = pull_client(
            "u1",
            "c1",
            0,
            json!({ "team:old": scope_cursor_ref("u1", "c1", "team:old", 0) }),
            100,
        );
        assert_eq!(resp["error"]["code"].as_str(), Some("invalid_request"));
    }

    #[pg_test]
    fn test_pull_scope_updates_unchanged() {
        setup_test_tables();
        register_client("u1", "c1");

        let scopes = client_scope_ids("u1", "c1")
            .into_iter()
            .map(|scope_id| {
                let cursor = issued_scope_cursor("u1", "c1", &scope_id, 0);
                (scope_id, json!({ "cursor": cursor }))
            })
            .collect::<serde_json::Map<String, Value>>();
        let before = client_scope_state("u1", "c1");
        let resp = pull_client("u1", "c1", 1, Value::Object(scopes), 100);

        assert_eq!(resp["scope_set_version"].as_i64(), Some(1), "{resp}");
        assert_eq!(resp["scope_updates"]["add"].as_array().unwrap().len(), 0);
        assert_eq!(resp["scope_updates"]["remove"].as_array().unwrap().len(), 0);
        assert!(resp["scope_cursors"]["user:u1"].as_str().is_some());
        assert_eq!(client_scope_state("u1", "c1"), before);
    }

    /// Returns the durable scope state of one client. The row locator changes
    /// on each update, and `now()` does not change inside one test transaction.
    fn client_scope_state(user_id: &str, client_id: &str) -> Value {
        Spi::get_one_with_args::<pgrx::JsonB>(
            "SELECT jsonb_build_object(
                 'client', (
                     SELECT jsonb_build_object(
                         'row', ctid::text,
                         'updated_at', updated_at,
                         'scope_set_version', scope_set_version,
                         'bucket_subs', bucket_subs
                     )
                     FROM sync_clients
                     WHERE user_id = $1 AND client_id = $2
                 ),
                 'history', (
                     SELECT jsonb_agg(to_jsonb(history)
                                      ORDER BY history.scope_id, history.scope_set_version)
                     FROM sync_client_scope_history history
                     WHERE history.user_id = $1 AND history.client_id = $2
                 ),
                 'checkpoints', (
                     SELECT jsonb_agg(to_jsonb(checkpoint) ORDER BY checkpoint.bucket_id)
                     FROM sync_client_checkpoints checkpoint
                     WHERE checkpoint.user_id = $1 AND checkpoint.client_id = $2
                 )
             )",
            &[user_id.into(), client_id.into()],
        )
        .unwrap()
        .expect("client scope state")
        .0
    }

    fn granted_scope_state(user_id: &str, client_id: &str, scope_id: &str) -> Value {
        Spi::get_one_with_args::<pgrx::JsonB>(
            "SELECT jsonb_build_object(
                 'bucket_subs', (
                     SELECT to_jsonb(bucket_subs) FROM sync_clients
                     WHERE user_id = $1 AND client_id = $2
                 ),
                 'scope_set_version', (
                     SELECT scope_set_version FROM sync_clients
                     WHERE user_id = $1 AND client_id = $2
                 ),
                 'scope_state', EXISTS (
                     SELECT 1 FROM sync_scope_state WHERE scope_id = $3
                 ),
                 'checkpoint', (
                     SELECT position_kind FROM sync_client_checkpoints
                     WHERE user_id = $1 AND client_id = $2 AND bucket_id = $3
                 ),
                 'history', (
                     SELECT jsonb_agg(
                         jsonb_build_object(
                             'scope_set_version', scope_set_version,
                             'assigned', assigned
                         )
                         ORDER BY scope_set_version
                     )
                     FROM sync_client_scope_history
                     WHERE user_id = $1 AND client_id = $2 AND scope_id = $3
                 )
             )",
            &[user_id.into(), client_id.into(), scope_id.into()],
        )
        .unwrap()
        .expect("granted scope state")
        .0
    }

    #[pg_test]
    fn test_pull_reconciles_scope_granted_after_connect() {
        setup_test_tables();
        register_client("u1", "c1");
        Spi::run_with_args(
            "SELECT synchro_grant_user_scope($1, $2)",
            &["u1".into(), "team:alpha".into()],
        )
        .unwrap();

        let resp = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );

        assert!(resp.get("error").is_none(), "{resp}");
        assert_eq!(resp["scope_set_version"].as_i64(), Some(2), "{resp}");
        assert_eq!(
            resp["scope_updates"],
            json!({ "add": [{ "id": "team:alpha", "cursor": null }], "remove": [] })
        );
        assert_eq!(
            granted_scope_state("u1", "c1", "team:alpha"),
            json!({
                "bucket_subs": ["team:alpha", "user:u1"],
                "scope_set_version": 2,
                "scope_state": true,
                "checkpoint": "generation_start",
                "history": [{ "scope_set_version": 2, "assigned": true }]
            })
        );
    }

    #[pg_test]
    fn test_pull_reconciles_scope_revoked_after_connect() {
        setup_test_tables();
        Spi::run_with_args(
            "SELECT synchro_grant_user_scope($1, $2)",
            &["u1".into(), "team:alpha".into()],
        )
        .unwrap();
        register_client("u1", "c1");
        Spi::run_with_args(
            "SELECT synchro_revoke_user_scope($1, $2)",
            &["u1".into(), "team:alpha".into()],
        )
        .unwrap();

        let resp = pull_client(
            "u1",
            "c1",
            1,
            json!({
                "team:alpha": scope_cursor_ref("u1", "c1", "team:alpha", 0),
                "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0)
            }),
            100,
        );

        assert!(resp.get("error").is_none(), "{resp}");
        assert_eq!(resp["scope_set_version"].as_i64(), Some(2), "{resp}");
        assert_eq!(
            resp["scope_updates"],
            json!({ "add": [], "remove": ["team:alpha"] })
        );
        assert_eq!(
            granted_scope_state("u1", "c1", "team:alpha"),
            json!({
                "bucket_subs": ["user:u1"],
                "scope_set_version": 2,
                "scope_state": true,
                "checkpoint": "generation_start",
                "history": [
                    { "scope_set_version": 1, "assigned": true },
                    { "scope_set_version": 2, "assigned": false }
                ]
            })
        );
    }

    #[pg_test]
    fn test_invalid_pull_does_not_reconcile_scopes() {
        setup_test_tables();
        register_client("u1", "c1");
        Spi::run_with_args(
            "SELECT synchro_grant_user_scope($1, $2)",
            &["u1".into(), "team:alpha".into()],
        )
        .unwrap();
        let before = client_scope_state("u1", "c1");

        let resp = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": { "cursor": "synchro.v1.invalid" } }),
            100,
        );

        assert_eq!(resp["error"]["code"].as_str(), Some("invalid_request"), "{resp}");
        assert_eq!(client_scope_state("u1", "c1"), before);
    }

    #[pg_test]
    fn test_client_not_found_returns_jsonb() {
        setup_test_tables();
        let (schema_version, schema_hash) = latest_schema_ref();

        let resp: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_pull($1, $2::jsonb)",
            &[
                "nonexistent_user".into(),
                json!({
                    "client_id": "nonexistent_client",
                    "client_generation": 1,
                    "schema": { "version": schema_version, "hash": schema_hash },
                    "scope_set_version": 0,
                    "scopes": {},
                    "limit": 100
                })
                .to_string()
                .into(),
            ],
        )
        .unwrap();
        let resp = resp.unwrap().0;

        assert_eq!(resp["error"]["code"].as_str(), Some("auth_required"));
        assert_eq!(resp["error"]["retryable"].as_bool(), Some(false));
    }

    #[pg_test]
    fn test_pull_generation_precedes_schema_mismatch() {
        setup_test_tables();
        register_client("u1", "c1");
        let (schema_version, schema_hash) = latest_schema_ref();
        let response: Option<pgrx::JsonB> = Spi::get_one_with_args(
            "SELECT synchro_pull($1, $2::jsonb)",
            &[
                "u1".into(),
                json!({
                    "client_id": "c1",
                    "client_generation": 2,
                    "schema": { "version": schema_version + 1, "hash": schema_hash },
                    "scope_set_version": 1,
                    "scopes": { "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) },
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
    fn test_pull_set_based_multi_scope_limit_and_remaining_cursors() {
        setup_test_tables();
        register_shared_scope("shared:alpha", false);
        let connect = register_client("u1", "c1");
        let scope_set_version = connect["scope_set_version"].as_i64().unwrap();

        let id1 = "b1111111-1111-4111-8111-111111111111";
        let id2 = "b2222222-2222-4222-8222-222222222222";
        let id3 = "b3333333-3333-4333-8333-333333333333";
        Spi::run(&format!(
            "INSERT INTO test_orders (id, user_id, title, internal_notes) VALUES
             ('{id1}', 'u1', 'User 1', 'n1'),
             ('{id2}', 'u1', 'Shared 1', 'n2'),
             ('{id3}', 'u1', 'User 2', 'n3')"
        ))
        .unwrap();

        insert_changelog("user:u1", "test_orders", id1, 1);
        insert_changelog("shared:alpha", "test_orders", id2, 1);
        insert_changelog("user:u1", "test_orders", id3, 1);
        insert_edge("test_orders", id1, "user:u1");
        insert_edge("test_orders", id2, "shared:alpha");
        insert_edge("test_orders", id3, "user:u1");

        // Pull with limit=2 across both scopes: id1 (user:u1) and id2 (shared:alpha) fit;
        // id3 (user:u1) remains, so shared:alpha is exhausted while user:u1 is partial.
        let first = pull_client(
            "u1",
            "c1",
            scope_set_version,
            json!({
                "user:u1": { "cursor": scope_cursor_ref("u1", "c1", "user:u1", 0)["cursor"] },
                "shared:alpha": { "cursor": scope_cursor_ref("u1", "c1", "shared:alpha", 0)["cursor"] }
            }),
            2,
        );
        assert!(first.get("error").is_none(), "{first}");
        assert_eq!(first["has_more"].as_bool(), Some(true), "{first}");
        let changes = first["changes"].as_array().unwrap();
        assert_eq!(changes.len(), 2, "{first}");
        let id_field = field_id("test_orders", "id");
        assert_eq!(changes[0]["pk"][&id_field].as_str(), Some(id1));
        assert_eq!(changes[1]["pk"][&id_field].as_str(), Some(id2));

        let user_cursor_1 = first["scope_cursors"]["user:u1"].as_str().unwrap();
        let shared_cursor_1 = first["scope_cursors"]["shared:alpha"].as_str().unwrap();

        // Second pull finishes user:u1 and returns terminal checksums for both scopes.
        let second = pull_client(
            "u1",
            "c1",
            scope_set_version,
            json!({
                "user:u1": { "cursor": user_cursor_1 },
                "shared:alpha": { "cursor": shared_cursor_1 }
            }),
            10,
        );
        assert!(second.get("error").is_none(), "{second}");
        assert_eq!(second["has_more"].as_bool(), Some(false), "{second}");
        let changes2 = second["changes"].as_array().unwrap();
        assert_eq!(changes2.len(), 1, "{second}");
        assert_eq!(changes2[0]["pk"][&id_field].as_str(), Some(id3));
        assert!(second["checksums"]["user:u1"]["digest"].as_str().is_some());
        assert!(second["checksums"]["shared:alpha"]["digest"].as_str().is_some());
    }

    #[pg_test]
    fn test_wakeup_routing_keys_returns_opaque_keys_for_client() {
        setup_test_tables();
        register_shared_scope("shared:live", false);
        register_client("u1", "c1");

        let resp: pgrx::JsonB =
            Spi::get_one("SELECT synchro_wakeup_routing_keys('u1', 'c1')")
                .unwrap()
                .expect("wakeup routing keys");
        assert!(resp.0.get("error").is_none(), "{}", resp.0);
        let keys = resp.0["routing_keys"]
            .as_array()
            .expect("routing_keys array");
        assert_eq!(keys.len(), 2, "{}", resp.0);
        for key in keys {
            let s = key.as_str().expect("hex routing key");
            assert_eq!(s.len(), 32);
            assert!(!s.contains("u1") && !s.contains("shared"));
        }

        let unknown: pgrx::JsonB =
            Spi::get_one("SELECT synchro_wakeup_routing_keys('nobody', 'c9')")
                .unwrap()
                .expect("unknown wakeup response");
        assert_eq!(unknown.0["error"]["code"].as_str(), Some("auth_required"));
    }
