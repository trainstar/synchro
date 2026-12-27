    use std::collections::HashMap;

    use synchro_core::change::ChangeOperation;

    use crate::registry::TableRegistration;
    use crate::wal_decoder::{
        RelationKey, TupleImage, TupleValue, WalEvent, WalLogicalMessage, WalTransaction,
    };

    #[pg_test]
    fn test_push_preserves_transaction_wide_fence_ordinals() {
        setup_test_tables();
        let user_id = "ordinal-user";
        let client_id = "c1";
        let direct_id = "e0000000-0000-4000-8000-000000000004";
        let first_push_id = "e0000000-0000-4000-8000-000000000005";
        let second_push_id = "e0000000-0000-4000-8000-000000000006";
        register_client(user_id, client_id);
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title) VALUES ($1::uuid, $2, 'direct')",
            &[direct_id.into(), user_id.into()],
        )
        .unwrap();

        for (label, record_id) in [
            ("ordinal-first", first_push_id),
            ("ordinal-second", second_push_id),
        ] {
            let response = push_client(
                user_id,
                client_id,
                label,
                vec![push_mutation(
                    (user_id, client_id),
                    label,
                    "test_orders",
                    "insert",
                    record_id,
                    None,
                    Some(&[("user_id", json!(user_id)), ("title", json!(label))]),
                )],
            );
            assert_eq!(response.json["accepted"][0]["status"], "applied");
        }

        let ordered: Option<bool> = Spi::get_one_with_args(
            "SELECT direct.dml_ordinal < first_push.dml_ordinal
                    AND first_push.dml_ordinal < second_push.dml_ordinal
             FROM sync_write_fences direct
             CROSS JOIN sync_write_fences first_push
             CROSS JOIN sync_write_fences second_push
             WHERE direct.new_record_id = $1
               AND first_push.new_record_id = $2
               AND second_push.new_record_id = $3",
            &[
                direct_id.into(),
                first_push_id.into(),
                second_push_id.into(),
            ],
        )
        .unwrap();
        assert_eq!(ordered, Some(true));
    }

    #[pg_test]
    fn test_backfill_bucket_edges_populates_existing_rows() {
        setup_test_tables();
        Spi::run(
            "INSERT INTO test_products (id, name, price)
             VALUES ('13131313-1313-1313-1313-131313131313', 'Backfill Product', 12)",
        )
        .unwrap();
        insert_changelog(
            "global",
            "test_products",
            "13131313-1313-1313-1313-131313131313",
            1,
        );

        let resp: Option<pgrx::JsonB> =
            Spi::get_one("SELECT synchro_backfill_bucket_edges()").unwrap();
        let resp = resp.unwrap().0;
        assert!(resp["edges"].as_i64().unwrap_or(0) > 0);
        assert_eq!(resp["batch_size"], 1_000);

        let edge_count: Option<i64> = Spi::get_one(
            "SELECT count(*) FROM sync_bucket_edges
             WHERE table_name = 'test_products'
               AND record_id = '13131313-1313-1313-1313-131313131313'
               AND bucket_id = 'global'",
        )
        .unwrap();
        assert_eq!(edge_count, Some(1));

        let row_version: Option<String> = Spi::get_one(
            "SELECT row_version::text
             FROM sync_bucket_edges
             WHERE table_name = 'test_products'
               AND record_id = '13131313-1313-1313-1313-131313131313'
               AND bucket_id = 'global'",
        )
        .unwrap();
        assert!(row_version.is_some());
    }

    #[pg_test]
    fn test_backfill_bucket_edges_enforces_batch_boundaries() {
        setup_test_tables();
        for (record_id, sequence) in [
            ("14141414-1414-1414-1414-141414141414", 1),
            ("15151515-1515-1515-1515-151515151515", 2),
        ] {
            Spi::run_with_args(
                "INSERT INTO test_products (id, name, price)
                 VALUES ($1::uuid, 'Backfill Boundary Product', $2)",
                &[record_id.into(), sequence.into()],
            )
            .unwrap();
            insert_changelog("global", "test_products", record_id, sequence);
        }

        let lower: pgrx::JsonB = Spi::get_one(
            "SELECT synchro_backfill_bucket_edges('test_products', 1)",
        )
        .unwrap()
        .expect("lower backfill boundary response");
        assert_eq!(lower.0["batch_size"], 1);
        assert_eq!(lower.0["batch_count"], 2);

        let upper: pgrx::JsonB = Spi::get_one(
            "SELECT synchro_backfill_bucket_edges('test_products', 1000)",
        )
        .unwrap()
        .expect("upper backfill boundary response");
        assert_eq!(upper.0["batch_size"], 1_000);
        assert_eq!(upper.0["batch_count"], 1);

        let accepted = PgTryBuilder::new(std::panic::AssertUnwindSafe(|| {
            Spi::get_one::<pgrx::JsonB>(
                "SELECT synchro_backfill_bucket_edges('test_products', 1001)",
            )
            .is_ok()
        }))
        .catch_others(|_| false)
        .execute();
        assert!(!accepted, "batch size above 1000 must be rejected");
    }

    #[pg_test]
    fn test_reevaluation_projection_batch_boundary() {
        setup_test_tables();
        let projections: pgrx::JsonB = Spi::get_one(
            "WITH context AS (
                 SELECT runtime.stream_generation, registry.relation_id,
                        registry.registry_generation
                 FROM sync_runtime_state runtime
                 JOIN sync_registry_generations generation
                   ON generation.stream_generation = runtime.stream_generation
                  AND generation.state = 'active'
                 JOIN sync_registry registry
                   ON registry.registry_generation = generation.generation
                  AND registry.table_name = 'test_orders'
                 WHERE runtime.singleton
             ), inserted AS (
                 INSERT INTO sync_captured_rows (
                     relation_id, record_id, row_data, row_version, checksum, deleted,
                     source_stream_generation, source_commit_lsn, source_event_ordinal,
                     registry_generation
                 )
                 SELECT context.relation_id,
                        '00000000-0000-4000-8001-' || lpad(series::text, 12, '0'),
                        jsonb_build_object('sequence', series),
                        ('00000000-0000-4000-8002-' || lpad(series::text, 12, '0'))::uuid,
                        decode(lpad(to_hex(series), 64, '0'), 'hex'), false,
                        context.stream_generation, '0/10'::pg_lsn, 0,
                        context.registry_generation
                 FROM context
                 CROSS JOIN generate_series(1, 501) AS series
                 RETURNING relation_id, record_id, registry_generation,
                           row_version, checksum, deleted
             )
             SELECT jsonb_agg(jsonb_build_object(
                        'event_ordinal', 7,
                        'relation_id', relation_id,
                        'registry_generation', registry_generation,
                        'record_id', record_id,
                        'row_version', row_version,
                        'checksum_hex', encode(checksum, 'hex'),
                        'deleted', deleted
                    ) ORDER BY record_id)
             FROM inserted",
        )
        .unwrap()
        .expect("reevaluation projection batch inputs");
        let mut projections = projections.0.as_array().unwrap().iter().map(|p| {
            crate::bgworker::ReevaluationProjection {
                event_ordinal: p["event_ordinal"].as_i64().unwrap(),
                relation_id: p["relation_id"].as_str().unwrap().to_owned(),
                registry_generation: p["registry_generation"].as_i64().unwrap(),
                record_id: p["record_id"].as_str().unwrap().to_owned(),
                row_version: p["row_version"].as_str().unwrap().to_owned(),
                checksum: synchro_core::checksum::Sha256Digest::from_lower_hex(p["checksum_hex"].as_str().unwrap()).unwrap(),
                deleted: p["deleted"].as_bool().unwrap(),
            }
        }).collect::<Vec<_>>();
        let stream_generation: String = Spi::get_one(
            "SELECT stream_generation FROM sync_runtime_state WHERE singleton",
        )
        .unwrap()
        .expect("stream generation");

        Spi::connect_mut(|client| {
            let corruptions: [fn(&mut crate::bgworker::ReevaluationProjection); 4] = [
                |p| p.registry_generation = -1,
                |p| p.row_version = "ffffffff-ffff-4fff-8fff-ffffffffffff".into(),
                |p| p.checksum = synchro_core::checksum::Sha256Digest::from_bytes([255; 32]),
                |p| p.deleted = true,
            ];
            for corrupt in corruptions {
                let mut invalid = projections[..2].to_vec();
                corrupt(&mut invalid[1]);
                assert!(crate::bgworker::persist_reevaluation_projection_batch(
                    client,
                    &stream_generation,
                    0x20,
                    invalid,
                )
                .is_err());
            }
            assert!(crate::bgworker::persist_reevaluation_projection_batch(
                client,
                &stream_generation,
                0x20,
                projections.clone(),
            )
            .is_err());
            let inserted_before_valid_batches = client
                .select(
                    "SELECT count(*)::bigint AS count
                     FROM sync_captured_projections
                     WHERE commit_lsn = '0/20'::pg_lsn AND event_ordinal = 7",
                    None,
                    &[],
                )?
                .first()
                .get_by_name::<i64, &str>("count")?;
            assert_eq!(inserted_before_valid_batches, Some(0));
            let final_batch = projections.split_off(500);
            crate::bgworker::persist_reevaluation_projection_batch(
                client,
                &stream_generation,
                0x20,
                projections,
            )
            .expect("first reevaluation projection batch");
            crate::bgworker::persist_reevaluation_projection_batch(
                client,
                &stream_generation,
                0x20,
                final_batch,
            )
            .expect("second reevaluation projection batch");
            Ok::<_, pgrx::spi::Error>(())
        })
        .unwrap();

        let counts: pgrx::JsonB = Spi::get_one(
            "SELECT jsonb_build_object(
                 'rows', count(*),
                 'matches', bool_and(
                     projection.row_data = captured.row_data
                     AND projection.row_version = captured.row_version
                     AND projection.checksum = captured.checksum
                     AND projection.deleted = captured.deleted
                     AND projection.registry_generation = captured.registry_generation
                 )
             )
             FROM sync_captured_projections projection
             JOIN sync_captured_rows captured
               ON captured.relation_id = projection.relation_id
              AND captured.record_id = projection.record_id
             WHERE projection.commit_lsn = '0/20'::pg_lsn
               AND projection.event_ordinal = 7",
        )
        .unwrap()
        .expect("reevaluation projection batch counts");
        assert_eq!(counts.0["rows"], json!(501));
        assert_eq!(counts.0["matches"], json!(true));
    }

    #[pg_test]
    fn test_backfill_digest_failure_does_not_replace_live_edges() {
        setup_test_tables();
        let record_id = "15151515-1515-1515-1515-151515151515";
        Spi::run(&format!(
            "INSERT INTO test_products (id, name, price)
             VALUES ('{record_id}', 'Atomic Product', 12)"
        ))
        .unwrap();
        insert_changelog("global", "test_products", record_id, 1);
        insert_edge("test_products", record_id, "global");
        let generation_before = backfill_scope_generation("global");

        Spi::run_with_args(
            "UPDATE sync_captured_rows
             SET row_data = jsonb_set(row_data, '{name}', to_jsonb('corrupted'::text))
             WHERE record_id = $1",
            &[record_id.into()],
        )
        .unwrap();
        Spi::run(
            "DO $test$
             DECLARE failed BOOLEAN := false;
             BEGIN
                 BEGIN
                     PERFORM synchro_backfill_bucket_edges();
                 EXCEPTION WHEN OTHERS THEN
                     failed := true;
                 END;
                 IF NOT failed THEN
                     RAISE EXCEPTION 'backfill unexpectedly succeeded';
                 END IF;
             END
             $test$",
        )
        .unwrap();

        let edge_count: Option<i64> = Spi::get_one_with_args(
            "SELECT count(*)
             FROM sync_bucket_edges
             WHERE table_name = 'test_products' AND record_id = $1 AND bucket_id = 'global'",
            &[record_id.into()],
        )
        .unwrap();
        assert_eq!(edge_count, Some(1));
        assert_eq!(backfill_scope_generation("global"), generation_before);
    }

    #[pg_test]
    fn test_backfill_invalidates_changed_scope_cursors() {
        setup_test_tables();
        register_client("u1", "c1");
        register_client("u2", "c2");
        let record_id = "16161616-1616-1616-1616-161616161616";
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title)
             VALUES ($1::uuid, 'u1', 'Moved')",
            &[record_id.into()],
        )
        .unwrap();
        insert_changelog("user:u1", "test_orders", record_id, 1);
        insert_edge("test_orders", record_id, "user:u1");
        let old_cursor = scope_cursor_ref("u1", "c1", "user:u1", 0);
        let old_generation = backfill_scope_generation("user:u1");

        Spi::run_with_args(
            "UPDATE test_orders SET user_id = 'u2' WHERE id = $1::uuid",
            &[record_id.into()],
        )
        .unwrap();
        insert_changelog("user:u2", "test_orders", record_id, 2);

        let response: Option<pgrx::JsonB> =
            Spi::get_one("SELECT synchro_backfill_bucket_edges()").unwrap();
        let response = response.unwrap().0;
        assert_eq!(
            response["affected_scopes"].as_array().unwrap(),
            &vec![json!("user:u1"), json!("user:u2")]
        );
        assert!(backfill_scope_generation("user:u1") > old_generation);
        assert!(backfill_scope_generation("user:u2") > 0);

        let pull = pull_client("u1", "c1", 1, json!({ "user:u1": old_cursor }), 100);
        assert_eq!(pull["changes"].as_array().unwrap().len(), 0);
        assert_eq!(pull["rebuild"].as_array().unwrap(), &vec![json!("user:u1")]);
    }

    #[pg_test]
    fn test_backfill_preserves_unrelated_scope_generation() {
        setup_test_tables();
        register_client("u1", "c1");
        register_client("u2", "c2");
        register_client("u3", "c3");
        let changed_id = "17171717-1717-1717-1717-171717171717";
        let unchanged_id = "18181818-1818-1818-1818-181818181818";
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title) VALUES
                 ($1::uuid, 'u1', 'Moved'),
                 ($2::uuid, 'u3', 'Stable')",
            &[changed_id.into(), unchanged_id.into()],
        )
        .unwrap();
        insert_changelog("user:u1", "test_orders", changed_id, 1);
        insert_changelog("user:u3", "test_orders", unchanged_id, 1);
        insert_edge("test_orders", changed_id, "user:u1");
        insert_edge("test_orders", unchanged_id, "user:u3");
        let unchanged_generation = backfill_scope_generation("user:u3");

        Spi::run_with_args(
            "UPDATE test_orders SET user_id = 'u2' WHERE id = $1::uuid",
            &[changed_id.into()],
        )
        .unwrap();
        insert_changelog("user:u2", "test_orders", changed_id, 2);
        let _: Option<pgrx::JsonB> =
            Spi::get_one("SELECT synchro_backfill_bucket_edges()").unwrap();

        assert_eq!(
            backfill_scope_generation("user:u3"),
            unchanged_generation
        );
        assert_eq!(
            backfill_edge_count("test_orders", unchanged_id, "user:u3"),
            1
        );
        assert_eq!(
            backfill_edge_count("test_orders", changed_id, "user:u1"),
            0
        );
        assert_eq!(
            backfill_edge_count("test_orders", changed_id, "user:u2"),
            1
        );
    }

    #[pg_test]
    fn test_backfill_atomically_replaces_old_and_new_edges() {
        setup_test_tables();
        let record_id = "19191919-1919-1919-1919-191919191919";
        Spi::run_with_args(
            "INSERT INTO test_orders (id, user_id, title) VALUES
                 ($1::uuid, 'before', 'Replacement')",
            &[record_id.into()],
        )
        .unwrap();
        insert_changelog("user:before", "test_orders", record_id, 1);
        insert_edge("test_orders", record_id, "user:before");
        Spi::run_with_args(
            "UPDATE test_orders SET user_id = 'after' WHERE id = $1::uuid",
            &[record_id.into()],
        )
        .unwrap();
        insert_changelog("user:after", "test_orders", record_id, 2);

        let response: Option<pgrx::JsonB> =
            Spi::get_one("SELECT synchro_backfill_bucket_edges()").unwrap();
        assert_eq!(response.unwrap().0["edges"].as_i64(), Some(1));
        assert_eq!(
            backfill_edge_count("test_orders", record_id, "user:before"),
            0
        );
        assert_eq!(
            backfill_edge_count("test_orders", record_id, "user:after"),
            1
        );
        let installed = Spi::connect(|client| {
            let row = client
                .select(
                    "SELECT row_version::text AS row_version, encode(checksum, 'hex') AS checksum
                     FROM sync_bucket_edges
                     WHERE table_name = 'test_orders' AND record_id = $1 AND bucket_id = 'user:after'",
                    None,
                    &[record_id.into()],
                )?
                .first();
            Ok::<_, pgrx::spi::Error>((
                row.get_by_name::<String, &str>("row_version")?,
                row.get_by_name::<String, &str>("checksum")?,
            ))
        })
        .unwrap();
        assert!(installed.0.is_some());
        assert_eq!(installed.1.as_deref().map(str::len), Some(64));
    }

    #[pg_test]
    fn test_pull_malformed_typed_effect_fails_without_progress() {
        setup_pull_fixtures();
        Spi::run(
            "UPDATE sync_changelog
             SET effect_ordinal = NULL
             WHERE bucket_id = 'user:u1'
               AND seq = (SELECT MIN(seq) FROM sync_changelog WHERE bucket_id = 'user:u1');
             UPDATE sync_wal_progress
             SET materialized_commit_lsn = NULL, materialized_end_lsn = NULL
             WHERE singleton = true",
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
        let checkpoint: Option<String> = Spi::get_one(
            "SELECT position_kind FROM sync_client_checkpoints
             WHERE user_id = 'u1' AND client_id = 'c1' AND bucket_id = 'user:u1'",
        )
        .unwrap();
        assert_eq!(checkpoint.as_deref(), Some("generation_start"));
    }

    #[pg_test]
    fn test_pull_ignores_malformed_effect_beyond_boundary() {
        setup_pull_fixtures();
        Spi::run(
            "INSERT INTO sync_changelog (
                 bucket_id, table_name, record_id, operation, stream_generation,
                 commit_lsn, event_ordinal, effect_ordinal, relation_id, row_version
             )
             SELECT 'user:u1', 'test_orders',
                    'f0000000-0000-4000-8000-000000000001', 1,
                    runtime.stream_generation, 'FFFFFFFF/FFFFFFFE'::pg_lsn,
                    NULL, 0, registry.relation_id, gen_random_uuid()
             FROM sync_runtime_state runtime
             JOIN sync_registry registry ON registry.table_name = 'test_orders'
             JOIN sync_registry_generations generation
               ON generation.generation = registry.registry_generation
              AND generation.state = 'active'
             WHERE runtime.singleton",
        )
        .unwrap();

        let response = pull_client(
            "u1",
            "c1",
            1,
            json!({ "user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0) }),
            100,
        );

        assert!(response.get("error").is_none());
        assert!(!response["changes"].as_array().unwrap().is_empty());
    }

    #[pg_test]
    fn test_direct_write_advances_opaque_version() {
        setup_test_tables();
        register_client("u1", "c1");

        Spi::run(
            "INSERT INTO test_orders (id, user_id, title, updated_at) VALUES
             ('00c5e571-1111-1111-1111-111111111111', 'u1', 'GUC Test',
              '2025-06-15T12:00:00.000Z')",
        )
        .unwrap();
        let first_version =
            current_row_version("test_orders", "00c5e571-1111-1111-1111-111111111111");
        Spi::run(
            "UPDATE test_orders
             SET title = 'Direct update'
             WHERE id = '00c5e571-1111-1111-1111-111111111111'",
        )
        .unwrap();
        let second_version =
            current_row_version("test_orders", "00c5e571-1111-1111-1111-111111111111");
        assert_ne!(second_version, first_version);
    }

    #[pg_test]
    fn worker_runtime_identity_rejects_recreated_state() {
        setup_test_tables();
        let original = Spi::connect(|client| {
            let row = client
                .select(
                    "SELECT stream_generation, active_slot_name::text AS active_slot_name
                     FROM synchro.sync_runtime_state WHERE singleton",
                    None,
                    &[],
                )?
                .first();
            Ok::<_, pgrx::spi::Error>(
                (
                    row.get_by_name::<String, &str>("stream_generation")?,
                    row.get_by_name::<String, &str>("active_slot_name")?,
                ),
            )
        })
        .expect("load original runtime identity");
        let original_generation = original.0.expect("original stream generation");
        let original_slot = original.1;
        let expected_slot = "synchro_worker_identity";
        Spi::run_with_args(
            "UPDATE synchro.sync_runtime_state
             SET active_slot_name = $1, updated_at = now()
             WHERE singleton",
            &[expected_slot.into()],
        )
        .expect("set worker identity slot");

        let (identity, _) = Spi::connect(|client| {
            crate::bgworker::capture_worker_runtime_identity(client, "unused")
        })
        .expect("capture worker runtime identity");
        let unchanged = Spi::connect(|client| {
            crate::bgworker::validate_worker_runtime_identity(client, &identity)
        });
        assert!(unchanged.is_ok(), "unchanged runtime identity must validate");

        Spi::run_with_args(
            "UPDATE synchro.sync_runtime_state
             SET stream_generation = $1, updated_at = now()
             WHERE singleton",
            &["recreated-worker-runtime".into()],
        )
        .expect("replace runtime stream generation");
        let recreated = Spi::connect(|client| {
            crate::bgworker::validate_worker_runtime_identity(client, &identity)
        });
        assert!(recreated.is_err(), "recreated runtime state must invalidate identity");

        Spi::run_with_args(
            "UPDATE synchro.sync_runtime_state
             SET stream_generation = $1, active_slot_name = NULL, updated_at = now()
             WHERE singleton",
            &[original_generation.clone().into()],
        )
        .expect("prepare unbound worker runtime");
        let startup_identity = Spi::connect(|client| {
            crate::bgworker::capture_worker_startup_identity(client, expected_slot)
        })
        .expect("capture startup worker runtime identity");
        let startup_unchanged = Spi::connect(|client| {
            crate::bgworker::validate_worker_startup_identity(client, &startup_identity)
        });
        assert!(
            startup_unchanged.is_ok(),
            "unbound startup runtime identity must validate"
        );
        Spi::run_with_args(
            "UPDATE synchro.sync_runtime_state
             SET stream_generation = $1, updated_at = now()
             WHERE singleton",
            &["recreated-startup-runtime".into()],
        )
        .expect("replace startup runtime stream generation");
        let startup_recreated = Spi::connect(|client| {
            crate::bgworker::validate_worker_startup_identity(client, &startup_identity)
        });
        assert!(
            startup_recreated.is_err(),
            "recreated startup runtime state must invalidate identity"
        );

        Spi::run_with_args(
            "UPDATE synchro.sync_runtime_state
             SET stream_generation = $1, active_slot_name = $2, updated_at = now()
             WHERE singleton",
            &[original_generation.into(), original_slot.into()],
        )
        .expect("restore runtime identity");
    }

    #[pg_test]
    fn worker_slot_binding_selects_reuse_create_or_fail() {
        let unbound = crate::bgworker::WorkerStartupIdentity {
            runtime: crate::bgworker::WorkerRuntimeIdentity {
                stream_generation: "unbound-generation".to_string(),
                slot_name: "unbound-slot".to_string(),
            },
            active_slot_is_unbound: true,
        };
        let bound = crate::bgworker::WorkerStartupIdentity {
            runtime: crate::bgworker::WorkerRuntimeIdentity {
                stream_generation: "bound-generation".to_string(),
                slot_name: "bound-slot".to_string(),
            },
            active_slot_is_unbound: false,
        };

        assert_eq!(
            crate::bgworker::slot_binding_decision(&unbound, false),
            crate::bgworker::SlotBindingDecision::Create,
        );
        assert_eq!(
            crate::bgworker::slot_binding_decision(&unbound, true),
            crate::bgworker::SlotBindingDecision::Fail,
        );
        assert_eq!(
            crate::bgworker::slot_binding_decision(&bound, true),
            crate::bgworker::SlotBindingDecision::Reuse,
        );
    }

    fn reset_runtime_for_unbound_registration_test() {
        Spi::run(
            "UPDATE synchro.sync_runtime_state
             SET active_slot_name = NULL,
                 active_publication_name = NULL,
                 active_publication_oid = NULL,
                 updated_at = now()
             WHERE singleton;
             UPDATE synchro.sync_wal_progress
             SET generation_start_lsn = NULL,
                 materialized_commit_lsn = NULL,
                 materialized_end_lsn = NULL,
                 acknowledged_end_lsn = NULL,
                 processed_end_lsn = NULL,
                 updated_at = now()
             WHERE singleton",
        )
        .expect("reset runtime for unbound registration test");
    }

    fn bind_test_runtime_after_registration(slot: &str) -> i64 {
        Spi::run_with_args(
            "UPDATE synchro.sync_runtime_state
             SET active_slot_name = $1,
                  updated_at = now()
             WHERE singleton",
            &[slot.into()],
        )
        .expect("bind unbound registration test runtime");
        Spi::get_one_with_args(
            "SELECT count(*)
             FROM synchro.sync_registry_activation_requests request
             JOIN synchro.sync_registry_generations generation
               ON generation.generation = request.registry_generation
              AND generation.state = 'pending'
             WHERE request.emitted_at IS NOT NULL",
            &[],
        )
        .expect("read unbound registration activation requests")
        .expect("unbound registration activation message count")
    }

    fn create_and_register_unbound_test_table(table: &str) {
        Spi::run(&format!(
            "CREATE TABLE {table} (
                 id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                 user_id TEXT NOT NULL,
                 title TEXT NOT NULL DEFAULT '',
                 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                 deleted_at TIMESTAMPTZ
             )"
        ))
        .expect("create unbound registration test table");
        Spi::run(&format!(
            "SELECT synchro.synchro_prepare_projection_view(
                 'public.{table}', '{table}', ARRAY['user_id']
             );
             SELECT tests.register_test_table(
                 '{table}',
                 $$SELECT 'user:' || (user_id #>> '{{}}') FROM synchro_projection.{table} WHERE record_id = p_key::text$$,
                 'single_scope'
             )"
        ))
        .expect("register unbound registration test table");
    }

    #[pg_test]
    fn registration_committed_before_initial_slot_binding_is_replayed() {
        setup_test_tables();
        reset_runtime_for_unbound_registration_test();
        create_and_register_unbound_test_table("test_prebound_registration");

        let activation_messages = bind_test_runtime_after_registration("synchro_prebound_test");
        reset_runtime_for_unbound_registration_test();

        assert_eq!(
            activation_messages, 1,
            "registration activation was lost before initial slot binding"
        );
    }

    #[pg_test]
    fn repeated_unbound_reinstalls_replay_every_pending_registration() {
        setup_test_tables();
        for (index, table) in [
            "test_reinstall_registration_one",
            "test_reinstall_registration_two",
            "test_reinstall_registration_three",
        ]
        .into_iter()
        .enumerate()
        {
            reset_runtime_for_unbound_registration_test();
            create_and_register_unbound_test_table(table);
            let slot = format!("synchro_reinstall_test_{index}");
            let activation_messages = bind_test_runtime_after_registration(&slot);
            assert_eq!(
                activation_messages,
                i64::try_from(index + 1).expect("activation count fits"),
                "pending registration {table} was lost during repeated reinstall"
            );
        }
        reset_runtime_for_unbound_registration_test();
    }

    fn backfill_scope_generation(scope_id: &str) -> i64 {
        Spi::get_one_with_args(
            "SELECT membership_generation
             FROM sync_scope_state
             WHERE scope_id = $1",
            &[scope_id.into()],
        )
        .unwrap()
        .expect("backfill scope generation")
    }

    fn backfill_edge_count(table_name: &str, record_id: &str, bucket_id: &str) -> i64 {
        Spi::get_one_with_args(
            "SELECT count(*)
             FROM sync_bucket_edges
             WHERE table_name = $1 AND record_id = $2 AND bucket_id = $3",
            &[table_name.into(), record_id.into(), bucket_id.into()],
        )
        .unwrap()
        .expect("backfill edge count")
    }

    #[pg_test]
    fn backfill_membership_spi_query_is_batched() {
        setup_test_tables();
        let record_ids = vec![
            "1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a".to_string(),
            "1b1b1b1b-1b1b-1b1b-1b1b-1b1b1b1b1b1b".to_string(),
        ];
        for record_id in &record_ids {
            Spi::run_with_args(
                "INSERT INTO test_products (id, name, price)
                 VALUES ($1::uuid, 'Bounded membership', 12)",
                &[record_id.as_str().into()],
            )
            .expect("insert bounded membership product");
            insert_changelog("global", "test_products", record_id, 1);
        }

        let registration = Spi::connect(|client| {
            let registry = crate::registry::load_registry_from_client(client)?;
            Ok::<_, pgrx::spi::Error>(
                registry
                    .into_iter()
                    .find(|registration| registration.table_name == "test_products")
                    .expect("product membership registration"),
            )
        })
        .expect("load product membership registration");
        let query = crate::materialize::membership_batch_query(&registration)
            .expect("build bounded membership query");
        let (memberships, query_count) = query_counts::measure(0, || {
            Spi::connect(|client| {
                crate::materialize::resolve_membership_batch(client, &registration, &record_ids)
            })
            .expect("resolve bounded membership batch")
        });
        let response: pgrx::JsonB = Spi::get_one(
            "SELECT synchro_backfill_bucket_edges('test_products', 1000)",
        )
        .expect("run bounded membership backfill")
        .expect("bounded membership backfill response");

        assert_eq!(query.matches("pg_catalog.unnest($1::text[])").count(), 1);
        assert_eq!(query.matches("CROSS JOIN LATERAL").count(), 1);
        assert_eq!(query_count, 1);
        assert_eq!(memberships.len(), 2);
        assert!(memberships.values().all(|scopes| scopes == &["global"]));
        assert_eq!(response.0["records"], json!(2));
        assert_eq!(response.0["edges"], json!(2));
    }

    // Materialization records a processed boundary, which requires a generation
    // start. The test cluster has no slot that sets one.
    fn bind_test_wal_progress() {
        Spi::run(
            "UPDATE synchro.sync_wal_progress
             SET generation_start_lsn = '0/1', processed_end_lsn = '0/1'
             WHERE singleton",
        )
        .expect("bind test WAL progress");
    }

    // Pair decoded after-images with the fences emitted by the actual source DML.
    // pg_test runs inside one transaction, so a logical slot cannot see those writes.
    fn materialize_fenced_images(commit_lsn: u64, images: Vec<TupleImage>) -> Result<(), String> {
        let xid = Spi::get_one::<String>("SELECT pg_current_xact_id()::text").unwrap().unwrap();
        let fences = Spi::get_one::<pgrx::JsonB>(
            "SELECT jsonb_agg(f ORDER BY dml_ordinal) FROM (
                 SELECT fence_id, dml_ordinal, registration_kind, relation_id, table_id,
                        physical_schema, physical_relation, physical_relation_oid::bigint,
                        operation, old_record_id, new_record_id, old_capture_key, new_capture_key,
                        row_version
                 FROM synchro.sync_write_fences
                 WHERE transaction_xid = pg_current_xact_id() AND coverage = 'pending'
             ) f",
        ).unwrap().unwrap().0;
        let fences = fences.as_array().unwrap();
        assert_eq!(fences.len(), images.len());
        let mut events = Vec::new();
        let mut messages = Vec::new();
        for (index, (fence, image)) in fences.iter().zip(images).enumerate() {
            events.push(WalEvent {
                operation: match fence["operation"].as_str().unwrap() {
                    "insert" => ChangeOperation::Insert,
                    "update" => ChangeOperation::Update,
                    other => panic!("unexpected source operation {other}"),
                },
                relation: RelationKey::new(
                    fence["physical_schema"].as_str().unwrap(),
                    fence["physical_relation"].as_str().unwrap(),
                    fence["physical_relation_oid"].as_u64().unwrap() as u32,
                ),
                event_ordinal: index as u64,
                before: None,
                after: Some(image),
            });
            messages.push(WalLogicalMessage {
                prefix: "synchro_fence".into(),
                content: serde_json::to_vec(fence).unwrap(),
                message_lsn: commit_lsn,
                event_boundary: index as u64 + 1,
            });
        }
        let transaction = WalTransaction {
            xid: xid.parse().unwrap(),
            final_lsn: commit_lsn,
            commit_lsn,
            end_lsn: commit_lsn + 1,
            commit_timestamp: 0,
            events,
            truncates: Vec::new(),
            messages,
        };
        Spi::connect_mut(|client| {
            crate::bgworker::materialize_transaction_for_test(client, &transaction)
        })
    }

    #[pg_test]
    fn wal_key_type_output_matches_push_pull_rebuild_and_reset() {
        setup_test_tables();
        let cases = [
            ("network_items", "inet", "10.0.0.1"),
            ("padded_items", "char(4)", "a   "),
        ];
        for (table, key_type, _) in cases {
            Spi::run(&format!(
                "CREATE TABLE public.{table} (id {key_type} PRIMARY KEY, label text NOT NULL);
                 SELECT tests.register_test_table(
                     '{table}', $$SELECT 'user:u1'::text WHERE p_key IS NOT NULL$$, 'single_scope'
                 )"
            )).unwrap();
        }
        activate_pending_registry_for_test();
        bind_test_wal_progress();
        register_client("u1", "c1");
        let mut images = Vec::new();
        let mut checksums = HashMap::new();
        for (table, _, key) in cases {
            let response = push_client(
                "u1", "c1", table,
                vec![push_mutation(
                    ("u1", "c1"), table, table, "insert", key, None,
                    Some(&[("label", json!("item"))]),
                )],
            );
            let accepted = &response.json["accepted"][0];
            assert_eq!(accepted["status"], "applied", "{}", response.json);
            assert_eq!(accepted["server_row"][primary_key_field_id(table)], key);
            assert_eq!(synced_fence_operations(table, key).as_deref(), Some("insert"));
            checksums.insert(table_id(table), accepted["row_checksum"].clone());
            images.push(TupleImage::from([
                ("id".into(), TupleValue::Text(key.as_bytes().to_vec())),
                ("label".into(), TupleValue::Text(b"item".to_vec())),
            ]));
        }
        materialize_fenced_images(5, images).unwrap();
        let pull = pull_client(
            "u1", "c1", 1, json!({"user:u1": scope_cursor_ref("u1", "c1", "user:u1", 0)}), 10,
        );
        let rebuild = rebuild_client("u1", "c1", "user:u1", None, 10);
        for rows in [&pull["changes"], &rebuild["records"]] {
            assert_eq!(rows.as_array().unwrap().len(), 2);
            for (table, _, key) in cases {
                let id = table_id(table);
                let row = rows.as_array().unwrap().iter().find(|r| r["table"] == id).unwrap();
                assert_eq!(row["row"][primary_key_field_id(table)], key);
                assert_eq!(row["row_checksum"], checksums[&id]);
            }
        }
        configure_reset_test_slot("synchro_reset_old");
        let id = reset_id(&prepare_reset_for_test("synchro_reset_candidate"));
        lock_and_stage_reset(&id, "synchro_reset_candidate");
        assert_eq!(Spi::get_one_with_args::<i64>(
            "SELECT count(*) FROM synchro.sync_stream_reset_captured_rows staged
             JOIN synchro.sync_captured_rows live USING (relation_id, record_id, row_data, checksum)
             WHERE staged.reset_id = $1::uuid",
            &[id.as_str().into()],
        ).unwrap(), Some(2));
    }

    #[pg_test]
    fn wal_capture_json_matches_reset_and_revokes_dependent_membership() {
        let fixture = membership_dependency_fixture();
        let dependency = create_capture_dependency_table(false);
        Spi::run(&format!(
            "ALTER TABLE public.{dependency} ADD COLUMN policy jsonb, ADD COLUMN metadata json;
             SELECT synchro.synchro_prepare_projection_view(
                 'public.{dependency}', '{dependency}', ARRAY['policy']
             );
             SELECT synchro.synchro_register_capture_dependency(
                 'public.{dependency}', ARRAY['id'], ARRAY['policy', 'metadata']
             )"
        )).unwrap();
        let body = format!(
            "SELECT {} WHERE new_row #> '{{policy,target}}' IS NOT NULL",
            target_row_expression(&fixture, "(new_row #>> '{policy,target}')::integer")
        );
        create_impact_function(&fixture, &body, true, true);
        ensure_authoritative_scopes(&["target-scope", "restricted"]);
        Spi::run(&format!(
            "SELECT synchro.synchro_register_membership_dependency(
                 '{dependency}', '{target}', 'public.{impact}', ARRAY['id','policy','metadata'], 1
             );
             CREATE OR REPLACE FUNCTION public.{membership}(p_key integer) RETURNS SETOF text
             LANGUAGE sql STABLE SECURITY INVOKER SET search_path = pg_catalog, synchro
             BEGIN ATOMIC
                 SELECT CASE WHEN EXISTS (
                     SELECT FROM synchro_projection.{dependency}
                     WHERE policy ->> 'target' = p_key::text AND policy -> 'allow' = 'false'::jsonb
                 ) THEN 'restricted' ELSE 'target-scope' END;
             END;
             SELECT synchro.synchro_register_table(
                 'public.{target}', 'public.{membership}', 'single_scope',
                 p_affected_scopes => ARRAY['target-scope','restricted']
             )",
            target = fixture.target_table,
            membership = fixture.target_membership,
            impact = fixture.impact_function,
        )).unwrap();
        activate_pending_registry_for_test();
        bind_test_wal_progress();
        Spi::run(&format!(
            "INSERT INTO public.{} (id, updated_at) VALUES (7, '2000-01-01 00:00:00+00')",
            fixture.target_table,
        )).unwrap();
        materialize_fenced_images(3, vec![TupleImage::from([
            ("id".into(), TupleValue::Text(b"7".to_vec())),
            ("label".into(), TupleValue::Text(Vec::new())),
            ("updated_at".into(), TupleValue::Text(b"2000-01-01 00:00:00+00".to_vec())),
            ("deleted_at".into(), TupleValue::Null),
        ])]).unwrap();
        let membership = || Spi::get_one_with_args::<String>(
            "SELECT bucket_id FROM synchro.sync_bucket_edges WHERE relation_id = $1::uuid AND record_id = '7'",
            &[fixture.target_relation_id.as_str().into()],
        ).unwrap().unwrap();
        assert_eq!(membership(), "target-scope");

        let policy = json!({"allow":false,"target":7,"rules":{"roles":["admin"]}});
        let metadata = json!({"source":{"version":1}});
        // Start a second logical transaction in the pg_test transaction.
        Spi::run("SET LOCAL synchro.dml_ordinal = '0'").unwrap();
        Spi::run_with_args(
            &format!("INSERT INTO public.{dependency} (id, target_id, policy, metadata)
                      VALUES (1, 7, $1::jsonb, $2::json)"),
            &[policy.to_string().into(), metadata.to_string().into()],
        ).unwrap();
        Spi::run(&format!("UPDATE public.{dependency} SET internal_note = 'changed'")).unwrap();
        let image = |policy, metadata| TupleImage::from([
            ("id".into(), TupleValue::Text(b"1".to_vec())),
            ("policy".into(), policy),
            ("metadata".into(), metadata),
        ]);
        materialize_fenced_images(5, vec![
            image(TupleValue::Text(policy.to_string().into_bytes()), TupleValue::Text(metadata.to_string().into_bytes())),
            image(TupleValue::Unchanged, TupleValue::Unchanged),
        ]).unwrap();
        assert_eq!(membership(), "restricted");
        let live = Spi::get_one::<pgrx::JsonB>(
            "SELECT row_data FROM synchro.sync_capture_dependency_rows",
        ).unwrap().unwrap().0;
        assert_eq!(live, json!({"id":1, "policy":policy, "metadata":metadata}));
        configure_reset_test_slot("synchro_reset_old");
        let id = reset_id(&prepare_reset_for_test("synchro_reset_candidate"));
        lock_and_stage_reset(&id, "synchro_reset_candidate");
        let staged = Spi::get_one_with_args::<pgrx::JsonB>(
            "SELECT row_data FROM synchro.sync_stream_reset_capture_dependency_rows WHERE reset_id = $1::uuid",
            &[id.as_str().into()],
        ).unwrap().unwrap().0;
        assert_eq!(staged, live);
        Spi::connect_mut(|client| crate::stream_reset::activate_stream_reset_for_test(client, &id)).unwrap();
        assert_eq!(membership(), "restricted");
    }

    fn wal_counting_image(registration: &TableRegistration, record_id: &str) -> TupleImage {
        registration
            .fields
            .iter()
            .map(|field| {
                let value = match field.physical_column.as_str() {
                    "id" => TupleValue::Text(record_id.as_bytes().to_vec()),
                    "user_id" => TupleValue::Text(b"u1".to_vec()),
                    "title" => TupleValue::Text(b"WAL query count".to_vec()),
                    "amount" => TupleValue::Text(b"0".to_vec()),
                    "created_at" | "updated_at" => {
                        TupleValue::Text(b"2000-01-01 00:00:00+00".to_vec())
                    }
                    "deleted_at" => TupleValue::Null,
                    column => panic!("unexpected test_orders synced column {column}"),
                };
                (field.physical_column.clone(), value)
            })
            .collect()
    }

    fn wal_counting_transaction(
        registration: &TableRegistration,
        commit_lsn: u64,
        start: u32,
        count: u32,
    ) -> WalTransaction {
        let xid: String = Spi::get_one("SELECT pg_current_xact_id()::text")
            .expect("read WAL counting transaction xid")
            .expect("WAL counting transaction xid");
        let xid = xid.parse().expect("parse WAL counting transaction xid");
        let relation = RelationKey::new(
            registration.physical_schema.clone(),
            registration.physical_relation.clone(),
            registration.physical_relation_oid,
        );
        let mut events = Vec::new();
        let mut messages = Vec::new();
        for offset in 0..count {
            let sequence = start + offset;
            let record_id = format!("31000000-0000-4000-8000-{sequence:012x}");
            let fence_id = format!("32000000-0000-4000-8000-{sequence:012x}");
            let row_version = format!("33000000-0000-4000-8000-{sequence:012x}");
            Spi::run_with_args(
                "INSERT INTO test_orders (id, user_id, title)
                 VALUES ($1::uuid, 'u1', 'WAL query count')",
                &[record_id.as_str().into()],
            )
            .expect("insert WAL counting source row");
            Spi::run_with_args(
                "INSERT INTO synchro.sync_write_fences (
                     fence_id, transaction_xid, dml_ordinal, relation_id,
                     registration_kind, table_id,
                     physical_schema, physical_relation, physical_relation_oid,
                     operation, old_record_id, new_record_id, row_version
                 ) VALUES (
                     $1::uuid, pg_current_xact_id(), $2, $3::uuid,
                     'synced', $4::uuid, $5, $6, $7::oid,
                     'insert', NULL, $8, $9::uuid
                 )",
                &[
                    fence_id.as_str().into(),
                    i64::from(offset + 1).into(),
                    registration.relation_id.as_str().into(),
                    registration.table_id.as_str().into(),
                    registration.physical_schema.as_str().into(),
                    registration.physical_relation.as_str().into(),
                    i64::from(registration.physical_relation_oid).into(),
                    record_id.as_str().into(),
                    row_version.as_str().into(),
                ],
            )
            .expect("insert WAL counting fence");
            events.push(WalEvent {
                operation: ChangeOperation::Insert,
                relation: relation.clone(),
                event_ordinal: u64::from(offset),
                before: None,
                after: Some(wal_counting_image(registration, &record_id)),
            });
            messages.push(WalLogicalMessage {
                prefix: "synchro_fence".to_string(),
                content: serde_json::to_vec(&json!({
                    "fence_id": fence_id,
                    "dml_ordinal": offset + 1,
                    "registration_kind": "synced",
                    "relation_id": registration.relation_id,
                    "table_id": registration.table_id,
                    "physical_schema": registration.physical_schema,
                    "physical_relation": registration.physical_relation,
                    "physical_relation_oid": registration.physical_relation_oid,
                    "operation": "insert",
                    "old_record_id": serde_json::Value::Null,
                    "new_record_id": record_id,
                    "old_capture_key": serde_json::Value::Null,
                    "new_capture_key": serde_json::Value::Null,
                    "row_version": row_version,
                }))
                .expect("encode WAL counting fence"),
                message_lsn: commit_lsn,
                event_boundary: u64::from(offset) + 1,
            });
        }
        WalTransaction {
            xid,
            final_lsn: commit_lsn,
            commit_lsn,
            end_lsn: commit_lsn + 1,
            commit_timestamp: 0,
            events,
            truncates: Vec::new(),
            messages,
        }
    }

    fn independent_wal_sources(sizes: &[u32]) -> Vec<WalTransaction> {
        setup_test_tables();
        bind_test_wal_progress();
        let registration = Spi::connect(crate::registry::load_registry_from_client)
            .unwrap()
            .into_iter()
            .find(|row| row.table_name == "test_orders")
            .unwrap();
        let mut start = 1;
        let mut sources = Vec::new();
        for (index, &size) in (1u32..).zip(sizes) {
            let mut tx = wal_counting_transaction(
                &registration, u64::from(index) * 0x100, start, size,
            );
            // Give the simulated source commits distinct, matching full fence XIDs.
            tx.xid += index;
            tx.commit_timestamp = i64::from(index) * 1000;
            let first = format!("32000000-0000-4000-8000-{start:012x}");
            start += size;
            let end = format!("32000000-0000-4000-8000-{start:012x}");
            Spi::run_with_args(
                "UPDATE synchro.sync_write_fences SET transaction_xid = $1::xid8
                 WHERE fence_id >= $2::uuid AND fence_id < $3::uuid",
                &[tx.xid.to_string().as_str().into(), first.as_str().into(), end.as_str().into()],
            ).unwrap();
            sources.push(tx);
        }
        sources
    }

    // Change an unrelated relation after writing the ledger. Sequence advances
    // survive rollback, so the trigger can invalidate just the first attempt.
    fn invalidate_wal_windows(attempts: usize) {
        Spi::run(&format!(
            "CREATE TEMP TABLE catalog_probe (id int);
             CREATE TEMP SEQUENCE catalog_attempt;
             CREATE FUNCTION pg_temp.invalidate_window() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF nextval('pg_temp.catalog_attempt') <= {attempts} THEN
                     ALTER TABLE pg_temp.catalog_probe ADD COLUMN extra int;
                 END IF;
                 RETURN NULL;
             END $$;
             CREATE TRIGGER invalidate_window AFTER INSERT ON synchro.sync_wal_transactions
             FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.invalidate_window()"
        )).unwrap();
    }

    #[pg_test]
    fn wal_singletons_revalidate_ddl_and_metadata_changes() {
        let sources = independent_wal_sources(&[1; 5]);
        let materialize = |index| {
            let (result, queries) = query_counts::measure(0, || {
                crate::bgworker::materialize_batch_for_test(&sources[index..=index])
            });
            result.unwrap();
            queries
        };
        let cold = materialize(0);
        let warm = materialize(1);
        assert!(warm < cold);
        Spi::run("CREATE TEMP TABLE unrelated_catalog_change (id integer)").unwrap();
        assert!(materialize(2) > warm);
        assert_eq!(materialize(3), warm);
        Spi::run("UPDATE synchro.sync_membership_limits SET max_scope_fanout = max_scope_fanout + 1").unwrap();
        assert!(materialize(4) > warm);
        assert_eq!(Spi::get_one::<i64>("SELECT count(*) FROM synchro.sync_changelog").unwrap(), Some(5));
    }

    #[pg_test]
    fn wal_singleton_rejects_revoked_access_after_a_warm_batch() {
        let sources = independent_wal_sources(&[1, 1, 1]);
        crate::bgworker::materialize_batch_for_test(&sources[..2]).unwrap();
        Spi::run("REVOKE SELECT ON test_orders FROM synchro_owner").unwrap();
        assert_eq!(crate::bgworker::retry_batch_for_test(&sources[2..]), (1, vec![], Some(0x300)));
        assert_eq!(Spi::get_one::<bool>(
            "SELECT processed_end_lsn = '0/201' AND (SELECT count(*) FROM synchro.sync_changelog) = 2
             FROM synchro.sync_wal_progress"
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn wal_batch_retries_one_invalidated_window_atomically() {
        let sources = independent_wal_sources(&[1, 1, 1]);
        invalidate_wal_windows(1);
        assert_eq!(crate::bgworker::retry_batch_for_test(&sources), (2, vec![3], None));
        assert_eq!(Spi::get_one::<bool>(
            "SELECT processed_end_lsn = '0/301' AND acknowledged_end_lsn IS NULL
                 AND (SELECT count(*) FROM synchro.sync_wal_transactions WHERE replay_count = 0) = 3
                 AND (SELECT count(*) FROM synchro.sync_changelog) = 3
                 AND (SELECT count(*) FROM synchro.sync_write_fences WHERE coverage = 'materialized') = 3
             FROM synchro.sync_wal_progress"
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn wal_batch_repeated_invalidation_falls_back_in_order() {
        let sources = independent_wal_sources(&[1, 1, 1]);
        invalidate_wal_windows(2);
        assert_eq!(crate::bgworker::retry_batch_for_test(&sources), (2, vec![1, 2, 3], None));
    }

    #[pg_test]
    fn wal_batch_live_drift_stops_at_first_source_without_window_retry() {
        let sources = independent_wal_sources(&[1, 1, 1]);
        Spi::run("ALTER TABLE test_orders DISABLE TRIGGER USER").unwrap();
        assert_eq!(crate::bgworker::retry_batch_for_test(&sources), (1, vec![], Some(0x100)));
        assert_eq!(Spi::get_one::<i64>("SELECT count(*) FROM synchro.sync_wal_transactions").unwrap(), Some(0));
    }

    #[pg_test]
    fn wal_late_coverage_mismatch_rolls_back_every_page() {
        let sources = independent_wal_sources(&[501]);
        Spi::run(
            "CREATE FUNCTION pg_temp.redirect_coverage() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 NEW.event_ordinal := NEW.event_ordinal + 1;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER redirect_coverage BEFORE UPDATE OF coverage ON synchro.sync_write_fences
             FOR EACH ROW WHEN (NEW.event_ordinal = 500) EXECUTE FUNCTION pg_temp.redirect_coverage()"
        ).unwrap();
        assert_eq!(crate::bgworker::retry_batch_for_test(&sources), (0, vec![], Some(0x100)));
        assert_eq!(Spi::get_one::<bool>(
            "SELECT processed_end_lsn = '0/1' AND acknowledged_end_lsn IS NULL
                 AND NOT EXISTS (SELECT FROM synchro.sync_wal_transactions)
                 AND NOT EXISTS (SELECT FROM synchro.sync_wal_events)
                 AND NOT EXISTS (SELECT FROM synchro.sync_changelog)
                 AND NOT EXISTS (SELECT FROM synchro.sync_write_fences WHERE coverage <> 'pending')
             FROM synchro.sync_wal_progress"
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn wal_membership_observes_only_committed_source_prefixes() {
        Spi::run(
            "CREATE TABLE test_orders (
                 id UUID PRIMARY KEY, user_id TEXT NOT NULL, title TEXT NOT NULL,
                 updated_at TIMESTAMPTZ DEFAULT now(), deleted_at TIMESTAMPTZ
             );
             SELECT synchro.synchro_prepare_projection_view(
                 'public.test_orders', 'test_orders', ARRAY['user_id']
             );
             SELECT tests.register_test_table(
                'test_orders',
                $$SELECT 'first' FROM synchro_projection.test_orders current_row
                  WHERE current_row.record_id = p_key::text
                    AND NOT EXISTS (SELECT FROM synchro_projection.test_orders sibling
                                    WHERE sibling.record_id <> current_row.record_id)$$,
                'single_scope'
             )"
        ).unwrap();
        activate_pending_registry_for_test();
        bind_test_wal_progress();
        let registration = Spi::connect(crate::registry::load_registry_from_client)
            .unwrap().into_iter().find(|r| r.table_name == "test_orders").unwrap();
        // Commit the lexically greater key first. Only it sees an empty sibling set.
        let sources = [
            wal_counting_transaction(&registration, 0x100, 2, 1),
            wal_counting_transaction(&registration, 0x200, 1, 1),
        ];
        crate::bgworker::materialize_batch_for_test(&sources).unwrap();
        assert_eq!(Spi::get_one::<bool>(
            "SELECT count(*) = 1 AND bool_and(bucket_id = 'first' AND commit_lsn = '0/100'
                    AND record_id = '31000000-0000-4000-8000-000000000002')
             FROM synchro.sync_changelog"
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn wal_late_projection_failure_rolls_back_all_chunks() {
        let mut sources = independent_wal_sources(&[501]);
        sources[0].events[500].after.as_mut().unwrap().remove("amount");
        assert_eq!(crate::bgworker::retry_batch_for_test(&sources), (0, vec![], Some(0x100)));
        assert_eq!(Spi::get_one::<bool>(
            "SELECT processed_end_lsn = '0/1' AND materialized_end_lsn IS NULL
                 AND NOT EXISTS (SELECT FROM synchro.sync_wal_transactions)
                 AND NOT EXISTS (SELECT FROM synchro.sync_wal_events)
                 AND NOT EXISTS (SELECT FROM synchro.sync_captured_rows)
                 AND NOT EXISTS (SELECT FROM synchro.sync_captured_projections)
                 AND NOT EXISTS (SELECT FROM synchro.sync_changelog)
                 AND NOT EXISTS (SELECT FROM synchro.sync_bucket_edges)
                 AND NOT EXISTS (SELECT FROM synchro.sync_write_fences WHERE coverage <> 'pending')
             FROM synchro.sync_wal_progress"
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn wal_chunks_share_current_rows_and_preserve_each_image() {
        let mut sources = independent_wal_sources(&[503]);
        let tx = &mut sources[0];
        let large_title = "quoted \"text\"".repeat(1024);
        tx.events[0].after.as_mut().unwrap().insert(
            "title".into(), TupleValue::Text(large_title.clone().into_bytes()),
        );
        // Follow the first page's inserts with two updates of one key and
        // a physical delete of another. Preserve unchanged TOAST across both updates.
        for (index, original, operation) in [(500, 0, "update"), (501, 0, "update"), (502, 1, "delete")] {
            let before = tx.events[original].after.clone().unwrap();
            let event = &mut tx.events[index];
            event.before = Some(before.clone());
            let id = format!("31000000-0000-4000-8000-{:012x}", original + 1);
            let mut fence: Value = serde_json::from_slice(&tx.messages[index].content).unwrap();
            fence["operation"] = json!(operation);
            fence["old_record_id"] = json!(id);
            if operation == "delete" {
                event.operation = ChangeOperation::Delete;
                event.after = None;
                fence["new_record_id"] = Value::Null;
            } else {
                event.operation = ChangeOperation::Update;
                let mut after = before;
                after.insert("title".into(), TupleValue::Unchanged);
                after.insert("user_id".into(), TupleValue::Text(format!("u{index}").into_bytes()));
                event.after = Some(after);
                fence["new_record_id"] = json!(id);
            }
            Spi::run_with_args(
                "UPDATE synchro.sync_write_fences SET operation = $2, old_record_id = $3,
                     new_record_id = CASE WHEN $2 = 'delete' THEN NULL ELSE $3 END
                 WHERE fence_id = $1::uuid",
                &[fence["fence_id"].as_str().unwrap().into(), operation.into(), id.as_str().into()],
            ).unwrap();
            tx.messages[index].content = serde_json::to_vec(&fence).unwrap();
        }
        assert_eq!(crate::bgworker::retry_batch_for_test(&sources), (0, vec![1], None));
        assert_eq!(Spi::get_one_with_args::<bool>(
            "SELECT (SELECT count(*) FROM synchro.sync_captured_rows) = 499
                AND (SELECT count(*) FROM synchro.sync_captured_projections) = 505
                AND (SELECT count(*) FROM synchro.sync_write_fences WHERE coverage = 'materialized') = 503
                AND NOT EXISTS (SELECT FROM synchro.sync_captured_rows WHERE record_id = '31000000-0000-4000-8000-000000000002')
                AND (SELECT count(*) FROM (VALUES (0,500), (500,501), (1,502)) AS pair(prev,following)
                     JOIN synchro.sync_captured_projections a ON a.event_ordinal = pair.prev AND a.image_kind = 'after'
                     JOIN synchro.sync_captured_projections b ON b.event_ordinal = pair.following AND b.image_kind = 'before'
                     WHERE (a.record_id,a.row_version,a.row_data,a.checksum) = (b.record_id,b.row_version,b.row_data,b.checksum)) = 3
                AND EXISTS (
                    SELECT FROM synchro.sync_captured_rows c
                    JOIN synchro.sync_bucket_edges e USING (relation_id,record_id,row_version,checksum)
                    JOIN synchro.sync_registry_fields f USING (registry_generation,relation_id)
                    WHERE c.source_event_ordinal = 501 AND e.bucket_id = 'user:u501'
                      AND f.physical_column = 'title' AND c.row_data ->> f.field_id::text = $1
                )",
            &[large_title.as_str().into()],
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn wal_batch_preserves_event_and_effect_ordinals_per_source() {
        let sources = independent_wal_sources(&[2, 1, 3]);
        // Exercise the worker's single catalog retry, but forbid per-source fallback.
        let (attempts, committed, poison) = crate::bgworker::retry_batch_for_test(&sources);
        assert!(matches!(attempts, 1 | 2));
        assert_eq!(committed, [sources.len()]);
        assert_eq!(poison, None);
        assert_eq!(Spi::get_one::<i64>(
            "SELECT count(*) FROM (VALUES ('0/100'::pg_lsn, 2), ('0/200', 1), ('0/300', 3))
                 AS expected(commit_lsn, n)
             JOIN synchro.sync_wal_transactions tx USING (commit_lsn)
             CROSS JOIN LATERAL generate_series(0, expected.n - 1) AS ordinal(i)
             JOIN synchro.sync_changelog effect
               ON effect.commit_lsn = tx.commit_lsn AND effect.event_ordinal = ordinal.i
             JOIN synchro.sync_write_fences fence
               ON fence.commit_lsn = tx.commit_lsn AND fence.event_ordinal = ordinal.i
             WHERE tx.event_count = expected.n AND tx.effect_count = expected.n
               AND effect.record_id = fence.new_record_id AND effect.row_version = fence.row_version
               AND effect.effect_ordinal = 0 AND fence.dml_ordinal = ordinal.i + 1"
        ).unwrap(), Some(6));
    }

    #[pg_test]
    fn wal_batch_rejects_fence_bound_to_another_source_xid() {
        let mut sources = independent_wal_sources(&[1, 1, 1]);
        sources[1].xid = sources[0].xid;
        let (attempts, committed, poison) = crate::bgworker::retry_batch_for_test(&sources);
        assert_eq!(attempts, 1);
        assert_eq!(committed, [1]);
        assert_eq!(poison, Some(0x200));
        assert_eq!(Spi::get_one::<bool>(
            "SELECT processed_end_lsn = '0/101' AND acknowledged_end_lsn IS NULL
                 AND (SELECT count(*) FROM synchro.sync_wal_transactions) = 1
                 AND (SELECT count(*) FROM synchro.sync_changelog) = 1
             FROM synchro.sync_wal_progress"
        ).unwrap(), Some(true));
    }

    #[pg_test]
    fn wal_batch_preserves_source_identities_and_coalesces_scopes() {
        let sources = independent_wal_sources(&[1; 12]);
        let (result, queries) = query_counts::measure(0, || {
            crate::bgworker::materialize_batch_for_test(&sources)
        });
        let payloads = result.expect("materialize independent source transactions");
        assert!(queries > 0 && queries <= 45 + 2 * sources.len(), "batch used {queries} queries");
        assert_eq!(payloads.len(), 1);
        let payload: Value = serde_json::from_str(&payloads[0]).unwrap();
        let secret = Spi::get_one::<String>("SELECT cursor_secret FROM synchro.sync_runtime_state").unwrap().unwrap();
        assert_eq!(payload, json!({"v":1,"keys":[crate::wakeup::compute_routing_key(&secret, "user:u1")]}));
        let matched = Spi::get_one::<i64>(
            "SELECT count(*) FROM synchro.sync_wal_transactions tx
             JOIN synchro.sync_wal_events event USING (stream_generation, commit_lsn)
             JOIN synchro.sync_write_fences fence USING (stream_generation, commit_lsn, event_ordinal, fence_id)
             JOIN synchro.sync_captured_projections history USING (stream_generation, commit_lsn, event_ordinal)
             JOIN synchro.sync_changelog effect USING (stream_generation, commit_lsn, event_ordinal, record_id)
             JOIN synchro.sync_captured_rows current_row ON current_row.source_commit_lsn = tx.commit_lsn
               AND current_row.record_id = history.record_id
             JOIN synchro.sync_bucket_edges edge ON edge.record_id = history.record_id
             WHERE tx.event_count = 1 AND tx.effect_count = 1 AND tx.replay_count = 0
               AND tx.source_xid::text = fence.transaction_xid::text
               AND tx.end_lsn = tx.commit_lsn + 1 AND fence.coverage = 'materialized'
               AND fence.new_record_id = history.record_id AND fence.row_version = effect.row_version
               AND history.checksum = current_row.checksum AND history.checksum = edge.checksum
               AND event.event_ordinal = 0 AND effect.effect_ordinal = 0 AND effect.bucket_id = 'user:u1'"
        ).unwrap();
        assert_eq!(matched, Some(12));
        assert_eq!(Spi::get_one::<bool>(
            "SELECT processed_end_lsn = '0/C01' AND materialized_commit_lsn = '0/C00'
                AND materialized_end_lsn = '0/C01' AND acknowledged_end_lsn IS NULL
             FROM synchro.sync_wal_progress").unwrap(), Some(true));
        assert!(crate::bgworker::materialize_batch_for_test(&sources).is_err());
        Spi::connect_mut(|client| {
            for source in &sources {
                crate::bgworker::materialize_transaction_for_test(client, source).unwrap();
            }
        });
        assert_eq!(Spi::get_one::<i64>("SELECT count(*) FROM synchro.sync_wal_transactions WHERE replay_count = 1").unwrap(), Some(12));
    }

    #[pg_test]
    fn wal_batch_rollback_retries_exact_poison_prefix() {
        let mut sources = independent_wal_sources(&[1; 5]);
        // Fail during projection conversion, after ledger, event and fence writes.
        sources[2].events[0].after.as_mut().unwrap().remove("amount");
        let (attempts, committed, poison) = crate::bgworker::retry_batch_for_test(&sources);
        assert_eq!(attempts, 1);
        assert_eq!(committed, [1, 2]);
        assert_eq!(poison, Some(0x300));
        assert_eq!(Spi::get_one::<bool>(
            "SELECT processed_end_lsn = '0/201' AND acknowledged_end_lsn IS NULL
                 AND (SELECT count(*) FROM synchro.sync_wal_transactions) = 2
                 AND (SELECT count(*) FROM synchro.sync_wal_events) = 2
                 AND (SELECT count(*) FROM synchro.sync_captured_rows) = 2
                 AND (SELECT count(*) FROM synchro.sync_changelog) = 2
                 AND (SELECT count(*) FROM synchro.sync_write_fences WHERE coverage = 'materialized') = 2
             FROM synchro.sync_wal_progress").unwrap(), Some(true));
    }

    #[pg_test]
    fn wal_materialization_query_count_is_bounded() {
        setup_test_tables();
        let registration = Spi::connect(|client| {
            crate::registry::load_registry_from_client(client).map(|registry| {
                registry
                    .into_iter()
                    .find(|registration| registration.table_name == "test_orders")
                    .expect("orders WAL counting registration")
            })
        })
        .expect("load orders WAL counting registration");
        bind_test_wal_progress();
        let mut measurements = HashMap::new();
        for (start, count, commit_lsn) in [(1, 10, 0x100u64), (100, 100, 0x200), (1_000, 501, 0x300)] {
            let transaction = wal_counting_transaction(&registration, commit_lsn, start, count);
            let (result, queries) = query_counts::measure(0, || {
                Spi::connect_mut(|client| {
                    crate::bgworker::materialize_transaction_for_test(client, &transaction)
                })
            });
            result.expect("materialize WAL counting transaction");
            assert!(queries > 0, "WAL query measurement observed no work");
            let durable: pgrx::JsonB = Spi::get_one_with_args(
                "SELECT jsonb_build_object(
                     'events', (SELECT count(*) FROM synchro.sync_wal_events WHERE commit_lsn = $1::pg_lsn),
                     'projections', (SELECT count(*) FROM synchro.sync_captured_projections WHERE commit_lsn = $1::pg_lsn),
                     'rows', (SELECT count(*) FROM synchro.sync_captured_rows WHERE source_commit_lsn = $1::pg_lsn),
                     'effects', (SELECT count(*) FROM synchro.sync_changelog WHERE commit_lsn = $1::pg_lsn)
                 )",
                &[crate::stream_position::format_lsn(commit_lsn).as_str().into()],
            )
            .expect("read measured WAL results")
            .expect("measured WAL results");
            assert_eq!(
                durable.0,
                json!({"events": count, "projections": count, "rows": count, "effects": count}),
            );
            measurements.insert(count, queries);
        }
        let below_boundary = measurements[&10];
        // Reusing the validated catalog removes the duplicate 17-query load.
        assert!(
            below_boundary <= 42,
            "WAL materialization used {below_boundary} queries, exceeding the one-page limit of 42"
        );
        assert_eq!(measurements[&100], below_boundary);
        // Two input pages must use at most twice the work of one complete page.
        assert!(
            measurements[&501] > below_boundary
                && measurements[&501] <= 2 * below_boundary,
            "WAL materialization query count grew beyond its JSONB batch boundary: {measurements:?}"
        );
    }

    // A SQL entry point lets a PL/pgSQL exception block roll back a failed
    // materialization, as the worker transaction does.
    #[pg_extern]
    fn materialize_test_orders_inserts(start: i32, count: i32, commit_lsn: i64) {
        let registration = Spi::connect(|client| {
            crate::registry::load_registry_from_client(client).map(|registry| {
                registry
                    .into_iter()
                    .find(|registration| registration.table_name == "test_orders")
                    .expect("orders registration")
            })
        })
        .expect("load orders registration");
        let transaction = wal_counting_transaction(
            &registration,
            u64::try_from(commit_lsn).expect("test commit LSN"),
            u32::try_from(start).expect("test order start"),
            u32::try_from(count).expect("test order count"),
        );
        Spi::connect_mut(|client| {
            crate::bgworker::materialize_transaction_for_test(client, &transaction)
        })
        .unwrap_or_else(|class| pgrx::error!("{class}"));
    }

    #[pg_test]
    fn wal_self_impact_overflow_fails_the_whole_transaction() {
        setup_test_tables();
        bind_test_wal_progress();
        let (table_id, user_field_id): (String, String) = Spi::connect(|client| {
            let registry = crate::registry::load_registry_from_client(client)?;
            let orders = registry
                .iter()
                .find(|registration| registration.table_name == "test_orders")
                .expect("orders registration");
            let user_field = orders
                .fields
                .iter()
                .find(|field| field.physical_column == "user_id")
                .expect("orders user field");
            Ok::<_, pgrx::spi::Error>((orders.table_id.clone(), user_field.field_id.clone()))
        })
        .expect("load orders self-impact identity");
        // Every live order of the changed user is a sibling. The bound admits two.
        Spi::run(&format!(
            "CREATE FUNCTION tests.orders_same_user_impact(p_old_row jsonb, p_new_row jsonb)
             RETURNS SETOF synchro.synchro_row_ref
             LANGUAGE sql STABLE SECURITY INVOKER
             SET search_path = pg_catalog, synchro
             BEGIN ATOMIC
                 SELECT ROW('{table_id}'::uuid, 'string', pg_catalog.to_jsonb(peer.record_id))::synchro.synchro_row_ref
                 FROM synchro_projection.test_orders AS peer
                 WHERE NOT peer.deleted
                   AND peer.user_id #>> '{{}}' IN (p_old_row ->> '{user_field_id}', p_new_row ->> '{user_field_id}');
             END;
             REVOKE ALL ON FUNCTION tests.orders_same_user_impact(jsonb, jsonb) FROM PUBLIC;
             GRANT USAGE ON SCHEMA tests TO synchro_owner, synchro_worker;
             GRANT EXECUTE ON FUNCTION tests.orders_same_user_impact(jsonb, jsonb)
                 TO synchro_owner, synchro_worker;
             SELECT synchro.synchro_register_membership_dependency(
                 'test_orders', 'test_orders', 'tests.orders_same_user_impact',
                 ARRAY['{user_field_id}']::text[], 2
             )"
        ))
        .expect("declare orders self-impact");
        activate_pending_registry_for_test();

        Spi::run("SELECT tests.materialize_test_orders_inserts(1, 2, 256)")
            .expect("two sibling orders stay within the impact bound");
        let durable_state = || {
            Spi::get_one::<pgrx::JsonB>(
                "SELECT jsonb_build_object(
                     'orders', (SELECT count(*) FROM test_orders),
                     'transactions', (SELECT count(*) FROM synchro.sync_wal_transactions),
                     'events', (SELECT count(*) FROM synchro.sync_wal_events),
                     'projections', (SELECT count(*) FROM synchro.sync_captured_projections),
                     'rows', (SELECT count(*) FROM synchro.sync_captured_rows),
                     'effects', (SELECT count(*) FROM synchro.sync_changelog),
                     'edges', (SELECT count(*) FROM synchro.sync_bucket_edges),
                     'materialized', (
                         SELECT materialized_commit_lsn::text
                         FROM synchro.sync_wal_progress
                         WHERE singleton
                     )
                 )",
            )
            .expect("read self-impact durable state")
            .expect("self-impact durable state")
            .0
        };
        let before = durable_state();
        assert_eq!(before["orders"], json!(2), "{before}");
        assert_eq!(before["materialized"], json!("0/100"), "{before}");

        // A third sibling makes the impact result exceed its bound.
        Spi::run(
            "DO $test$
             BEGIN
                 PERFORM tests.materialize_test_orders_inserts(3, 1, 512);
                 RAISE EXCEPTION 'self-impact overflow was materialized';
             EXCEPTION WHEN OTHERS THEN
                 IF SQLERRM <> 'scope_evaluation_failed' THEN
                     RAISE;
                 END IF;
             END
             $test$",
        )
        .expect("self-impact overflow must fail the whole transaction");
        assert_eq!(durable_state(), before);
    }

    fn registry_activation_message(generation: i64, event_boundary: u64) -> WalLogicalMessage {
        WalLogicalMessage {
            prefix: "synchro_registry".to_string(),
            content: format!(r#"{{"generation":{generation},"action":"activate"}}"#).into_bytes(),
            message_lsn: 0,
            event_boundary,
        }
    }

    fn register_orders_with_added_column(column: &str) -> i64 {
        Spi::run(&format!("ALTER TABLE test_orders ADD COLUMN {column} TEXT")).unwrap();
        Spi::run(
            "SELECT tests.register_test_table(
                 'test_orders',
                 $$SELECT 'user:' || (user_id #>> '{}') FROM synchro_projection.test_orders WHERE record_id = p_key::text$$,
                 'single_scope', 'id', 'updated_at', 'deleted_at', 'enabled',
                 ARRAY['internal_notes']
             )",
        )
        .unwrap();
        Spi::get_one(
            "SELECT generation FROM sync_registry_generations
             WHERE state = 'pending' AND validated
             ORDER BY generation DESC LIMIT 1",
        )
        .unwrap()
        .expect("pending orders generation")
    }

    fn generation_state(generation: i64) -> String {
        Spi::get_one_with_args(
            "SELECT state FROM sync_registry_generations WHERE generation = $1",
            &[generation.into()],
        )
        .unwrap()
        .expect("registry generation state")
    }

    /// Build a registration transaction whose activation precedes one insert
    /// that writes the added column. It writes the source row and its fence in
    /// the current transaction.
    fn activation_cutover_transaction(generation: i64, column: &str) -> WalTransaction {
        let registration = Spi::connect(|client| {
            crate::registry::load_registry_generation_from_client(client, generation).map(
                |registry| {
                    registry
                        .into_iter()
                        .find(|registration| registration.table_name == "test_orders")
                        .expect("target orders registration")
                },
            )
        })
        .expect("load target orders registration");
        let xid: String = Spi::get_one("SELECT pg_current_xact_id()::text")
            .unwrap()
            .expect("cutover transaction xid");
        let record_id = "d6000000-0000-4000-8000-000000000001";
        let fence_id = "d6000000-0000-4000-8000-000000000002";
        let row_version = "d6000000-0000-4000-8000-000000000003";
        Spi::run_with_args(
            &format!(
                "INSERT INTO test_orders (id, user_id, title, {column})
                 VALUES ($1::uuid, 'u1', 'WAL query count', 'written after registration')"
            ),
            &[record_id.into()],
        )
        .unwrap();
        Spi::run_with_args(
            "INSERT INTO synchro.sync_write_fences (
                 fence_id, transaction_xid, dml_ordinal, relation_id,
                 registration_kind, table_id,
                 physical_schema, physical_relation, physical_relation_oid,
                 operation, old_record_id, new_record_id, row_version
             ) VALUES (
                 $1::uuid, pg_current_xact_id(), 1, $2::uuid,
                 'synced', $3::uuid, $4, $5, $6::oid,
                 'insert', NULL, $7, $8::uuid
             )",
            &[
                fence_id.into(),
                registration.relation_id.as_str().into(),
                registration.table_id.as_str().into(),
                registration.physical_schema.as_str().into(),
                registration.physical_relation.as_str().into(),
                i64::from(registration.physical_relation_oid).into(),
                record_id.into(),
                row_version.into(),
            ],
        )
        .unwrap();
        let after: TupleImage = registration
            .fields
            .iter()
            .map(|field| {
                let value = match field.physical_column.as_str() {
                    "id" => TupleValue::Text(record_id.as_bytes().to_vec()),
                    "user_id" => TupleValue::Text(b"u1".to_vec()),
                    "title" => TupleValue::Text(b"WAL query count".to_vec()),
                    "amount" => TupleValue::Text(b"0".to_vec()),
                    "created_at" | "updated_at" => {
                        TupleValue::Text(b"2000-01-01 00:00:00+00".to_vec())
                    }
                    "deleted_at" => TupleValue::Null,
                    added if added == column => {
                        TupleValue::Text(b"written after registration".to_vec())
                    }
                    column => panic!("unexpected test_orders synced column {column}"),
                };
                (field.physical_column.clone(), value)
            })
            .collect();
        WalTransaction {
            xid: xid.parse().expect("parse cutover transaction xid"),
            final_lsn: 0x700,
            commit_lsn: 0x700,
            end_lsn: 0x701,
            commit_timestamp: 0,
            events: vec![WalEvent {
                operation: ChangeOperation::Insert,
                relation: RelationKey::new(
                    registration.physical_schema.clone(),
                    registration.physical_relation.clone(),
                    registration.physical_relation_oid,
                ),
                event_ordinal: 0,
                before: None,
                after: Some(after),
            }],
            truncates: Vec::new(),
            messages: vec![
                registry_activation_message(generation, 0),
                WalLogicalMessage {
                    prefix: "synchro_fence".to_string(),
                    content: serde_json::to_vec(&json!({
                        "fence_id": fence_id,
                        "dml_ordinal": 1,
                        "registration_kind": "synced",
                        "relation_id": registration.relation_id,
                        "table_id": registration.table_id,
                        "physical_schema": registration.physical_schema,
                        "physical_relation": registration.physical_relation,
                        "physical_relation_oid": registration.physical_relation_oid,
                        "operation": "insert",
                        "old_record_id": serde_json::Value::Null,
                        "new_record_id": record_id,
                        "old_capture_key": serde_json::Value::Null,
                        "new_capture_key": serde_json::Value::Null,
                        "row_version": row_version,
                    }))
                    .unwrap(),
                    message_lsn: 0,
                    event_boundary: 1,
                },
            ],
        }
    }

    #[pg_test]
    fn wal_activation_applies_to_later_rows_of_its_transaction() {
        setup_test_tables();
        bind_test_wal_progress();
        let generation = register_orders_with_added_column("cutover_note");
        let record_id = "d6000000-0000-4000-8000-000000000001";
        let transaction = activation_cutover_transaction(generation, "cutover_note");

        Spi::connect_mut(|client| {
            crate::bgworker::materialize_transaction_for_test(client, &transaction)
        })
        .expect("materialize registration transaction with a later row");

        let captured: pgrx::JsonB = Spi::get_one_with_args(
            "SELECT jsonb_build_object(
                 'generation', captured.registry_generation,
                 'value', captured.row_data -> field.field_id::text
             )
             FROM synchro.sync_captured_rows captured
             JOIN synchro.sync_registry_fields field
               ON field.registry_generation = $2
              AND field.relation_id = captured.relation_id
              AND field.physical_column = 'cutover_note'
             WHERE captured.record_id = $1",
            &[record_id.into(), generation.into()],
        )
        .unwrap()
        .expect("captured row after the registry cutover");
        assert_eq!(generation_state(generation), "active");
        assert_eq!(
            captured.0,
            json!({"generation": generation, "value": "written after registration"})
        );
    }

    #[pg_test]
    fn wal_replay_fingerprint_binds_the_activation_boundary() {
        setup_test_tables();
        bind_test_wal_progress();
        let generation = register_orders_with_added_column("replay_note");
        let transaction = activation_cutover_transaction(generation, "replay_note");
        let replay = |transaction: &WalTransaction| {
            Spi::connect_mut(|client| {
                crate::bgworker::materialize_transaction_for_test(client, transaction)
            })
        };
        let replay_count = || -> i64 {
            Spi::get_one("SELECT replay_count FROM synchro.sync_wal_transactions WHERE commit_lsn = '0/700'")
                .unwrap()
                .expect("recorded transaction")
        };
        let mut moved_activation = transaction.clone();
        moved_activation.messages[0].event_boundary = 1;
        let mut changed_fence = transaction.clone();
        changed_fence.messages[1].message_lsn = 1;

        replay(&transaction).expect("materialize the registration transaction");
        assert_eq!(replay(&transaction), Ok(()));
        assert_eq!(replay(&moved_activation), Err("validation_failed".to_string()));
        assert_eq!(replay_count(), 1);

        // A record from an earlier release keeps format 1. That release applied
        // one generation to every row event, so its fingerprint omits the boundary.
        Spi::run_with_args(
            "UPDATE synchro.sync_wal_transactions
             SET content_hash = $1, content_hash_format = 1
             WHERE commit_lsn = '0/700'",
            &[crate::bgworker::legacy_transaction_content_hash_for_test(&transaction).into()],
        )
        .unwrap();
        assert_eq!(replay(&moved_activation), Ok(()));
        assert_eq!(replay(&changed_fence), Err("validation_failed".to_string()));
        assert_eq!(replay_count(), 2);

        // A current record never accepts the format 1 fingerprint.
        Spi::run("UPDATE synchro.sync_wal_transactions SET content_hash_format = 2 WHERE commit_lsn = '0/700'")
            .unwrap();
        assert_eq!(replay(&transaction), Err("validation_failed".to_string()));
        assert_eq!(replay_count(), 2);
    }

    #[pg_test]
    fn wal_ignores_only_a_repeated_activation_of_the_active_chain() {
        setup_test_tables();
        bind_test_wal_progress();
        let marker_only = |generation: i64, commit_lsn: u64| WalTransaction {
            xid: 1,
            final_lsn: commit_lsn,
            commit_lsn,
            end_lsn: commit_lsn + 1,
            commit_timestamp: 0,
            events: Vec::new(),
            truncates: Vec::new(),
            messages: vec![registry_activation_message(generation, 0)],
        };
        let materialize = |transaction: &WalTransaction| {
            Spi::connect_mut(|client| {
                crate::bgworker::materialize_transaction_for_test(client, transaction)
            })
        };
        let progress = || -> Option<i64> {
            Spi::get_one("SELECT registry_generation FROM synchro.sync_wal_progress WHERE singleton")
                .unwrap()
        };
        let first = register_orders_with_added_column("repeat_first");
        assert_eq!(materialize(&marker_only(first, 0xa00)), Ok(()));
        let second = register_orders_with_added_column("repeat_second");
        assert_eq!(materialize(&marker_only(second, 0xb00)), Ok(()));

        // The binding replay repeats activations that the slot already applied.
        assert_eq!(materialize(&marker_only(second, 0xc00)), Ok(()));
        assert_eq!(materialize(&marker_only(first, 0xd00)), Ok(()));
        assert_eq!(generation_state(first), "superseded");
        assert_eq!(generation_state(second), "active");
        assert_eq!(progress(), Some(second));

        // A generation that committed before the slot started waits for the
        // replay. Its decoded child activates it first.
        let queued = register_orders_with_added_column("repeat_queued");
        let queued_requests: Option<i64> = Spi::get_one_with_args(
            "SELECT count(*) FROM synchro.sync_registry_activation_requests WHERE registry_generation = $1",
            &[queued.into()],
        )
        .unwrap();
        assert_eq!(queued_requests, Some(1), "the unbound test runtime queues each registration");
        let child = register_orders_with_added_column("repeat_child");
        assert_eq!(materialize(&marker_only(child, 0xd80)), Ok(()));
        let chain: pgrx::JsonB = Spi::get_one_with_args(
            "SELECT jsonb_agg(jsonb_build_array(generation, state, parent_generation, activation_commit_lsn::text)
                              ORDER BY generation)
             FROM sync_registry_generations WHERE generation IN ($1, $2)",
            &[queued.into(), child.into()],
        )
        .unwrap()
        .expect("queued chain state");
        assert_eq!(
            chain.0,
            json!([[queued, "superseded", second, "0/D80"], [child, "active", queued, "0/D80"]])
        );
        assert_eq!(progress(), Some(child));
        assert_eq!(materialize(&marker_only(queued, 0xd90)), Ok(()));
        assert_eq!(materialize(&marker_only(child, 0xda0)), Ok(()));
        assert_eq!(generation_state(queued), "superseded");
        assert_eq!(generation_state(child), "active");
        assert_eq!(progress(), Some(child));

        // A pending ancestor without a queued request is not activated early.
        let third = register_orders_with_added_column("repeat_third");
        Spi::run_with_args(
            "DELETE FROM synchro.sync_registry_activation_requests WHERE registry_generation = $1",
            &[third.into()],
        )
        .unwrap();
        let fourth = register_orders_with_added_column("repeat_fourth");
        let parent: Option<i64> = Spi::get_one_with_args(
            "SELECT parent_generation FROM sync_registry_generations WHERE generation = $1",
            &[fourth.into()],
        )
        .unwrap();
        assert_eq!(parent, Some(third));
        assert_eq!(
            materialize(&marker_only(fourth, 0xe00)),
            Err("validation_failed".to_string())
        );
        assert_eq!(generation_state(third), "pending");
        assert_eq!(generation_state(fourth), "pending");
        assert_eq!(progress(), Some(child));
    }

    #[pg_test]
    fn wal_defers_activation_with_unknown_source_requirement() {
        setup_test_tables();
        bind_test_wal_progress();
        let active: i64 = Spi::get_one(
            "SELECT generation FROM sync_registry_generations WHERE state = 'active'",
        )
        .unwrap()
        .expect("active generation");
        let generation = register_orders_with_added_column("deferred_note");
        Spi::run_with_args(
            "UPDATE sync_registry_generations SET source_requirement = NULL WHERE generation = $1",
            &[generation.into()],
        )
        .unwrap();
        let marker_only = |commit_lsn: u64| WalTransaction {
            xid: 1,
            final_lsn: commit_lsn,
            commit_lsn,
            end_lsn: commit_lsn + 1,
            commit_timestamp: 0,
            events: Vec::new(),
            truncates: Vec::new(),
            messages: vec![registry_activation_message(generation, 0)],
        };

        Spi::connect_mut(|client| {
            crate::bgworker::materialize_transaction_for_test(client, &marker_only(0x800))
        })
        .expect("materialize deferred legacy activation");
        let progress: Option<i64> =
            Spi::get_one("SELECT registry_generation FROM synchro.sync_wal_progress WHERE singleton")
                .unwrap();
        assert_eq!(generation_state(generation), "pending");
        assert_eq!(generation_state(active), "active");
        assert_eq!(progress, Some(active));

        Spi::run_with_args(
            "UPDATE sync_registry_generations SET source_requirement = 0 WHERE generation = $1",
            &[generation.into()],
        )
        .unwrap();
        Spi::connect_mut(|client| {
            crate::bgworker::materialize_transaction_for_test(client, &marker_only(0x900))
        })
        .expect("materialize direct activation");
        assert_eq!(generation_state(generation), "active");
    }
