fn filtered_fixture() {
    Spi::run("CREATE TABLE public.filtered_items (
        id uuid PRIMARY KEY, owner_id text, title text NOT NULL DEFAULT '',
        enabled boolean, priority integer, deleted_at timestamptz);
        ALTER TABLE public.filtered_items REPLICA IDENTITY FULL;
        ALTER TABLE public.filtered_items ENABLE ROW LEVEL SECURITY;
        CREATE POLICY owner_all ON public.filtered_items TO synchro_owner USING (true) WITH CHECK (true);
        GRANT SELECT, INSERT, UPDATE ON public.filtered_items TO synchro_owner;
        SELECT synchro.synchro_prepare_projection_view(
            'public.filtered_items','filtered_items',ARRAY['owner_id']);
        CREATE FUNCTION tests.filtered_owner(p_key uuid) RETURNS SETOF text
        LANGUAGE SQL STABLE SECURITY INVOKER SET search_path = pg_catalog, synchro
        BEGIN ATOMIC SELECT 'user:' || (owner_id #>> '{}') FROM synchro_projection.filtered_items
        WHERE record_id = p_key::text; END;
        REVOKE EXECUTE ON FUNCTION tests.filtered_owner(uuid) FROM PUBLIC;
        GRANT EXECUTE ON FUNCTION tests.filtered_owner(uuid) TO synchro_owner, synchro_worker").unwrap();
}

fn register_filtered_sql(filter: &str) -> String {
    format!(
        "SELECT synchro.synchro_register_table('public.filtered_items','tests.filtered_owner',
        'single_scope',p_capture_filter => {filter})"
    )
}

fn setup_filtered_items() {
    filtered_fixture();
    Spi::run(&register_filtered_sql(
        r#"'{"column":"owner_id","op":"is_not_null"}'::jsonb"#,
    ))
    .unwrap();
    activate_pending_registry_for_test();
}

#[pg_test]
fn filtered_capture_transitions() {
    setup_filtered_items();
    Spi::run(
        "INSERT INTO filtered_items(id) SELECT gen_random_uuid() FROM generate_series(1,1000);
              UPDATE filtered_items SET title='excluded';
              DELETE FROM filtered_items",
    )
    .unwrap();
    for table in [
        "sync_write_fences",
        "sync_row_versions",
        "sync_filter_exits",
        "sync_captured_rows",
    ] {
        assert_eq!(
            Spi::get_one::<i64>(&format!("SELECT count(*) FROM synchro.{table}")).unwrap(),
            Some(0)
        );
    }
    Spi::run(&format!(
        "INSERT INTO filtered_items(id,owner_id) VALUES ('{A1}','alice');
        UPDATE filtered_items SET title='included';
        UPDATE filtered_items SET owner_id=NULL"
    ))
    .unwrap();
    assert_eq!(
        synced_fence_operations("filtered_items", A1).as_deref(),
        Some("insert,update,delete")
    );
    assert_eq!(
        Spi::get_one::<bool>("SELECT is_current FROM synchro.sync_filter_exits").unwrap(),
        Some(true)
    );
    assert_eq!(
        Spi::get_one::<i64>("SELECT count(*) FROM synchro.sync_row_versions").unwrap(),
        Some(0)
    );
    Spi::run(
        "UPDATE filtered_items SET owner_id='alice';
        UPDATE filtered_items SET owner_id=NULL;
        UPDATE filtered_items SET owner_id='bob';
        DELETE FROM filtered_items",
    )
    .unwrap();
    assert_eq!(
        synced_fence_operations("filtered_items", A1).as_deref(),
        Some("insert,update,delete,insert,delete,insert,delete")
    );
    assert_eq!(
        Spi::get_one::<i64>("SELECT count(*) FROM synchro.sync_filter_exits WHERE NOT is_current")
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        Spi::get_one::<bool>("SELECT deleted FROM synchro.sync_row_versions").unwrap(),
        Some(true)
    );
    assert_eq!(
        capture_fence_sqlstate(&[&format!(
            "INSERT INTO filtered_items(id,owner_id) VALUES ('{A1}','bob')"
        )]),
        "23514"
    );
}

#[pg_test]
fn filtered_capture_typed_predicate_and_unknown() {
    filtered_fixture();
    let sql = register_filtered_sql(
        r#"$json$ {"op":"all","predicates":[
        {"column":"enabled","op":"eq","value":true},
        {"column":"priority","op":"neq","value":-2},
        {"column":"owner_id","op":"is_not_null"},
        {"column":"owner_id","op":"neq","value":"a' OR true); DROP TABLE filtered_items; /*"},
        {"op":"any","predicates":[{"column":"priority","op":"is_null"},
            {"column":"id","op":"eq","value":"F1810000-0000-4000-8000-000000000001"}]}
    ]}$json$::jsonb"#,
    );
    Spi::run(&sql).unwrap();
    Spi::run(&sql).unwrap();
    Spi::run(&format!(
        "INSERT INTO filtered_items(id,owner_id,enabled,priority)
        VALUES ('{A1}','alice',NULL,1),('{A2}','alice',true,1);
        UPDATE filtered_items SET enabled=true;
        UPDATE filtered_items SET priority=NULL;
        UPDATE filtered_items SET enabled=false"
    ))
    .unwrap();
    assert_eq!(
        synced_fence_operations("filtered_items", A1).as_deref(),
        Some("insert,delete")
    );
    assert_eq!(synced_fence_operations("filtered_items", A2), None);
    assert_ne!(
        capture_fence_sqlstate(&[&register_filtered_sql(
            r#"'{"column":"enabled","op":"is_null"}'::jsonb"#
        )]),
        "00000"
    );
    assert_ne!(capture_fence_sqlstate(&["SELECT synchro.synchro_register_table('public.filtered_items','tests.filtered_owner','single_scope')"]),"00000");
}

#[pg_test]
fn filtered_capture_null_tests_accept_builtins_with_type_modifiers() {
    filtered_fixture();
    Spi::run(
        "ALTER TABLE filtered_items ADD COLUMN archived_at timestamptz,
            ADD COLUMN code varchar(32), ADD COLUMN price numeric(10,2)",
    )
    .unwrap();
    for filter in [
        r#"'{"column":"archived_at","op":"eq","value":"2026-12-28"}'"#,
        r#"'{"column":"code","op":"neq","value":"X"}'"#,
        r#"'{"column":"price","op":"eq","value":1}'"#,
    ] {
        assert_ne!(
            capture_fence_sqlstate(&[&register_filtered_sql(filter)]),
            "00000"
        );
    }
    Spi::run(&register_filtered_sql(
        r#"'{"op":"all","predicates":[
            {"column":"archived_at","op":"is_null"},
            {"column":"code","op":"is_not_null"},
            {"column":"price","op":"is_null"}
        ]}'::jsonb"#,
    ))
    .unwrap();
    Spi::run(&format!(
        "INSERT INTO filtered_items(id,owner_id) VALUES ('{A1}','alice');
         UPDATE filtered_items SET code='X';
         UPDATE filtered_items SET archived_at=now();
         UPDATE filtered_items SET archived_at=NULL;
         UPDATE filtered_items SET price=1.25"
    ))
    .unwrap();
    assert_eq!(
        synced_fence_operations("filtered_items", A1).as_deref(),
        Some("insert,delete,insert,delete")
    );
}

#[pg_test]
fn filtered_capture_excluded_enum_cannot_be_a_filter_column() {
    filtered_fixture();
    Spi::run(
        "CREATE TYPE public.review_state AS ENUM ('draft','ready');
         ALTER TABLE filtered_items ADD COLUMN review public.review_state DEFAULT 'draft'",
    )
    .unwrap();
    let register = |column: &str| {
        format!(
            r#"SELECT synchro.synchro_register_table('public.filtered_items','tests.filtered_owner',
                'single_scope', p_exclude_columns => ARRAY['review'],
                p_capture_filter => '{{"column":"{column}","op":"is_not_null"}}'::jsonb)"#
        )
    };
    assert_ne!(capture_fence_sqlstate(&[&register("review")]), "00000");
    Spi::run(&register("owner_id")).unwrap();
    Spi::run(&format!(
        "INSERT INTO filtered_items(id,owner_id) VALUES ('{A1}','alice');
         UPDATE filtered_items SET review='ready', title='published';
         UPDATE filtered_items SET owner_id=NULL"
    ))
    .unwrap();
    assert_eq!(
        synced_fence_operations("filtered_items", A1).as_deref(),
        Some("insert,update,delete")
    );
}

#[pg_test]
fn filtered_capture_rejects_invalid_data_and_identity() {
    filtered_fixture();
    for value in ["NULL::jsonb","'null'::jsonb","'[]'::jsonb","'true'::jsonb",
        r#"'{"op":"all","predicates":[]}'"#, r#"'{"op":"any","predicates":[null]}'"#,
        r#"'{"op":"eq","column":"enabled","value":null}'"#,
        r#"'{"op":"eq","column":"enabled","value":"true"}'"#,
        r#"'{"op":"eq","column":"priority","value":2147483648}'"#,
        r#"'{"op":"eq","column":"priority","value":1.1}'"#,
        r#"'{"op":"eq","column":"id","value":"oops"}'"#,
        r#"'{"op":"neq","column":"owner_id","value":5}'"#,
        r#"'{"op":"is_null","column":"deleted_at"}'"#,
        r#"'{"op":"is_null","column":"tableoid"}'"#,
        r#"'{"op":"is_null","column":"owner_id","value":true}'"#,
        r#"'{"op":"is_null","column":"owner_id","sql":"true"}'"#,
        r#"'{"op":"is_null","column":"owner_id) OR TRUE"}'"#,
        r#"'{"op":"raw","sql":"true"}'"#,
        r#"'{"op":"all","predicates":[{"op":"all","predicates":[{"op":"all","predicates":[{"op":"all","predicates":[{"column":"id","op":"is_null"}]}]}]}]}'"#,
        "jsonb_build_object('column','owner_id','op','eq','value',repeat('a',4096))",
        "(SELECT jsonb_build_object('op','any','predicates',jsonb_agg(jsonb_build_object('column','id','op','is_null'))) FROM generate_series(1,17))"
    ] {
        assert_ne!(capture_fence_sqlstate(&[&register_filtered_sql(value)]),"00000","{value}");
    }
    Spi::run("ALTER TABLE filtered_items REPLICA IDENTITY DEFAULT").unwrap();
    assert_ne!(
        capture_fence_sqlstate(&[&register_filtered_sql(
            r#"'{"column":"enabled","op":"is_null"}'"#
        )]),
        "00000"
    );
    Spi::run(&register_filtered_sql(
        r#"'{"column":"id","op":"is_not_null"}'"#,
    ))
    .unwrap();
    Spi::run(&format!("INSERT INTO filtered_items(id) VALUES ('{A1}')")).unwrap();
    assert_eq!(
        synced_fence_operations("filtered_items", A1).as_deref(),
        Some("insert")
    );
}

#[pg_test]
fn filtered_capture_guards_soft_delete_and_nested_gap() {
    setup_filtered_items();
    Spi::run(&format!(
        "INSERT INTO filtered_items(id,owner_id) VALUES ('{A1}','alice'),('{A2}',NULL)"
    ))
    .unwrap();
    for sql in [
        format!("UPDATE filtered_items SET owner_id=NULL,deleted_at=now() WHERE id='{A1}'"),
        format!("UPDATE filtered_items SET owner_id='alice',deleted_at=now() WHERE id='{A2}'"),
        format!("INSERT INTO filtered_items(id,owner_id,deleted_at) VALUES ('{A3}','alice',now())"),
        format!("UPDATE filtered_items SET id='{A3}' WHERE id='{A2}'"),
    ] {
        assert_eq!(capture_fence_sqlstate(&[&sql]), "23514");
    }
    // The truncate guard serializes with reset. WAL detects the truncate.
    assert_eq!(Spi::get_one::<bool>("SELECT tgtype=34 AND tgqual IS NULL AND tgenabled='O'
        FROM pg_trigger WHERE tgrelid='filtered_items'::regclass AND tgname='synchro_capture_truncate_guard'").unwrap(),Some(true));
    create_fence_row_trigger(
        "filtered_items",
        "early_nested",
        "AFTER",
        "UPDATE",
        "WHEN (NEW.title='start')",
        "UPDATE filtered_items SET title='gap' WHERE id=NEW.id;
         UPDATE filtered_items SET owner_id='bob' WHERE id=NEW.id;",
    );
    assert_eq!(
        capture_fence_sqlstate(&[&format!(
            "UPDATE filtered_items SET owner_id=NULL,title='start' WHERE id='{A1}'"
        )]),
        "27000"
    );
    Spi::run("UPDATE filtered_items SET deleted_at=now()").unwrap();
    assert_eq!(
        capture_fence_sqlstate(&["UPDATE filtered_items SET owner_id=NULL"]),
        "23514"
    );
    assert_eq!(
        capture_fence_sqlstate(&["UPDATE filtered_items SET owner_id='alice'"]),
        "23514"
    );
}

#[pg_test]
fn filtered_capture_reset_preserves_exits_and_live_reentry() {
    setup_filtered_items();
    Spi::run(&format!("INSERT INTO filtered_items(id,owner_id) VALUES ('{A1}','alice'),('{A2}','alice'),('{A3}',NULL);
        UPDATE filtered_items SET owner_id=NULL;
        UPDATE filtered_items SET owner_id='bob' WHERE id='{A2}'")).unwrap();
    configure_reset_test_slot("synchro_reset_old");
    let id = reset_id(&prepare_reset_for_test("synchro_reset_candidate"));
    lock_and_stage_reset(&id, "synchro_reset_candidate");
    assert_eq!(
        Spi::get_one::<String>("SELECT record_id FROM synchro.sync_stream_reset_captured_rows")
            .unwrap()
            .as_deref(),
        Some(A2)
    );
    Spi::connect_mut(|client| crate::stream_reset::activate_stream_reset_for_test(client, &id))
        .unwrap();
    assert_eq!(
        Spi::get_one::<String>("SELECT record_id FROM synchro.sync_row_versions")
            .unwrap()
            .as_deref(),
        Some(A2)
    );
    assert_eq!(
        Spi::get_one::<String>("SELECT record_id FROM synchro.sync_filter_exits WHERE is_current")
            .unwrap()
            .as_deref(),
        Some(A1)
    );
    assert_eq!(
        Spi::get_one::<i64>(
            "SELECT count(*) FROM synchro.sync_write_fences WHERE coverage='reset_baseline'"
        )
        .unwrap(),
        Some(5)
    );
}

#[pg_test]
fn filtered_capture_push_masks_outside_and_rolls_back() {
    setup_filtered_items();
    let user = "alice";
    let client = "c1";
    register_client(user, client);
    let epoch = accepted_write_epoch(user, client);
    Spi::run(&format!(
        "INSERT INTO filtered_items(id,title) VALUES ('{A1}','private')"
    ))
    .unwrap();
    let insert = |label: &str, id: &str, value: Value| {
        push_mutation(
            (user, client),
            label,
            "filtered_items",
            "insert",
            id,
            None,
            Some(&[("owner_id", value)]),
        )
    };
    let group = vec![
        insert("included", A2, json!("alice")),
        insert("excluded", A3, Value::Null),
    ];
    let request = atomic_push_request(user, client, "group", group.clone());
    let response = execute_push(user, &request);
    assert_failed_group(&response, &group, 1, "rejected_terminal", "policy_rejected");
    assert_eq!(execute_push(user, &request).raw, response.raw);
    assert_eq!(group_fence_count(&group), 0);
    assert_eq!(accepted_write_epoch(user, client), epoch);
    let response = push_client(
        user,
        client,
        "mixed",
        vec![
            insert("collision", A1, json!("alice")),
            insert("outside", A2, Value::Null),
            insert("success", A3, json!("alice")),
        ],
    );
    assert_eq!(response.json["rejected"].as_array().unwrap().len(), 2);
    for outcome in response.json["rejected"].as_array().unwrap() {
        assert_policy_rejection(outcome)
    }
    let version = response.json["accepted"][0]["server_version"]
        .as_str()
        .unwrap();
    let update = |label: &str, id: &str| {
        push_mutation(
            (user, client),
            label,
            "filtered_items",
            "update",
            id,
            Some(version),
            Some(&[("owner_id", Value::Null)]),
        )
    };
    let response = push_client(
        user,
        client,
        "denied",
        vec![
            update("hidden", A1),
            update("missing", A2),
            update("exit", A3),
        ],
    );
    assert_eq!(response.json["rejected"].as_array().unwrap().len(), 3);
    for outcome in response.json["rejected"].as_array().unwrap() {
        assert_policy_rejection(outcome)
    }
    assert_eq!(accepted_write_epoch(user, client), epoch + 1);
    assert_eq!(
        Spi::get_one::<i64>("SELECT count(*) FROM filtered_items").unwrap(),
        Some(2)
    );
    assert_eq!(
        Spi::get_one::<i64>("SELECT count(*) FROM synchro.sync_filter_exits").unwrap(),
        Some(0)
    );
    assert_eq!(current_row_version("filtered_items", A3), version);
}

#[pg_test]
fn filtered_capture_push_deferred_exit() {
    setup_filtered_items();
    register_client("alice", "c1");
    Spi::run("CREATE FUNCTION public.leave_capture() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN UPDATE public.filtered_items SET owner_id=NULL WHERE id=NEW.id; RETURN NULL; END $$;
        CREATE CONSTRAINT TRIGGER enforce_exit AFTER INSERT ON filtered_items DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION public.leave_capture()").unwrap();
    for atomic in [false, true] {
        let label = if atomic { "atomic" } else { "standalone" };
        let mutation = push_mutation(
            ("alice", "c1"),
            label,
            "filtered_items",
            "insert",
            A1,
            None,
            Some(&[("owner_id", json!("alice"))]),
        );
        let mut request = push_request("alice", "c1", label, vec![mutation]);
        if atomic {
            request["atomic"] = json!(true)
        }
        let response = execute_push("alice", &request);
        assert_policy_rejection(&response.json["rejected"][0]);
        for table in [
            "filtered_items",
            "sync_write_fences",
            "sync_row_versions",
            "sync_filter_exits",
        ] {
            assert_eq!(
                Spi::get_one::<i64>(&format!("SELECT count(*) FROM {table}")).unwrap(),
                Some(0)
            );
        }
    }
}

#[pg_test]
fn filtered_capture_validates_overloads_and_witness_acl() {
    assert_eq!(Spi::get_one::<bool>("SELECT count(*)=2 AND bool_and(prosecdef
        AND proowner='synchro_owner'::regrole AND pronargdefaults=8
        AND proconfig @> ARRAY['search_path=pg_catalog, synchro, pg_temp']
        AND has_function_privilege('synchro_operator',oid,'EXECUTE')
        AND NOT has_function_privilege('synchro_adapter',oid,'EXECUTE')
        AND NOT has_function_privilege('synchro_worker',oid,'EXECUTE'))
        AND bool_or(pronargs=11 AND proisstrict AND proargtypes[3]='text'::regtype)
        AND bool_or(pronargs=12 AND NOT proisstrict AND proargtypes[3]='jsonb'::regtype)
        FROM pg_proc WHERE pronamespace='synchro'::regnamespace AND proname='synchro_register_table'").unwrap(),Some(true));
    assert_eq!(Spi::get_one::<bool>("SELECT has_table_privilege('synchro_worker','synchro.sync_filter_exits','SELECT')
        AND NOT has_table_privilege('synchro_worker','synchro.sync_filter_exits','INSERT,UPDATE,DELETE,TRUNCATE')
        AND NOT has_function_privilege('synchro_operator','synchro._record_capture_fence_filtered()','EXECUTE')").unwrap(),Some(true));
    filtered_fixture();
    Spi::run("ALTER TABLE filtered_items REPLICA IDENTITY DEFAULT").unwrap();
    for args in [
        "",
        ", 'id'",
        ", p_pk_column=>'id'",
        ", 'id','updated_at','deleted_at','enabled','{}'",
        ", 'id','updated_at','deleted_at','enabled','{}','{}'",
        ", 'id','updated_at','deleted_at','enabled','{}','{}',8,'{}'",
    ] {
        Spi::run(&format!("SELECT synchro.synchro_register_table('public.filtered_items','tests.filtered_owner','single_scope'{args})")).unwrap();
    }
    assert_eq!(Spi::get_one::<i64>("SELECT count(*) FROM pg_trigger WHERE tgrelid='filtered_items'::regclass AND NOT tgisinternal").unwrap(),Some(3));
}

#[pg_test]
fn filtered_capture_health_detects_control_drift() {
    filtered_fixture();
    let sql = register_filtered_sql(
        r#"'{"op":"eq","column":"owner_id","value":"private-value"}'::jsonb"#,
    );
    Spi::run(&sql).unwrap();
    activate_pending_registry_for_test();
    Spi::run(
        "CREATE ROLE filtered_health_worker LOGIN REPLICATION NOINHERIT;
        GRANT synchro_worker TO filtered_health_worker",
    )
    .unwrap();
    let status = || {
        let mut config = crate::health::ReadinessConfiguration::configured();
        config.database = Spi::get_one("SELECT current_database()::text").unwrap();
        config.worker_login = Some("filtered_health_worker".to_owned());
        let detail = crate::health::load_readiness_status_with_configuration(config).detail();
        assert!(!detail.to_string().contains("private-value"));
        detail
    };
    let healthy = status();
    for key in ["capture_triggers", "publication", "relation_identity"] {
        assert_eq!(healthy["checks"][key]["state"], "ok", "{healthy}");
    }
    Spi::run("ALTER TABLE filtered_items DISABLE TRIGGER synchro_capture_fence_update_in_out")
        .unwrap();
    assert_eq!(status()["checks"]["capture_triggers"]["state"], "failed");
    assert_ne!(capture_fence_sqlstate(&[&sql]), "00000");
    Spi::run(
        "ALTER TABLE filtered_items ENABLE TRIGGER synchro_capture_fence_update_in_out;
        ALTER PUBLICATION synchro_pub DROP TABLE filtered_items;
        ALTER PUBLICATION synchro_pub ADD TABLE filtered_items WHERE (owner_id='other')",
    )
    .unwrap();
    assert_eq!(
        status()["checks"]["publication"]["reason"],
        "publication_mismatch"
    );
    assert_ne!(capture_fence_sqlstate(&[&sql]), "00000");
    Spi::run("ALTER TABLE filtered_items REPLICA IDENTITY DEFAULT").unwrap();
    assert_eq!(status()["checks"]["relation_identity"]["state"], "failed");
}

#[pg_test]
fn filtered_capture_only_outside_rows_activate_directly_and_retire() {
    filtered_fixture();
    Spi::run(&format!("INSERT INTO filtered_items(id) VALUES ('{A1}')")).unwrap();
    Spi::run(&register_filtered_sql(
        r#"'{"column":"owner_id","op":"is_not_null"}'"#,
    ))
    .unwrap();
    assert_eq!(Spi::get_one::<i16>(
        "SELECT source_requirement FROM synchro.sync_registry_generations WHERE state='pending'"
    ).unwrap(),Some(0));
    activate_pending_registry_for_test();
    Spi::run("SELECT synchro.synchro_unregister_table('filtered_items')").unwrap();
    activate_pending_registry_for_test();
    assert_eq!(Spi::get_one::<bool>("SELECT NOT EXISTS (
        SELECT 1 FROM pg_publication_rel WHERE prrelid='filtered_items'::regclass)
        AND NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='filtered_items'::regclass AND NOT tgisinternal)").unwrap(),Some(true));
}

#[pg_test]
fn filtered_capture_rejects_unsupported_schema() {
    filtered_fixture();
    let sql = register_filtered_sql(r#"'{"column":"owner_id","op":"is_not_null"}'"#);
    Spi::run("CREATE TABLE public.filtered_child () INHERITS (public.filtered_items)").unwrap();
    assert_ne!(capture_fence_sqlstate(&[&sql]), "00000");
    Spi::run("DROP TABLE filtered_child;
        ALTER TABLE filtered_items ADD COLUMN generated_priority integer GENERATED ALWAYS AS (priority+1) STORED").unwrap();
    let excluded = sql.strip_suffix(')').unwrap().to_owned()
        + ", p_exclude_columns=>ARRAY['generated_priority'])";
    assert_ne!(capture_fence_sqlstate(&[&excluded]), "00000");
    Spi::run("ALTER TABLE filtered_items DROP COLUMN generated_priority;
        CREATE COLLATION public.fold_case (provider=icu,locale='und-u-ks-level2',deterministic=false);
        ALTER TABLE filtered_items ADD COLUMN folded text COLLATE public.fold_case").unwrap();
    assert_ne!(
        capture_fence_sqlstate(&[&register_filtered_sql(
            r#"'{"column":"folded","op":"eq","value":"alice"}'"#
        )]),
        "00000"
    );
    Spi::run(&sql).unwrap();
}

#[pg_test]
fn filtered_capture_quoted_column_and_numeric_limits() {
    filtered_fixture();
    Spi::run(r#"ALTER TABLE filtered_items ADD COLUMN "a""b" smallint, ADD COLUMN big bigint"#)
        .unwrap();
    let sql = register_filtered_sql(
        r#"'{"op":"all","predicates":[
        {"column":"a\"b","op":"eq","value":-32768},
        {"column":"big","op":"neq","value":9223372036854775807}]}'"#,
    );
    Spi::run(&sql).unwrap();
    Spi::run(&sql).unwrap();
    Spi::run(&format!(
        r#"INSERT INTO filtered_items(id,"a""b",big) VALUES ('{A1}',-32768,0);
        UPDATE filtered_items SET big=9223372036854775807"#
    ))
    .unwrap();
    assert_eq!(
        synced_fence_operations("filtered_items", A1).as_deref(),
        Some("insert,delete")
    );
}

#[pg_test]
fn filtered_capture_reset_fails_with_missing_exit_witness() {
    setup_filtered_items();
    Spi::run(&format!(
        "INSERT INTO filtered_items(id,owner_id) VALUES ('{A1}','alice');
        UPDATE filtered_items SET owner_id=NULL;
        UPDATE filtered_items SET owner_id='bob';
        DELETE FROM synchro.sync_filter_exits"
    ))
    .unwrap();
    configure_reset_test_slot("synchro_reset_old");
    let id = reset_id(&prepare_reset_for_test("synchro_reset_candidate"));
    Spi::connect_mut(|client| {
        crate::stream_reset::lock_stream_reset_sources_for_test(client, &id).unwrap();
        assert!(crate::stream_reset::stage_stream_reset_for_test(
            client,
            &id,
            "synchro_reset_candidate",
            "0/10",
            "00000001-00000001-1"
        )
        .is_err());
    });
}

#[pg_test]
fn filtered_capture_rejects_exit_from_unfiltered_push_trigger() {
    setup_test_tables();
    setup_filtered_items();
    register_client("alice", "c1");
    Spi::run(&format!(
        "INSERT INTO filtered_items(id,owner_id) VALUES ('{A1}','alice')"
    ))
    .unwrap();
    let version = current_row_version("filtered_items", A1);
    create_fence_row_trigger(
        "test_bare_items",
        "zz_exit",
        "AFTER",
        "INSERT",
        "WHEN (NEW.name='bad')",
        "UPDATE public.filtered_items SET owner_id=NULL;",
    );
    let insert = |id: &str, name: &str| {
        push_mutation(
            ("alice", "c1"),
            name,
            "test_bare_items",
            "insert",
            id,
            None,
            Some(&[("name", json!(name))]),
        )
    };
    let response = push_client(
        "alice",
        "c1",
        "mixed",
        vec![insert(A2, "bad"), insert(A3, "good")],
    );
    assert_policy_rejection(&response.json["rejected"][0]);
    assert_eq!(response.json["accepted"].as_array().unwrap().len(), 1);
    assert_eq!(current_row_version("filtered_items", A1), version);
    assert_eq!(
        Spi::get_one::<String>("SELECT name FROM test_bare_items")
            .unwrap()
            .as_deref(),
        Some("good")
    );
    assert_eq!(
        Spi::get_one::<i64>("SELECT count(*) FROM synchro.sync_filter_exits").unwrap(),
        Some(0)
    );
}

#[pg_test]
fn filtered_capture_rejects_wrong_trigger_condition() {
    setup_filtered_items();
    Spi::run(
        r#"DO $change$
        DECLARE r synchro.sync_registry%ROWTYPE;
        BEGIN
            SELECT * INTO STRICT r FROM synchro.sync_registry WHERE table_name='filtered_items';
            DROP TRIGGER synchro_capture_fence_update_in_out ON public.filtered_items;
            EXECUTE format('CREATE TRIGGER synchro_capture_fence_update_in_out
                AFTER UPDATE ON public.filtered_items FOR EACH ROW
                WHEN ((new.owner_id IS NOT NULL) IS TRUE AND (old.owner_id IS NOT NULL) IS NOT TRUE)
                EXECUTE FUNCTION synchro.synchro_capture_fence_filtered(%L,%L,%L,%L,%L)',
                r.relation_id, r.registration_kind, r.table_id, '["id"]', r.deleted_at_col);
        END $change$"#,
    )
    .unwrap();
    assert_ne!(
        capture_fence_sqlstate(&[&register_filtered_sql(
            r#"'{"column":"owner_id","op":"is_not_null"}'"#
        )]),
        "00000"
    );
    assert_ne!(
        capture_fence_sqlstate(&["SELECT synchro.synchro_unregister_table('filtered_items')"]),
        "00000"
    );
}
