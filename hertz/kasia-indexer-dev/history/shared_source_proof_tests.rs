//! Explicit disposable SQL + real Fjall contracts; synthetic private-import
//! projection fixtures are not claimed as chain/SDK proofs.
use super::*;

fn connection(network: &str, source_id: &str) -> Result<Source> {
    let dsn = std::env::var("PROTOCOL_NATIVE_NOTIFICATION_TEST_DSN")
        .context("explicit disposable source required")?;
    let mut client = postgres::Client::connect(&dsn, postgres::NoTls)?;
    let identity=client.query_one("SELECT current_database(),system_identifier::text,(SELECT oid::bigint FROM pg_database WHERE datname=current_database()) FROM pg_control_system()",&[])?;
    let name: String = identity.get(0);
    ensure!(
        name.starts_with("protocol_test_"),
        "refuse non-test database"
    );
    let binding = json!({"schema_version":1,"network":network,"source_revision":MAPPING_REVISION,
        "database":{"name":name,"system_identifier":identity.get::<_,String>(1),"oid":identity.get::<_,i64>(2)}});
    let _ = source_id;
    Ok(Source { client, binding })
}

fn fixture(network: &str) -> Result<(Source, JournalBatch, Value)> {
    let source_id = "11111111-1111-4111-8111-111111111111";
    let mut source = connection(network, source_id)?;
    source.client.batch_execute("DROP SCHEMA IF EXISTS protocol_indexer CASCADE; DROP SCHEMA public CASCADE; CREATE SCHEMA public")?;
    source
        .client
        .batch_execute(include_str!("shared_source_proof_schema.sql"))?;
    source.client.batch_execute("ALTER TABLE transactions_acceptances ADD COLUMN is_archive_seed boolean NOT NULL DEFAULT false;
        CREATE SCHEMA protocol_indexer;
        CREATE TABLE protocol_indexer.chat_funding(transaction_id bytea PRIMARY KEY,body public.transactions,remaining smallint[]);
        CREATE TABLE protocol_indexer.config(network text,journal_id uuid,source_revision text);
        CREATE TABLE protocol_indexer.canonical(transaction_id bytea PRIMARY KEY,revision bigint,ever_accepted boolean,source_transaction jsonb,accepting_block bytea);
        CREATE TABLE protocol_indexer.pending(transaction_id bytea PRIMARY KEY,acceptance_changed boolean);
        CREATE TABLE protocol_indexer.events(event_id bigint PRIMARY KEY,transaction_id bytea,notify_allowed boolean,recorded_at timestamptz DEFAULT clock_timestamp(),source_transaction jsonb);
        CREATE TABLE protocol_indexer.deliveries(consumer text,event_id bigint,PRIMARY KEY(consumer,event_id));
        CREATE TABLE protocol_indexer.notification_consumers(consumer text PRIMARY KEY,activated_at_ms bigint);
        INSERT INTO protocol_indexer.notification_consumers VALUES('native-chat-push-v1',1000)")?;
    source.client.execute(
        "INSERT INTO protocol_indexer.config VALUES($1,$2::text::uuid,$3)",
        &[&network, &source_id, &MAPPING_REVISION],
    )?;
    let address = |byte| -> Result<String> {
        let network = kaspa_wrpc_client::prelude::NetworkId::from_str(network)?;
        Ok(crate::api::to_rpc_address(
            &AddressPayload::from_xonly_pubkey([byte; 32]),
            network.network_type(),
        )?
        .unwrap()
        .to_string())
    };
    let transaction = HistoryTx {
        tx_id: "01".repeat(32),
        payload: hex(b"ciph_msg:1:handshake:sealed"),
        sender: address(2)?,
        receiver: address(3)?,
        amount: 10000000,
        block_hash: "ab".repeat(32),
        block_time: 123456,
        accepting_block: Some("cd".repeat(32)),
        accepting_daa_score: Some(55),
    };
    let body = json!({"transaction_id":format!("\\x{}",transaction.tx_id),"version":null,
        "payload":format!("\\x{}",transaction.payload),"block_hash":format!("\\x{}",transaction.block_hash),"block_time":transaction.block_time,
        "inputs":[{"index":0,"previous_outpoint_hash":format!("\\x{}","77".repeat(32)),"previous_outpoint_index":0,"signature_script":null}],
        "outputs":[{"index":0,"amount":transaction.amount,"script_public_key":format!("\\x20{}ac","03".repeat(32)),"script_public_key_address":transaction.receiver}]});
    let id = transaction_id(&transaction.tx_id)?;
    let accepted = transaction_id(transaction.accepting_block.as_ref().unwrap())?;
    let text = body.to_string();
    source.client.execute(
        "INSERT INTO protocol_indexer.canonical VALUES($1,1,true,$2::text::jsonb,$3)",
        &[&id, &text, &accepted],
    )?;
    source.client.execute(
        "INSERT INTO transactions_acceptances VALUES($1,$2,false)",
        &[&id, &accepted],
    )?;
    source.client.execute("INSERT INTO protocol_indexer.events(event_id,transaction_id,notify_allowed,source_transaction) VALUES(1,$1,true,$2::text::jsonb)",&[&id,&text])?;
    Ok((
        source,
        JournalBatch {
            schema_version: 1,
            source_id: source_id.into(),
            network: network.into(),
            transactions: vec![JournalTx {
                revision: 1,
                transaction,
            }],
            notification: false,
        },
        body,
    ))
}

fn reference(batch: &JournalBatch, revision: u64) -> SourceBatch {
    SourceBatch {
        schema_version: 2,
        proof_kind: SOURCE_PROOF_KIND.into(),
        source_id: batch.source_id.clone(),
        network: batch.network.clone(),
        transactions: [SourceRef {
            revision,
            tx_id: batch.transactions[0].transaction.tx_id.clone(),
        }],
        notification: false,
    }
}

#[test]
#[ignore = "requires explicit disposable protocol_test_* PostgreSQL source"]
fn legacy_ledger_source_revoke_reaccept_pruning_notifications_and_fences() -> Result<()> {
    for network in ["mainnet", "testnet-10"] {
        let (mut source, batch, body) = fixture(network)?;
        let temp = tempfile::tempdir()?;
        let db = fjall::Config::new(temp.path()).open_transactional()?;
        super::super::shared_ingestion::apply_batch(&db, network, &batch)?;
        let (push, pushed) = flume::bounded(4);
        let mut state = super::super::export::ExportApi::new(db.clone());
        state.shared_push_tx = Some(push);
        let id = transaction_id(&batch.transactions[0].transaction.tx_id)?;
        // No parent is in SQL, no node is connected: known projection reuse
        // must still revoke a previously imported transaction after pruning.
        source.client.execute("UPDATE protocol_indexer.canonical SET revision=2,accepting_block=NULL WHERE transaction_id=$1",&[&id])?;
        source.client.execute(
            "DELETE FROM transactions_acceptances WHERE transaction_id=$1",
            &[&id],
        )?;
        let request = reference(&batch, 2);
        let snapshot = snapshot_from(&db, request.clone(), connection(network, &batch.source_id)?)?;
        assert!(snapshot.funding.is_none());
        let rpc = kaspa_wrpc_client::KaspaRpcClient::new(
            kaspa_wrpc_client::WrpcEncoding::Borsh,
            Some("ws://127.0.0.1:1"),
            None,
            Some(kaspa_wrpc_client::prelude::NetworkId::from_str(network)?),
            None,
        )?;
        let runtime = tokio::runtime::Runtime::new()?;
        let (snapshot, revoked, origin) =
            runtime.block_on(resolve(snapshot, rpc, state.source_proof_rpc.clone()))?;
        assert_eq!(origin, "existing-native-projection");
        assert!(revoked.accepting_block.is_none());
        assert_eq!(
            apply_fenced_from(
                &state,
                &snapshot,
                revoked.clone(),
                connection(network, &batch.source_id)?
            )?
            .applied,
            1
        );
        assert_eq!(
            apply_fenced_from(
                &state,
                &snapshot,
                revoked,
                connection(network, &batch.source_id)?
            )?
            .duplicates,
            1
        );
        assert!(pushed.try_recv().is_err());

        // Independent SQL admission supplies new acceptance. These test header
        // scalars are an explicit fixture, not a fresh node-proof claim.
        let accepted = vec![0xef; 32];
        source.client.execute(
            "UPDATE protocol_indexer.canonical SET revision=3,accepting_block=$1",
            &[&accepted],
        )?;
        source.client.execute(
            "INSERT INTO transactions_acceptances VALUES($1,$2,false)",
            &[&id, &accepted],
        )?;
        let request = reference(&batch, 3);
        let snapshot = snapshot_from(&db, request.clone(), connection(network, &batch.source_id)?)?;
        let mut reaccepted = cached_projection(&snapshot)?;
        reaccepted.accepting_block = Some(hex(&accepted));
        reaccepted.accepting_daa_score = Some(66);
        assert_eq!(
            apply_fenced_from(
                &state,
                &snapshot,
                reaccepted.clone(),
                connection(network, &batch.source_id)?
            )?
            .applied,
            1
        );
        assert_eq!(
            apply_fenced_from(
                &state,
                &snapshot,
                reaccepted.clone(),
                connection(network, &batch.source_id)?
            )?
            .duplicates,
            1,
            "timeout-after-commit retries deduplicate"
        );
        assert!(
            pushed.try_recv().is_err(),
            "quiet source import cannot alert"
        );
        let mut notify = snapshot.clone();
        notify.request.notification = true;
        assert_eq!(
            apply_fenced_from(
                &state,
                &notify,
                reaccepted.clone(),
                connection(network, &batch.source_id)?
            )?
            .applied,
            1
        );
        pushed.try_recv()?;
        assert_eq!(
            apply_fenced_from(
                &state,
                &notify,
                reaccepted.clone(),
                connection(network, &batch.source_id)?
            )?
            .duplicates,
            1
        );
        assert!(
            pushed.try_recv().is_err(),
            "notification receipt survives retry"
        );

        source
            .client
            .execute("UPDATE protocol_indexer.canonical SET revision=4", &[])?;
        assert!(
            apply_fenced_from(
                &state,
                &snapshot,
                reaccepted,
                connection(network, &batch.source_id)?
            )
            .is_err(),
            "changed source revision cannot apply/ACK"
        );
        let mut request = reference(&batch, 4);
        source.client.execute(
            "INSERT INTO protocol_indexer.pending VALUES($1,true)",
            &[&id],
        )?;
        assert!(
            snapshot_from(&db, request.clone(), connection(network, &batch.source_id)?).is_err()
        );
        source
            .client
            .execute("DELETE FROM protocol_indexer.pending", &[])?;
        let mut corrupt = body.clone();
        corrupt["payload"] = format!("\\x{}", hex(b"ciph_msg:1:handshake:changed")).into();
        let text = corrupt.to_string();
        source.client.execute(
            "UPDATE protocol_indexer.canonical SET source_transaction=$1::text::jsonb",
            &[&text],
        )?;
        let changed = snapshot_from(&db, request.clone(), connection(network, &batch.source_id)?)?;
        assert!(
            cached_projection(&changed).is_err(),
            "canonical payload conflict cannot borrow trusted sender"
        );
        let text = body.to_string();
        source.client.execute(
            "UPDATE protocol_indexer.canonical SET source_transaction=$1::text::jsonb",
            &[&text],
        )?;
        request.source_id = "22222222-2222-4222-8222-222222222222".into();
        source.client.execute(
            "UPDATE protocol_indexer.config SET journal_id=$1::text::uuid",
            &[&request.source_id],
        )?;
        assert!(
            snapshot_from(&db, request, connection(network, &batch.source_id)?).is_err(),
            "new SQL journal cannot rebind old native ledger"
        );
        assert_eq!(
            known_projection(&db, &reference(&batch, 3), &id)?
                .unwrap()
                .revision,
            3
        );
        drop(state);
        drop(db);
        let reopened = fjall::Config::new(temp.path()).open_transactional()?;
        assert_eq!(
            known_projection(&reopened, &reference(&batch, 3), &id)?
                .unwrap()
                .revision,
            3
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires explicit disposable protocol_test_* PostgreSQL source"]
fn raw_parent_sql_size_guards_and_actual_sdk_output_identity() -> Result<()> {
    let (mut source, _, _) = fixture("testnet-10")?;
    let id = transaction_id("0fb0a560fb9cb553fb005c9b7a826f00de7aab27eb84ff6313b1f6b7131a499c")?;
    source.client.execute("INSERT INTO transactions(transaction_id,inputs,outputs) VALUES($1,
        ARRAY[ROW(0,decode('55eb2428d4d4610bf26c16535b815ebd1347e367c3cfe210744d8ab4ee273b3b','hex'),0,NULL,1,NULL,NULL,NULL,NULL)::transactions_inputs],
        ARRAY[ROW(0,99783880,decode('20b736ec7820b077f71daee7dae1b62d910983f25b11ff7fb87a79caa2e37d264fac','hex'),NULL,NULL,NULL)::transactions_outputs])",&[&id])?;
    let mut sql = source.client.build_transaction().read_only(true).start()?;
    let body = parent_row(&mut sql, &id)?;
    assert_eq!(retained_parent(&body, &id)?.outputs[0].value, 99783880);
    sql.commit()?;
    source.client.batch_execute(
        "INSERT INTO protocol_indexer.chat_funding SELECT transaction_id,t,ARRAY[0]::smallint[] FROM transactions t;
         DELETE FROM transactions;",
    )?;
    let mut sql = source.client.build_transaction().read_only(true).start()?;
    let retained = parent_row(&mut sql, &id)?;
    assert_eq!(body, retained);
    assert_eq!(retained_parent(&retained, &id)?.outputs[0].value, 99783880);
    sql.commit()?;
    source.client.batch_execute("INSERT INTO transactions SELECT (body).* FROM protocol_indexer.chat_funding")?;
    // Make JSON conversion fail before it can materialize any row. This
    // proves oversized raw bytes are rejected by the precheck, not merely by
    // the final post-serialization text guard.
    source.client.batch_execute("CREATE FUNCTION public.to_jsonb(anyelement) RETURNS jsonb LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'source_parent_serialization_guard_probe'; END $$")?;
    let mut sql = source.client.build_transaction().read_only(true).start()?;
    sql.batch_execute("SET LOCAL search_path=public,pg_catalog")?;
    let error = parent_row(&mut sql, &id).err().unwrap();
    assert_eq!(
        error
            .downcast_ref::<postgres::Error>()
            .unwrap()
            .as_db_error()
            .unwrap()
            .message(),
        "source_parent_serialization_guard_probe"
    );
    drop(sql);
    let oversized = vec![0u8; MAX_SOURCE_BYTES + 1];
    for field in ["hash", "block_hash", "subnetwork_id"] {
        source.client.execute(
            &format!("UPDATE transactions SET {field}=$2 WHERE transaction_id=$1"),
            &[&id, &oversized],
        )?;
        let mut sql = source.client.build_transaction().read_only(true).start()?;
        sql.batch_execute("SET LOCAL search_path=public,pg_catalog")?;
        assert_eq!(
            parent_row(&mut sql, &id).err().unwrap().to_string(),
            "source proof parent source size unsupported",
            "{field} rejected before JSON conversion"
        );
        sql.commit()?;
        source.client.execute(
            &format!("UPDATE transactions SET {field}=NULL WHERE transaction_id=$1"),
            &[&id],
        )?;
    }
    for (column, row_type, fields) in [
        (
            "inputs",
            "transactions_inputs",
            vec!["previous_outpoint_hash", "covenant_id"],
        ),
        ("outputs", "transactions_outputs", vec!["covenant_id"]),
    ] {
        let original = body[column][0].to_string();
        for field in fields {
            // Explicit pg_catalog conversion constructs only this synthetic
            // fixture; the product query remains subject to the poison guard.
            source.client.execute(&format!("UPDATE transactions SET {column}=ARRAY[jsonb_populate_record(NULL::{row_type},pg_catalog.to_jsonb({column}[1])||jsonb_build_object($2::text,$3::bytea))] WHERE transaction_id=$1"), &[&id,&field,&oversized])?;
            let mut sql = source.client.build_transaction().read_only(true).start()?;
            sql.batch_execute("SET LOCAL search_path=public,pg_catalog")?;
            assert_eq!(
                parent_row(&mut sql, &id).err().unwrap().to_string(),
                "source proof parent source size unsupported",
                "{column}.{field} rejected before JSON conversion"
            );
            sql.commit()?;
            source.client.execute(&format!("UPDATE transactions SET {column}=ARRAY[jsonb_populate_record(NULL::{row_type},$2::text::jsonb)] WHERE transaction_id=$1"), &[&id,&original])?;
        }
    }
    source.client.execute("UPDATE transactions SET payload=decode(repeat('00',1048577),'hex') WHERE transaction_id=$1",&[&id])?;
    let mut sql = source.client.build_transaction().read_only(true).start()?;
    assert!(
        parent_row(&mut sql, &id).is_err(),
        "oversized raw value rejected before JSON transfer"
    );
    sql.commit()?;
    source.client.execute("UPDATE transactions SET payload=NULL,inputs=array_fill(inputs[1],ARRAY[1025]) WHERE transaction_id=$1",&[&id])?;
    let mut sql = source.client.build_transaction().read_only(true).start()?;
    assert!(
        parent_row(&mut sql, &id).is_err(),
        "oversized composite array rejected before JSON transfer"
    );
    Ok(())
}

#[test]
#[ignore = "requires explicit disposable protocol_test_* PostgreSQL source"]
fn mapping_identity_is_hard_before_work_and_again_before_native_commit() -> Result<()> {
    for network in ["mainnet", "testnet-10"] {
        let (mut source, batch, _) = fixture(network)?;
        let temp = tempfile::tempdir()?;
        let db = fjall::Config::new(temp.path()).open_transactional()?;
        super::super::shared_ingestion::apply_batch(&db, network, &batch)?;
        let state = super::super::export::ExportApi::new(db.clone());
        let request = reference(&batch, 1);
        let snapshot = snapshot_from(&db, request.clone(), connection(network, &batch.source_id)?)?;
        for field in ["network", "source_revision", "schema_version", "database"] {
            let mut changed = connection(network, &batch.source_id)?;
            match field {
                "schema_version" => changed.binding[field] = 2.into(),
                "database" => changed.binding[field]["oid"] = 0.into(),
                _ => changed.binding[field] = "unsupported".into(),
            }
            let error = snapshot_from(&db, request.clone(), changed).err().unwrap();
            assert!(
                error.is::<AuthorityFailure>(),
                "changed binding {field}: {error}"
            );
        }
        source
            .client
            .execute("UPDATE vars SET value='24' WHERE key='schema_version'", &[])?;
        assert!(
            snapshot_from(&db, request.clone(), connection(network, &batch.source_id)?)
                .err()
                .unwrap()
                .is::<AuthorityFailure>()
        );
        assert!(
            apply_fenced_from(
                &state,
                &snapshot,
                cached_projection(&snapshot)?,
                connection(network, &batch.source_id)?
            )
            .err()
            .unwrap()
            .is::<AuthorityFailure>(),
            "schema changed after proof cannot ACK or write native state"
        );
        source
            .client
            .execute("UPDATE vars SET value='23' WHERE key='schema_version'", &[])?;
        source.client.execute(
            "UPDATE protocol_indexer.config SET source_revision='unsupported'",
            &[],
        )?;
        let mut changed = connection(network, &batch.source_id)?;
        changed.binding["source_revision"] = "unsupported".into();
        assert!(
            snapshot_from(&db, request, changed)
                .err()
                .unwrap()
                .is::<AuthorityFailure>(),
            "a mutually changed SQL/binding revision is still outside the pinned mapping"
        );
        assert_eq!(
            known_projection(
                &db,
                &reference(&batch, 1),
                &transaction_id(&batch.transactions[0].transaction.tx_id)?
            )?
            .unwrap()
            .revision,
            1
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires explicit disposable protocol_test_* source and configured native environment"]
fn actual_schema2_private_handler_reuses_legacy_authority_and_classifies_failures() -> Result<()> {
    use axum::{Router, http::StatusCode, routing::post};
    let (mut source, batch, body) = fixture("testnet-10")?;
    let url = std::env::var("PROTOCOL_DATABASE_URL")?;
    ensure!(
        url == std::env::var("PROTOCOL_NATIVE_NOTIFICATION_TEST_DSN")?,
        "exact disposable source required"
    );
    let config = postgres::Config::from_str(&url)?;
    let [postgres::config::Host::Tcp(host)] = config.get_hosts() else {
        anyhow::bail!("one private test host required")
    };
    source.binding["database"]["host"] = json!(host);
    source.binding["database"]["port"] = json!(config.get_ports().first().copied().unwrap_or(5432));
    let path = std::path::PathBuf::from(std::env::var("PROTOCOL_SOURCE_BINDING")?);
    ensure!(
        path == std::path::Path::new("/tmp/protocol-native-notification-source-binding.json"),
        "owned temporary binding required"
    );
    {
        use std::io::Write;
        let mut output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        output.write_all(&serde_json::to_vec(&source.binding)?)?;
    }
    struct Owned(std::path::PathBuf);
    impl Drop for Owned {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _owned = Owned(path.clone());
    let temp = tempfile::tempdir()?;
    let db = fjall::Config::new(temp.path()).open_transactional()?;
    super::super::shared_ingestion::apply_batch(&db, "testnet-10", &batch)?;
    source.client.batch_execute("UPDATE protocol_indexer.canonical SET revision=2,accepting_block=NULL; DELETE FROM transactions_acceptances")?;
    let (push, pushed) = flume::bounded(4);
    let mut state = super::super::export::ExportApi::new(db.clone());
    state.shared_push_tx = Some(push);
    state.source_rpc = Some(kaspa_wrpc_client::KaspaRpcClient::new(
        kaspa_wrpc_client::WrpcEncoding::Borsh,
        Some("ws://127.0.0.1:1"),
        None,
        Some(kaspa_wrpc_client::prelude::NetworkId::from_str(
            "testnet-10",
        )?),
        None,
    )?);
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
    let app = Router::new().route(
        "/history-import",
        post(super::super::history::import_history).with_state(state),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/history-import", listener.local_addr()?);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .build()?;
    let secret = std::env::var("KASANOVA_SHARED_INGEST_TOKEN")?;
    let request = json!({"schema_version":2,"proof_kind":SOURCE_PROOF_KIND,"network":batch.network,
        "source_id":batch.source_id,"transactions":[{"revision":2,"tx_id":batch.transactions[0].transaction.tx_id}]});
    assert_eq!(
        client.post(&endpoint).json(&request).send().await?.status(),
        StatusCode::FORBIDDEN
    );
    let response = client
        .post(&endpoint)
        .bearer_auth(&secret)
        .json(&request)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let ack: Value = response.json().await?;
    assert_eq!(ack["applied"], 1);
    assert_eq!(ack["source_proof_origin"], "existing-native-projection");
    assert_eq!(ack["source_proof"]["proof_kind"], SOURCE_PROOF_KIND);
    assert_eq!(ack["source_proof"]["transactions"], request["transactions"]);
    assert!(ack["source_proof_validated_at_ms"].as_u64().is_some());
    assert!(
        ack["native_result_at_ms"].as_u64().unwrap()
            >= ack["source_proof_validated_at_ms"].as_u64().unwrap()
    );
    let response = client
        .post(&endpoint)
        .bearer_auth(&secret)
        .json(&request)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.json::<Value>().await?["duplicates"], 1);
    assert!(pushed.try_recv().is_err(), "quiet import does not alert");
    let mut wrong = request.clone();
    wrong["network"] = "mainnet".into();
    assert_eq!(
        client
            .post(&endpoint)
            .bearer_auth(&secret)
            .json(&wrong)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut wrong = request.clone();
    wrong["transactions"][0]["sender"] = "injected".into();
    assert_eq!(
        client
            .post(&endpoint)
            .bearer_auth(&secret)
            .json(&wrong)
            .send()
            .await?
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    tokio::task::block_in_place(|| source.client
        .execute("UPDATE vars SET value='24' WHERE key='schema_version'", &[]))?;
    let response = client
        .post(&endpoint)
        .bearer_auth(&secret)
        .json(&request)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.json::<Value>().await?,
        json!({"error":"source_authority_conflict"})
    );
    tokio::task::block_in_place(|| source.client
        .execute("UPDATE vars SET value='23' WHERE key='schema_version'", &[]))?;
    let mut unsupported = body.clone();
    unsupported["version"] = 1.into();
    tokio::task::block_in_place(|| source.client.execute(
        "UPDATE protocol_indexer.canonical SET source_transaction=$1::text::jsonb",
        &[&unsupported.to_string()],
    ))?;
    let response = client
        .post(&endpoint)
        .bearer_auth(&secret)
        .json(&request)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.json::<Value>().await?,
        json!({"error":"source_proof_pending","reason":"source_version_unsupported"})
    );
    tokio::task::block_in_place(|| source.client.execute(
        "UPDATE protocol_indexer.canonical SET source_transaction=$1::text::jsonb",
        &[&body.to_string()],
    ))?;
    // Successful SQL with a contradictory identity is an authority failure.
    tokio::task::block_in_place(|| source.client.batch_execute("UPDATE protocol_indexer.config SET network='mainnet'"))?;
    let response = client.post(&endpoint).bearer_auth(&secret).json(&request).send().await?;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(response.json::<Value>().await?, json!({"error":"source_authority_conflict"}));
    tokio::task::block_in_place(|| source.client.batch_execute("UPDATE protocol_indexer.config SET network='testnet-10'; ALTER TABLE protocol_indexer.config RENAME TO config_unavailable"))?;
    // A real PostgreSQL operational error is not relabeled as authority403.
    let response = client.post(&endpoint).bearer_auth(&secret).json(&request).send().await?;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(response.json::<Value>().await?, json!({"error":"source_proof_operational_failure"}));
    tokio::task::block_in_place(|| source.client.batch_execute("ALTER TABLE protocol_indexer.config_unavailable RENAME TO config"))?;
    // A corrupt durable native record is storage failure, not foreign identity.
    let ledger = db.open_partition("kasanova_shared_ingestion", PartitionCreateOptions::default())?;
    let mut write = db.write_tx()?;
    write.insert(&ledger, transaction_id(&batch.transactions[0].transaction.tx_id)?, b"not-json");
    ensure!(write.commit()?.is_ok(), "fixture native write conflict");
    let response = client.post(&endpoint).bearer_auth(&secret).json(&request).send().await?;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(response.json::<Value>().await?, json!({"error":"source_proof_operational_failure"}));
    let mut wrong = source.binding.clone();
    wrong["database"]["host"] = "wrong-source".into();
    std::fs::write(&path, serde_json::to_vec(&wrong)?)?;
    let response = client
        .post(&endpoint)
        .bearer_auth(&secret)
        .json(&request)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        response.json::<Value>().await?,
        json!({"error":"source_proof_operational_failure"})
    );
    assert!(pushed.try_recv().is_err());
    stop.send(())
        .map_err(|_| anyhow::anyhow!("fixture server already stopped"))?;
    server.await??;
    Ok(())
    })
}
