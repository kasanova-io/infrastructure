//! Distinct retained-source immutable-output proof. Never an archive receipt.
//! V0 transaction identity excludes input signatures/sigops/mass; none authorize sender.
use super::history::{HistoryTx, configured_prefix};
use super::shared_ingestion::{JournalBatch, JournalTx, native_chat_payload};
use super::shared_notifications::{Source, SourceIdentityConflict, source_identity};
use anyhow::{Context, Result, ensure};
use fjall::{PartitionCreateOptions, TxKeyspace};
use indexer_actors::push::funds_transaction_id;
use indexer_db::AddressPayload;
use kaspa_rpc_core::RpcTransaction;
use kaspa_rpc_core::{RpcBlock, RpcNetworkType};
use serde::Deserialize;
use serde_json::{Value, json};
use std::str::FromStr;

pub(super) const SOURCE_PROOF_KIND: &str = "retained-source-id-v1";
pub(super) const MAX_SOURCE_BYTES: usize = 1024 * 1024;
const MAX_ROWS: usize = 1024;
const MAX_SCRIPT_BYTES: usize = 10 * 1024;
const MAPPING_REVISION: &str = "7b01229d8960f8f53f909ee0e69fb628053ac8ae";

#[derive(Debug)]
struct AuthorityFailure;
impl std::fmt::Display for AuthorityFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("source authority conflict")
    }
}
impl std::error::Error for AuthorityFailure {}
#[derive(Debug)]
struct OperationalFailure;
impl std::fmt::Display for OperationalFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("source proof operational failure")
    }
}
impl std::error::Error for OperationalFailure {}

fn wall_millis() -> Result<u64> {
    Ok(u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?)
}

fn pending_code(error: &anyhow::Error) -> &'static str {
    // Never return arbitrary SDK/SQL error text, URLs or transaction contents.
    match error.to_string().as_str() {
        "source proof parent source row missing" => "funding_source_missing",
        "source proof SDK ID mismatch" => "funding_identity_mismatch",
        "source proof transaction absent from block" => "current_body_missing",
        "source proof parent source size unsupported" => "source_size_unsupported",
        "source proof canonical state pending"
        | "source proof canonical revision/body changed during work" => "source_revision_pending",
        "source proof node unsynchronized" => "node_unsynchronized",
        "source proof RPC deadline" => "rpc_deadline",
        "source proof RPC closure pending" | "source proof RPC closure unknown" => {
            "rpc_closure_pending"
        }
        "source proof RPC busy or closure pending" => "rpc_busy",
        "source proof current version unsupported" | "source proof supports legacy v0 only" => {
            "source_version_unsupported"
        }
        _ => "validation_pending",
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceRef {
    pub revision: u64,
    pub tx_id: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceBatch {
    pub schema_version: u16,
    pub proof_kind: String,
    pub source_id: String,
    pub network: String,
    pub transactions: [SourceRef; 1],
    #[serde(default)]
    pub notification: bool,
}

fn uint(value: &Value) -> Result<u64> {
    value
        .as_u64()
        .context("source proof requires unsigned integer")
}

fn bytea(value: &Value, max: usize) -> Result<Vec<u8>> {
    let text = value.as_str().context("source proof bytea missing")?;
    let text = text
        .strip_prefix("\\x")
        .context("source proof bytea prefix")?;
    ensure!(
        text.len() % 2 == 0 && text.len() / 2 <= max,
        "source proof bytea bound"
    );
    let mut bytes = vec![0; text.len() / 2];
    faster_hex::hex_decode(text.as_bytes(), &mut bytes)?;
    Ok(bytes)
}

fn hex(bytes: &[u8]) -> String {
    faster_hex::hex_string(bytes)
}

fn ordered<'a>(body: &'a Value, key: &str) -> Result<Vec<&'a Value>> {
    let rows = body[key].as_array().context("source proof rows missing")?;
    ensure!(
        !rows.is_empty() && rows.len() <= MAX_ROWS,
        "source proof row bound"
    );
    let mut ordered = rows
        .iter()
        .map(|row| Ok((uint(&row["index"])?, row)))
        .collect::<Result<Vec<_>>>()?;
    ordered.sort_by_key(|(index, _)| *index);
    ensure!(
        ordered
            .iter()
            .enumerate()
            .all(|(index, (found, _))| *found == index as u64),
        "source proof indexes not contiguous and unique"
    );
    Ok(ordered.into_iter().map(|(_, row)| row).collect())
}

/// The caller must first enforce MAX_SOURCE_BYTES in SQL before retrieving JSON.
/// This parser bounds decoded vectors before allocation. Only the ID-bound
/// referenced output may be used; this candidate is never signature evidence.
pub(super) fn retained_parent(body: &Value, expected: &[u8]) -> Result<RpcTransaction> {
    ensure!(expected.len() == 32, "source proof expected ID length");
    // Nullable retained columns must still exist under the pinned SQL mapping.
    // Null defaults are candidates only; the exact SDK ID authenticates them.
    for field in ["version", "payload", "subnetwork_id"] {
        ensure!(
            body.get(field).is_some(),
            "source proof retained field missing"
        );
    }
    let version = &body["version"];
    ensure!(
        version.is_null() || version.as_u64() == Some(0),
        "source proof supports legacy v0 only"
    );
    ensure!(
        bytea(&body["transaction_id"], 32)?.as_slice() == expected,
        "source proof row ID differs"
    );
    let inputs = ordered(body, "inputs")?;
    let outputs = ordered(body, "outputs")?;
    let mut input_values = Vec::with_capacity(inputs.len());
    let mut retained_bytes = 0usize;
    for input in inputs {
        ensure!(
            input["compute_budget"].is_null() && input["covenant_id"].is_null(),
            "source proof unsupported input computation/covenant"
        );
        let previous = bytea(&input["previous_outpoint_hash"], 32)?;
        ensure!(previous.len() == 32, "source proof outpoint ID length");
        let index = u32::try_from(uint(&input["previous_outpoint_index"])?)?;
        // Retained signatures are deliberately not copied into the candidate:
        // SDK v0 ID cannot authenticate them. Bound any present raw bytes anyway.
        if !input["signature_script"].is_null() {
            retained_bytes = retained_bytes
                .checked_add(bytea(&input["signature_script"], MAX_SCRIPT_BYTES)?.len())
                .context("source proof byte overflow")?;
            ensure!(
                retained_bytes <= MAX_SOURCE_BYTES,
                "source proof total decoded byte bound"
            );
        }
        input_values.push(
            json!({"previousOutpoint":{"transactionId":hex(&previous),"index":index},
            "signatureScript":"","sequence":0,"sigOpCount":0,"verboseData":null}),
        );
    }
    let mut output_values = Vec::with_capacity(outputs.len());
    for output in outputs {
        ensure!(
            output["covenant_id"].is_null() && output["covenant_authorizing_input"].is_null(),
            "source proof unsupported output covenant"
        );
        let script = bytea(&output["script_public_key"], MAX_SCRIPT_BYTES)?;
        retained_bytes = retained_bytes
            .checked_add(script.len())
            .context("source proof byte overflow")?;
        ensure!(
            retained_bytes <= MAX_SOURCE_BYTES,
            "source proof total decoded byte bound"
        );
        // Version zero is a candidate only: the SDK ID below must authenticate it.
        // Raw script bytes are mandatory and never reconstructed from an address.
        output_values.push(json!({"value":uint(&output["amount"])?,
            "scriptPublicKey":format!("0000{}",hex(&script)),"verboseData":null}));
    }
    let payload = if body["payload"].is_null() {
        Vec::new()
    } else {
        bytea(&body["payload"], MAX_SOURCE_BYTES - retained_bytes)?
    };
    retained_bytes = retained_bytes
        .checked_add(payload.len())
        .context("source proof byte overflow")?;
    ensure!(
        retained_bytes <= MAX_SOURCE_BYTES,
        "source proof total decoded byte bound"
    );
    let subnetwork = if body["subnetwork_id"].is_null() {
        vec![0; 20]
    } else {
        bytea(&body["subnetwork_id"], 20)?
    };
    ensure!(subnetwork.len() == 20, "source proof subnetwork length");
    let candidate: RpcTransaction = serde_json::from_value(json!({"version":0,
        "inputs":input_values,"outputs":output_values,"lockTime":0,"subnetworkId":hex(&subnetwork),
        "gas":0,"payload":hex(&payload),"mass":0,"verboseData":null}))?;
    ensure!(
        funds_transaction_id(&candidate)?.as_slice() == expected,
        "source proof SDK ID mismatch"
    );
    Ok(candidate)
}

fn transaction_id(value: &str) -> Result<Vec<u8>> {
    ensure!(
        value.len() == 64
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "source proof ID format"
    );
    bytea(&Value::String(format!("\\x{value}")), 32)
}

fn script_address(
    output: &kaspa_rpc_core::RpcTransactionOutput,
    network: &str,
) -> Result<Option<String>> {
    if output.script_public_key.version() != 0 {
        return Ok(None);
    }
    let Ok(address) = AddressPayload::try_from(&output.script_public_key) else {
        return Ok(None);
    };
    let network = kaspa_wrpc_client::prelude::NetworkId::from_str(network)?;
    Ok(
        crate::api::to_rpc_address(&address, RpcNetworkType::from(network.network_type()))?
            .map(|a| a.to_string()),
    )
}

fn current_transaction(body: &Value, id: &[u8], block: &RpcBlock) -> Result<RpcTransaction> {
    ensure!(
        block.header.hash.as_bytes().as_slice() == bytea(&body["block_hash"], 32)?.as_slice()
            && block.header.timestamp == uint(&body["block_time"])?,
        "source proof containing header differs"
    );
    ensure!(
        block.transactions.len() <= 16384,
        "source proof block transaction bound"
    );
    // Verbose ID selects candidates only. The SDK ID below authenticates the
    // selected body; missing/forged verbose data can only fail closed.
    let mut matches = block.transactions.iter().filter(|tx| {
        tx.verbose_data
            .as_ref()
            .is_some_and(|v| v.transaction_id.as_bytes().as_slice() == id)
    });
    let transaction = matches
        .next()
        .context("source proof transaction absent from block")?;
    ensure!(
        matches.next().is_none(),
        "source proof duplicate block transaction"
    );
    ensure!(
        transaction.version == 0
            && (body["version"].is_null() || body["version"].as_u64() == Some(0)),
        "source proof current version unsupported"
    );
    let inputs = ordered(body, "inputs")?;
    let outputs = ordered(body, "outputs")?;
    ensure!(
        inputs.len() == transaction.inputs.len() && outputs.len() == transaction.outputs.len(),
        "source proof body counts differ"
    );
    let payload = bytea(&body["payload"], MAX_SOURCE_BYTES)?;
    ensure!(
        transaction.payload == payload && native_chat_payload(&hex(&payload)),
        "source proof private payload differs"
    );
    for (source, input) in inputs.iter().zip(&transaction.inputs) {
        ensure!(
            bytea(&source["previous_outpoint_hash"], 32)?.as_slice()
                == input.previous_outpoint.transaction_id.as_bytes()
                && uint(&source["previous_outpoint_index"])?
                    == u64::from(input.previous_outpoint.index),
            "source proof input outpoint differs"
        );
        let signature = if source["signature_script"].is_null() {
            Vec::new()
        } else {
            bytea(&source["signature_script"], MAX_SCRIPT_BYTES)?
        };
        ensure!(
            signature == input.signature_script,
            "source proof retained input signature differs"
        );
    }
    for (source, output) in outputs.iter().zip(&transaction.outputs) {
        ensure!(
            uint(&source["amount"])? == output.value
                && bytea(&source["script_public_key"], MAX_SCRIPT_BYTES)?
                    == output.script_public_key.script(),
            "source proof output differs"
        );
    }
    // All current transaction clones happen after byte/count checks. Signature
    // validity comes from the configured included/accepted spender, not v0 ID.
    ensure!(
        funds_transaction_id(transaction)?.as_slice() == id,
        "source proof current SDK ID differs"
    );
    Ok(transaction.clone())
}

fn projection(
    body: &Value,
    id: &[u8],
    transaction: &RpcTransaction,
    parent: &RpcTransaction,
    network: &str,
) -> Result<HistoryTx> {
    let source_inputs = ordered(body, "inputs")?;
    let first = transaction
        .inputs
        .first()
        .context("source proof input0 missing")?;
    ensure!(
        funds_transaction_id(parent)?.as_slice()
            == first.previous_outpoint.transaction_id.as_bytes(),
        "source proof parent ID differs"
    );
    let funding = parent
        .outputs
        .get(first.previous_outpoint.index as usize)
        .context("source proof funding output missing")?;
    let sender =
        script_address(funding, network)?.context("source proof standard sender missing")?;
    if !source_inputs[0]["previous_outpoint_script"].is_null() {
        ensure!(
            bytea(
                &source_inputs[0]["previous_outpoint_script"],
                MAX_SCRIPT_BYTES
            )? == funding.script_public_key.script(),
            "source proof resolved input script conflict"
        );
    }
    if !source_inputs[0]["previous_outpoint_amount"].is_null() {
        ensure!(
            uint(&source_inputs[0]["previous_outpoint_amount"])? == funding.value,
            "source proof resolved input amount conflict"
        );
    }
    let sources = ordered(body, "outputs")?;
    let mut standard = Vec::new();
    for (source, output) in sources.iter().zip(&transaction.outputs) {
        if let Some(address) = script_address(output, network)? {
            let claimed = source["script_public_key_address"]
                .as_str()
                .context("source proof retained output address missing")?;
            let prefix = configured_prefix(network)?.to_string();
            let claimed = if claimed.contains(':') {
                claimed.to_owned()
            } else {
                format!("{prefix}:{claimed}")
            };
            ensure!(claimed == address, "source proof output address conflict");
            standard.push((output.value, address));
        }
    }
    let (amount, receiver) = standard
        .iter()
        .find(|(_, address)| address != &sender)
        .or(standard.first())
        .context("source proof standard recipient missing")?
        .clone();
    Ok(HistoryTx {
        tx_id: hex(id),
        payload: hex(&transaction.payload),
        sender,
        receiver,
        amount,
        block_hash: hex(&bytea(&body["block_hash"], 32)?),
        block_time: uint(&body["block_time"])?,
        accepting_block: None,
        accepting_daa_score: None,
    })
}

#[derive(Clone)]
struct Snapshot {
    request: SourceBatch,
    id: Vec<u8>,
    body: Value,
    body_text: String,
    accepting: Option<Vec<u8>>,
    binding: Value,
    known: Option<JournalTx>,
    funding: Option<Value>,
}

fn known_projection(
    db: &TxKeyspace,
    request: &SourceBatch,
    id: &[u8],
) -> Result<Option<JournalTx>> {
    let config = "kasanova_shared_ingestion_config";
    let ledger = "kasanova_shared_ingestion";
    if !db.partition_exists(config) && !db.partition_exists(ledger) {
        return Ok(None);
    }
    if !(db.partition_exists(config) && db.partition_exists(ledger)) {
        return Err(OperationalFailure.into());
    }
    let config = db.open_partition(config, PartitionCreateOptions::default())?;
    let ledger = db.open_partition(ledger, PartitionCreateOptions::default())?;
    let read = db.read_tx();
    if !(read
        .get(&config, b"network")?
        .is_some_and(|v| v.as_ref() == request.network.as_bytes())
        && read
            .get(&config, b"source_id")?
            .is_some_and(|v| v.as_ref() == request.source_id.as_bytes()))
    {
        return Err(AuthorityFailure.into());
    }
    let Some(raw) = read.get(&ledger, id)? else {
        return Ok(None);
    };
    if raw.len() > 2 * MAX_SOURCE_BYTES {
        return Err(OperationalFailure.into());
    }
    Ok(Some(
        serde_json::from_slice(raw.as_ref()).map_err(|_| OperationalFailure)?,
    ))
}

fn canonical(
    sql: &mut postgres::Transaction<'_>,
    request: &SourceBatch,
    id: &Vec<u8>,
) -> Result<(String, Option<Vec<u8>>)> {
    let revision = i64::try_from(request.transactions[0].revision)?;
    let limit = i32::try_from(MAX_SOURCE_BYTES)?;
    // Size predicate is in the fetch itself, so a concurrent replacement cannot
    // turn a passed precheck into an unbounded client JSON transfer/parse.
    let row=sql.query_opt("SELECT c.source_transaction::text,c.accepting_block FROM protocol_indexer.canonical c
        WHERE c.transaction_id=$1 AND c.revision=$2 AND c.ever_accepted
          AND octet_length(c.source_transaction::text)<=$3
          AND NOT EXISTS(SELECT 1 FROM protocol_indexer.pending p WHERE p.transaction_id=c.transaction_id AND p.acceptance_changed)
          AND ((c.accepting_block IS NULL AND NOT EXISTS(SELECT 1 FROM public.transactions_acceptances a WHERE a.transaction_id=c.transaction_id))
            OR EXISTS(SELECT 1 FROM public.transactions_acceptances a WHERE a.transaction_id=c.transaction_id AND a.block_hash=c.accepting_block))",
        &[id,&revision,&limit])?.context("source proof canonical state pending")?;
    Ok((row.get(0), row.get(1)))
}

fn parent_row(sql: &mut postgres::Transaction<'_>, id: &[u8]) -> Result<Value> {
    let id = id.to_vec();
    let limit = MAX_SOURCE_BYTES as i64;
    // Bound raw arrays/bytes before to_jsonb. The final text guard additionally
    // accounts for JSON keys/escaping/hex expansion before transfer or parsing.
    let row=sql.query_opt("SELECT CASE WHEN cardinality(t.inputs) BETWEEN 1 AND 1024
        AND cardinality(t.outputs) BETWEEN 1 AND 1024
        THEN CASE WHEN coalesce(octet_length(t.transaction_id),0)::bigint
          +coalesce(octet_length(t.hash),0)+coalesce(octet_length(t.block_hash),0)
          +coalesce(octet_length(t.payload),0)+coalesce(octet_length(t.subnetwork_id),0)
          +coalesce((SELECT sum(coalesce(octet_length(i.previous_outpoint_hash),0)::bigint
              +coalesce(octet_length(i.signature_script),0)+coalesce(octet_length(i.previous_outpoint_script),0)
              +coalesce(octet_length(i.covenant_id),0)+64) FROM unnest(t.inputs) i),0)
          +coalesce((SELECT sum(coalesce(octet_length(o.script_public_key),0)::bigint
              +coalesce(octet_length(o.script_public_key_address),0)+coalesce(octet_length(o.covenant_id),0)+64)
              FROM unnest(t.outputs) o),0)<=$2::bigint
        THEN CASE WHEN octet_length(to_jsonb(t)::text)<=$2::bigint THEN to_jsonb(t)::text ELSE NULL END ELSE NULL END ELSE NULL END
        FROM (
            SELECT * FROM public.transactions WHERE transaction_id=$1
            UNION ALL
            SELECT (f.body).* FROM protocol_indexer.chat_funding f
            WHERE f.transaction_id=$1 AND NOT EXISTS (
                SELECT 1 FROM public.transactions WHERE transaction_id=$1)
        ) t",&[&id,&limit])?
        .context("source proof parent source row missing")?;
    let raw: Option<String> = row.get(0);
    let raw = raw.context("source proof parent source size unsupported")?;
    ensure!(
        raw.len() <= MAX_SOURCE_BYTES,
        "source proof parent JSON bound"
    );
    Ok(serde_json::from_str(&raw)?)
}

fn snapshot(db: &TxKeyspace, request: SourceBatch) -> Result<Snapshot> {
    validate_request(&request)?;
    snapshot_from(
        db,
        request,
        Source::configured().map_err(|_| OperationalFailure)?,
    )
}

fn validate_request(request: &SourceBatch) -> Result<Vec<u8>> {
    ensure!(
        request.schema_version == 2
            && request.proof_kind == SOURCE_PROOF_KIND
            && request.transactions[0].revision > 0
            && super::shared_ingestion::journal_id(&request.source_id)
            && super::shared_ingestion::exact_network(&request.network),
        "source proof reference invalid"
    );
    transaction_id(&request.transactions[0].tx_id)
}

fn snapshot_from(db: &TxKeyspace, request: SourceBatch, mut source: Source) -> Result<Snapshot> {
    let id = validate_request(&request)?;
    let mut sql = source.client.build_transaction().read_only(true).start()?;
    sql.batch_execute("SET LOCAL statement_timeout='3s'; SET LOCAL lock_timeout='500ms'")?;
    mapping_identity(&mut sql, &source.binding, &request)?;
    let (body_text, accepting) = canonical(&mut sql, &request, &id)?;
    let body: Value = serde_json::from_str(&body_text)?;
    ensure!(
        bytea(&body["transaction_id"], 32)? == id,
        "source proof canonical row ID conflict"
    );
    ensure!(
        body.get("version").is_some()
            && (body["version"].is_null() || body["version"].as_u64() == Some(0)),
        "source proof current version unsupported"
    );
    ensure!(
        native_chat_payload(&hex(&bytea(&body["payload"], MAX_SOURCE_BYTES)?)),
        "source proof private payload required"
    );
    let known = known_projection(db, &request, &id)?;
    let funding = if known.is_none() {
        ensure!(
            accepting.is_some(),
            "source proof first import requires current acceptance"
        );
        ensure!(sql.query_opt("SELECT 1 FROM public.transactions_acceptances WHERE transaction_id=$1 AND block_hash=$2 AND NOT is_archive_seed",&[&id,&accepting.as_ref().unwrap()])?.is_some(),"source proof first import requires live acceptance");
        let inputs = ordered(&body, "inputs")?;
        Some(parent_row(
            &mut sql,
            &bytea(&inputs[0]["previous_outpoint_hash"], 32)?,
        )?)
    } else {
        None
    };
    sql.commit()?;
    Ok(Snapshot {
        request,
        id,
        body,
        body_text,
        accepting,
        binding: source.binding,
        known,
        funding,
    })
}

/// Certify the retained SQL mapping, not a new HTTP collector dependency.
/// Source::configured binds endpoint; source_identity binds instance/database,
/// network, journal and source revision. The connector independently retains
/// its hard live CLI/profile gate. First import also requires exact SDK IDs
/// and the current included/accepted spender; defaults never assert authority.
fn mapping_identity(
    sql: &mut postgres::Transaction<'_>,
    binding: &Value,
    request: &SourceBatch,
) -> Result<()> {
    let identity = source_identity(sql, binding, &request.network).map_err(|error| {
        if error.is::<SourceIdentityConflict>() {
            AuthorityFailure.into()
        } else {
            error
        }
    })?;
    if identity != request.source_id
        || binding["source_revision"].as_str() != Some(MAPPING_REVISION)
        || sql
            .query_one(
                "SELECT value FROM public.vars WHERE key='schema_version'",
                &[],
            )?
            .get::<_, String>(0)
            != "23"
    {
        return Err(AuthorityFailure.into());
    }
    Ok(())
}

fn cached_projection(snapshot: &Snapshot) -> Result<HistoryTx> {
    let old = snapshot
        .known
        .as_ref()
        .context("source proof imported projection missing")?;
    ensure!(
        old.revision <= snapshot.request.transactions[0].revision
            && old.transaction.tx_id == hex(&snapshot.id)
            && old.transaction.payload == hex(&bytea(&snapshot.body["payload"], MAX_SOURCE_BYTES)?),
        "source proof canonical imported body conflict"
    );
    // Keep the old private-import authority. This is NOT a new SDK/signature
    // claim about a legacy schema1 record, and never re-authorizes a sender.
    let outputs = ordered(&snapshot.body, "outputs")?;
    let mut standard = Vec::new();
    for output in outputs {
        let bytes = bytea(&output["script_public_key"], MAX_SCRIPT_BYTES)?;
        let rpc: kaspa_rpc_core::RpcTransactionOutput = serde_json::from_value(
            json!({"value":uint(&output["amount"])?,"scriptPublicKey":format!("0000{}",hex(&bytes)),"verboseData":null}),
        )?;
        if let Some(address) = script_address(&rpc, &snapshot.request.network)? {
            standard.push((rpc.value, address));
        }
    }
    let (amount, receiver) = standard
        .iter()
        .find(|(_, address)| address != &old.transaction.sender)
        .or(standard.first())
        .context("source proof canonical recipient missing")?;
    ensure!(
        *amount == old.transaction.amount && receiver == &old.transaction.receiver,
        "source proof canonical payment conflict"
    );
    Ok(old.transaction.clone())
}

async fn resolve(
    snapshot: Snapshot,
    configured: kaspa_wrpc_client::KaspaRpcClient,
    proof_rpc: super::shared_source_rpc::ProofRpc,
) -> Result<(Snapshot, HistoryTx, &'static str)> {
    let known = if snapshot.known.is_some() {
        Some(cached_projection(&snapshot).map_err(|_| AuthorityFailure)?)
    } else {
        None
    };
    let containing = hex(&bytea(&snapshot.body["block_hash"], 32)?);
    let containing_time = uint(&snapshot.body["block_time"])?;
    let changed_containing = known
        .as_ref()
        .is_none_or(|old| old.block_hash != containing || old.block_time != containing_time);
    let accepted = snapshot.accepting.as_ref().map(|v| hex(v));
    let needs_header = accepted.is_some()
        && known
            .as_ref()
            .is_none_or(|old| old.accepting_block != accepted || old.accepting_daa_score.is_none());
    if known.is_some() && !changed_containing && !needs_header {
        let mut transaction = known.unwrap();
        if accepted.is_none() {
            transaction.accepting_block = None;
            transaction.accepting_daa_score = None;
        }
        return Ok((snapshot, transaction, "existing-native-projection"));
    }
    let network = snapshot.request.network.clone();
    let work = snapshot.clone();
    let transaction = proof_rpc
        .run(&configured, &network, move |rpc| async move {
            use kaspa_rpc_core::api::rpc::RpcApi;
            let info = rpc.get_server_info().await?;
            if info.network_id.to_string() != work.request.network {
                return Err(AuthorityFailure.into());
            }
            ensure!(info.is_synced, "source proof node unsynchronized");
            let mut result = if changed_containing {
                let block = rpc.get_block(containing.parse()?, true).await?;
                let current = current_transaction(&work.body, &work.id, &block)?;
                if let Some(known) = known {
                    let mut known = known;
                    known.block_hash = containing;
                    known.block_time = containing_time;
                    known
                } else {
                    let parent_id = current.inputs[0]
                        .previous_outpoint
                        .transaction_id
                        .as_bytes();
                    let parent = retained_parent(
                        work.funding
                            .as_ref()
                            .context("source proof parent missing")?,
                        &parent_id,
                    )?;
                    projection(
                        &work.body,
                        &work.id,
                        &current,
                        &parent,
                        &work.request.network,
                    )?
                }
            } else {
                known.context("source proof existing projection missing")?
            };
            if let Some(accepting) = work.accepting.as_ref() {
                let block = rpc.get_block(hex(accepting).parse()?, false).await?;
                ensure!(
                    block.header.hash.as_bytes().as_slice() == accepting.as_slice(),
                    "source proof accepting header differs"
                );
                result.accepting_block = Some(hex(accepting));
                result.accepting_daa_score = Some(block.header.daa_score);
            } else {
                result.accepting_block = None;
                result.accepting_daa_score = None;
            }
            Ok(result)
        })
        .await?;
    let origin = if snapshot.known.is_some() {
        "existing-native-projection"
    } else {
        "current-node-and-retained-parent-id"
    };
    Ok((snapshot, transaction, origin))
}

fn apply_fenced(
    state: &super::export::ExportApi,
    snapshot: &Snapshot,
    transaction: HistoryTx,
) -> Result<super::shared_ingestion::JournalResult> {
    apply_fenced_from(
        state,
        snapshot,
        transaction,
        Source::configured().map_err(|_| OperationalFailure)?,
    )
}

fn apply_fenced_from(
    state: &super::export::ExportApi,
    snapshot: &Snapshot,
    transaction: HistoryTx,
    mut source: Source,
) -> Result<super::shared_ingestion::JournalResult> {
    let _guard = state
        .shared_ingestion_lock
        .lock()
        .map_err(|_| anyhow::anyhow!("source proof import lock unavailable"))?;
    if source.binding != snapshot.binding {
        return Err(AuthorityFailure.into());
    }
    let mut sql = source.client.build_transaction().read_only(true).start()?;
    sql.batch_execute("SET LOCAL statement_timeout='3s'; SET LOCAL lock_timeout='500ms'")?;
    mapping_identity(&mut sql, &source.binding, &snapshot.request)?;
    let (body, accepting) = canonical(&mut sql, &snapshot.request, &snapshot.id)?;
    ensure!(
        body == snapshot.body_text && accepting == snapshot.accepting,
        "source proof canonical revision/body changed during work"
    );
    sql.commit()?;
    let batch = JournalBatch {
        schema_version: 1,
        source_id: snapshot.request.source_id.clone(),
        network: snapshot.request.network.clone(),
        transactions: vec![JournalTx {
            revision: snapshot.request.transactions[0].revision,
            transaction,
        }],
        notification: snapshot.request.notification,
    };
    // SQL/native remain separate databases. A later capture can supersede this
    // fenced snapshot; monotonic native revisions + final Python fence retain
    // that new durable job. Do not claim cross-database atomic acceptance.
    if batch.notification {
        super::shared_notifications::notify_with_source(
            &state.tx_keyspace,
            &batch.network,
            &batch,
            state.shared_push_tx.as_ref(),
            &mut source,
        )
    } else {
        super::shared_ingestion::apply_batch(&state.tx_keyspace, &batch.network, &batch)
    }
}

pub(super) async fn import_source(
    state: super::export::ExportApi,
    headers: axum::http::HeaderMap,
    request: SourceBatch,
) -> axum::response::Response {
    use axum::{Json, http::StatusCode, response::IntoResponse};
    let configured = std::env::var("KASANOVA_SHARED_NETWORK").unwrap_or_default();
    let native = std::env::var("NETWORK_TYPE").unwrap_or_default();
    let secret = std::env::var("KASANOVA_SHARED_INGEST_TOKEN").unwrap_or_default();
    if std::env::var("KASANOVA_SHARED_INGESTION_ENABLED").as_deref() != Ok("true")
        || !super::shared_ingestion::exact_network(&configured)
        || !super::shared_ingestion::network_matches(&native, &configured)
        || !super::shared_ingestion::authorized(&headers, &secret)
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"shared ingestion is disabled or unauthorized"})),
        )
            .into_response();
    }
    if request.network != configured {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"source_authority_conflict"})),
        )
            .into_response();
    }
    let acknowledgement = json!({"proof_kind":request.proof_kind,"source_id":request.source_id,"network":request.network,"transactions":[{"revision":request.transactions[0].revision,"tx_id":request.transactions[0].tx_id}]});
    let db = state.tx_keyspace.clone();
    let prepared = tokio::task::spawn_blocking(move || snapshot(&db, request)).await;
    let result = async {
        let snapshot = prepared.context("source proof preparation task failed")??;
        let configured = state
            .source_rpc
            .as_ref()
            .context("source proof configured node unavailable")?
            .clone();
        let (snapshot, transaction, origin) =
            resolve(snapshot, configured, state.source_proof_rpc.clone()).await?;
        let validated_at_ms = wall_millis().map_err(|_| OperationalFailure)?;
        let tx_id = snapshot.request.transactions[0].tx_id.clone();
        let revision = snapshot.request.transactions[0].revision;
        let result =
            tokio::task::spawn_blocking(move || apply_fenced(&state, &snapshot, transaction))
                .await
                .context("source proof native task failed")??;
        let native_result_at_ms = wall_millis().map_err(|_| OperationalFailure)?;
        tracing::info!(proof_kind=SOURCE_PROOF_KIND,origin,transaction_id=%tx_id,revision,
            validated_at_ms,native_result_at_ms,applied=result.applied,duplicates=result.duplicates,stale=result.stale,
            "Shared chat source proof result");
        Ok::<_, anyhow::Error>((result, origin, validated_at_ms, native_result_at_ms))
    }
    .await;
    match result {
        Ok((result, origin, validated_at_ms, native_result_at_ms)) => (
            StatusCode::OK,
            Json(
                json!({"applied":result.applied,"duplicates":result.duplicates,"stale":result.stale,
            "source_proof":acknowledgement,"source_proof_origin":origin,
            "source_proof_validated_at_ms":validated_at_ms,"native_result_at_ms":native_result_at_ms}),
            ),
        )
            .into_response(),
        Err(error) if error.is::<AuthorityFailure>() => (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"source_authority_conflict"})),
        )
            .into_response(),
        Err(error)
            if error.is::<OperationalFailure>()
                || error.is::<postgres::Error>()
                || error.is::<fjall::Error>()
                || error.is::<tokio::task::JoinError>() =>
        {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"source_proof_operational_failure"})),
            )
                .into_response()
        }
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"source_proof_pending","reason":pending_code(&error)})),
        )
            .into_response(),
    }
}

#[cfg(test)]
#[path = "shared_source_proof_tests.rs"]
mod sql_tests;

#[cfg(test)]
mod tests {
    use super::*;
    fn parent() -> (Value, Vec<u8>) {
        let id = "0fb0a560fb9cb553fb005c9b7a826f00de7aab27eb84ff6313b1f6b7131a499c";
        let body = json!({"transaction_id":format!("\\x{id}"),"version":null,"payload":null,"subnetwork_id":null,
            "inputs":[{"index":0,"previous_outpoint_hash":"\\x55eb2428d4d4610bf26c16535b815ebd1347e367c3cfe210744d8ab4ee273b3b",
                "previous_outpoint_index":0,"signature_script":null,"compute_budget":null,"covenant_id":null}],
            "outputs":[{"index":0,"amount":99783880,
                "script_public_key":"\\x20b736ec7820b077f71daee7dae1b62d910983f25b11ff7fb87a79caa2e37d264fac",
                "covenant_id":null,"covenant_authorizing_input":null}]});
        (body, bytea(&Value::String(format!("\\x{id}")), 32).unwrap())
    }
    #[test]
    fn exact_pruned_parent_matches_owning_sdk_without_signature_claim() -> Result<()> {
        let (body, id) = parent();
        let tx = retained_parent(&body, &id)?;
        assert_eq!(tx.outputs[0].value, 99783880);
        assert_eq!(tx.outputs[0].script_public_key.version(), 0);
        assert_eq!(tx.outputs[0].script_public_key.script().len(), 34);
        assert!(tx.inputs[0].signature_script.is_empty());
        Ok(())
    }
    #[test]
    fn wrong_output_and_nonzero_missing_defaults_fail_closed() {
        let (body, id) = parent();
        let mut bad = body.clone();
        bad["outputs"][0]["amount"] = 99783881u64.into();
        assert!(retained_parent(&bad, &id).is_err());
        let mut bad = body.clone();
        bad["outputs"][0]["script_public_key"] = Value::String("\\x00".into());
        assert!(retained_parent(&bad, &id).is_err());
        let mut bad = body.clone();
        bad["version"] = 1u64.into();
        assert!(retained_parent(&bad, &id).is_err());
        let mut bad = body.clone();
        bad["inputs"][0]["previous_outpoint_index"] = 1u64.into();
        assert!(retained_parent(&bad, &id).is_err());
        let mut bad = body;
        bad["payload"] = Value::String("\\x00".into());
        assert!(retained_parent(&bad, &id).is_err());
    }
    #[test]
    fn malformed_and_oversized_rows_reject_before_vector_decode() {
        let (body, id) = parent();
        for value in [json!(-1), json!(1.5), json!("0"), Value::Null] {
            let mut bad = body.clone();
            bad["outputs"][0]["amount"] = value;
            assert!(retained_parent(&bad, &id).is_err());
        }
        let mut bad = body.clone();
        bad["outputs"][0]["script_public_key"] =
            Value::String(format!("\\x{}", "00".repeat(MAX_SCRIPT_BYTES + 1)));
        assert!(retained_parent(&bad, &id).is_err());
        let mut bad = body.clone();
        bad["outputs"] = Value::Array(vec![body["outputs"][0].clone(); MAX_ROWS + 1]);
        assert!(retained_parent(&bad, &id).is_err());
        let mut bad = body.clone();
        bad["outputs"]
            .as_array_mut()
            .unwrap()
            .push(body["outputs"][0].clone());
        assert!(retained_parent(&bad, &id).is_err());
        let mut bad = body.clone();
        bad["outputs"][0]["index"] = 1u64.into();
        assert!(retained_parent(&bad, &id).is_err());
        let mut bad = body;
        bad.as_object_mut().unwrap().remove("version");
        assert!(retained_parent(&bad, &id).is_err());
    }
    #[test]
    fn source_reference_shape_is_strict_and_single_item() {
        let request = json!({"schema_version":2,"proof_kind":SOURCE_PROOF_KIND,"source_id":"source","network":"mainnet","transactions":[{"revision":1,"tx_id":"ab".repeat(32)}]});
        assert!(serde_json::from_value::<SourceBatch>(request.clone()).is_ok());
        let mut bad = request.clone();
        bad["transactions"][0]["sender"] = "injected".into();
        assert!(serde_json::from_value::<SourceBatch>(bad).is_err());
        let mut bad = request.clone();
        bad["transactions"]
            .as_array_mut()
            .unwrap()
            .push(request["transactions"][0].clone());
        assert!(serde_json::from_value::<SourceBatch>(bad).is_err());
        let mut bad = request;
        bad["transactions"][0]["revision"] = json!(-1);
        assert!(serde_json::from_value::<SourceBatch>(bad).is_err());
    }

    #[test]
    fn current_sdk_inclusion_and_funding_projection_preserve_exact_fields_on_both_networks()
    -> Result<()> {
        use kaspa_rpc_core::{RpcHeader, RpcTransactionVerboseData};
        let (parent_body, parent_id) = parent();
        let parent = retained_parent(&parent_body, &parent_id)?;
        let script = format!("20{}ac", "03".repeat(32));
        let mut transaction: RpcTransaction = serde_json::from_value(json!({"version":0,
            "inputs":[{"previousOutpoint":{"transactionId":hex(&parent_id),"index":0},"signatureScript":"","sequence":0,"sigOpCount":0,"verboseData":null}],
            "outputs":[{"value":20000000,"scriptPublicKey":format!("0000{script}"),"verboseData":null}],
            "lockTime":0,"subnetworkId":"00".repeat(20),"gas":0,"payload":hex(b"ciph_msg:1:handshake:sealed"),"mass":0,"verboseData":null}))?;
        let id = funds_transaction_id(&transaction)?;
        transaction.verbose_data = Some(RpcTransactionVerboseData {
            transaction_id: hex(&id).parse()?,
            hash: Default::default(),
            compute_mass: 0,
            block_hash: Default::default(),
            block_time: 2000,
        });
        let block = RpcBlock {
            header: RpcHeader {
                hash: Default::default(),
                version: 1,
                parents_by_level: vec![],
                hash_merkle_root: Default::default(),
                accepted_id_merkle_root: Default::default(),
                utxo_commitment: Default::default(),
                timestamp: 2000,
                bits: 0,
                nonce: 0,
                daa_score: 55,
                blue_work: Default::default(),
                blue_score: 0,
                pruning_point: Default::default(),
            },
            transactions: vec![transaction],
            verbose_data: None,
        };
        for network in ["mainnet", "testnet-10"] {
            let receiver = script_address(&block.transactions[0].outputs[0], network)?.unwrap();
            let body = json!({"transaction_id":format!("\\x{}",hex(&id)),"version":null,"payload":format!("\\x{}",hex(b"ciph_msg:1:handshake:sealed")),
                "block_hash":format!("\\x{}","00".repeat(32)),"block_time":2000,
                "inputs":[{"index":0,"previous_outpoint_hash":format!("\\x{}",hex(&parent_id)),"previous_outpoint_index":0,"signature_script":null}],
                "outputs":[{"index":0,"amount":20000000,"script_public_key":format!("\\x{script}"),"script_public_key_address":receiver}]});
            let current = current_transaction(&body, &id, &block)?;
            let projected = projection(&body, &id, &current, &parent, network)?;
            assert_eq!(projected.receiver, receiver);
            assert_eq!(projected.amount, 20000000);
            assert_eq!(
                projected.sender,
                script_address(&parent.outputs[0], network)?.unwrap()
            );
            assert_eq!(projected.payload, hex(b"ciph_msg:1:handshake:sealed"));
            for field in ["payload", "block_time", "outputs", "inputs"] {
                let mut changed = body.clone();
                match field {
                    "payload" => changed[field] = "\\x00".into(),
                    "block_time" => changed[field] = 2001u64.into(),
                    "outputs" => changed[field][0]["amount"] = 20000001u64.into(),
                    _ => changed[field][0]["previous_outpoint_index"] = 1u64.into(),
                }
                assert!(current_transaction(&changed, &id, &block).is_err());
            }
            let mut changed = block.clone();
            changed.transactions[0].outputs[0].script_public_key =
                kaspa_rpc_core::RpcScriptPublicKey::from_vec(
                    1,
                    block.transactions[0].outputs[0]
                        .script_public_key
                        .script()
                        .to_vec(),
                );
            assert!(
                current_transaction(&body, &id, &changed).is_err(),
                "current SDK ID binds absent source script version"
            );
            let mut changed = body;
            changed["inputs"][0]["previous_outpoint_script"] = "\\x00".into();
            assert!(projection(&changed, &id, &current, &parent, network).is_err());
        }
        Ok(())
    }

    #[test]
    fn missing_material_fields_and_unretained_nondefault_values_fail_closed() -> Result<()> {
        let (body, id) = parent();
        for field in [
            "transaction_id",
            "version",
            "payload",
            "subnetwork_id",
            "inputs",
            "outputs",
        ] {
            let mut changed = body.clone();
            changed.as_object_mut().unwrap().remove(field);
            assert!(retained_parent(&changed, &id).is_err(), "missing {field}");
        }
        for (rows, fields) in [
            (
                "inputs",
                vec!["index", "previous_outpoint_hash", "previous_outpoint_index"],
            ),
            ("outputs", vec!["index", "amount", "script_public_key"]),
        ] {
            for field in fields {
                let mut changed = body.clone();
                changed[rows][0].as_object_mut().unwrap().remove(field);
                assert!(
                    retained_parent(&changed, &id).is_err(),
                    "missing {rows}.{field}"
                );
            }
        }
        let actual = retained_parent(&body, &id)?;
        for field in ["sequence", "lock_time", "gas", "script_version"] {
            let mut changed = actual.clone();
            match field {
                "sequence" => changed.inputs[0].sequence = 1,
                "lock_time" => changed.lock_time = 1,
                "gas" => changed.gas = 1,
                _ => {
                    changed.outputs[0].script_public_key =
                        kaspa_rpc_core::RpcScriptPublicKey::from_vec(
                            1,
                            changed.outputs[0].script_public_key.script().to_vec(),
                        )
                }
            }
            let changed_id = funds_transaction_id(&changed)?;
            assert_ne!(changed_id.as_slice(), id.as_slice(), "SDK binds {field}");
            let mut retained = body.clone();
            retained["transaction_id"] = format!("\\x{}", hex(&changed_id)).into();
            assert!(
                retained_parent(&retained, &changed_id).is_err(),
                "nondefault {field} cannot be inferred"
            );
        }
        Ok(())
    }
}
