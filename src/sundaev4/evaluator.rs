//! Local UPLC evaluation using uplc-turbo.
//!
//! Evaluates each script in a scoop transaction to determine actual ExUnits
//! consumed, enabling realistic budgeting instead of over-provisioning.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use pallas_crypto::hash::Hasher;
use pallas_primitives::conway::{self, RedeemerTag, RedeemersKey, TransactionOutput};
use pallas_primitives::{ExUnits, Hash, PlutusData};
use tracing::warn;

use crate::cardano_types;

/// The protocol version the UPLC decoder gates builtins against.
///
/// The decoder refuses a builtin the given (plutus version, protocol
/// version) pair does not admit, so this has to match the chain we build
/// for or a valid script is rejected locally. Protocol 11 is what admits
/// the Value builtins -- `lookup_value` (`LookupCoin`), `un_value_data`
/// (`UnValueData`) and the rest of batch 6 -- and `drop_list`, all of
/// which the vault and the modules use today. Preview's own V3 cost model
/// in `config/preview-v4.json` carries 350 entries, which is the batch-6
/// model, so the chain admits them and so do we.
const PROTOCOL_VERSION: amaru_kernel::cardano::protocol_version::ProtocolVersion =
    amaru_kernel::cardano::protocol_version::PROTOCOL_VERSION_11;
use crate::sundaev4::script_context::{
    self, Credential, DatumOption, OutputReference, ResolvedTxOut, ScriptPurpose,
};

/// Decoded FLAT script bytes keyed by script hash.
pub struct ScriptStore {
    /// hash → (FLAT bytes, plutus language version 1/2/3).
    scripts: BTreeMap<Hash<28>, (Vec<u8>, u8)>,
}

impl ScriptStore {
    /// Build a ScriptStore from reference UTxO outputs.
    ///
    /// Extracts PlutusV3 scripts from `script_ref` fields, computes their
    /// script hashes, and CBOR-unwraps to get FLAT-encoded UPLC bytes.
    ///
    /// Pallas decodes the outer CBOR bytestring of `PlutusScript`, but Cardano
    /// scripts are double-wrapped: `bytes(bytes(FLAT))`. So `as_ref()` gives us
    /// the inner CBOR bytestring (used for hashing), and we unwrap once more to
    /// get the raw FLAT bytes for the evaluator.
    pub fn from_ref_utxos(
        ref_utxo_outputs: &BTreeMap<
            cardano_types::TransactionInput,
            cardano_types::TransactionOutput,
        >,
    ) -> Result<Self> {
        let mut store = BTreeMap::new();
        for txo in ref_utxo_outputs.values() {
            if let Some(cardano_types::ScriptRef::PlutusV3(script)) = &txo.script_ref {
                let script_cbor: &[u8] = script.as_ref();
                // PlutusV3 script hash = blake2b_224(0x03 || script_cbor)
                let mut preimage = Vec::with_capacity(1 + script_cbor.len());
                preimage.push(0x03);
                preimage.extend_from_slice(script_cbor);
                let hash: Hash<28> = Hasher::<224>::hash(&preimage);
                // CBOR unwrap: handles both definite and indefinite-length bytestrings
                let flat_bytes = cbor_unwrap_bytes(script_cbor).with_context(|| {
                    format!("CBOR unwrap failed for script {}", hex::encode(hash))
                })?;
                store.insert(hash, (flat_bytes, 3));
            }
        }
        Ok(ScriptStore { scripts: store })
    }

    /// Insert a script with an explicit language version (Butane's deployed
    /// validators are a V2/V3 mix; their bytes come from the verified
    /// deployment artifact, not chain-indexed ref UTxOs).
    pub fn insert_with_version(&mut self, script_cbor: &[u8], version: u8) -> Result<Hash<28>> {
        let mut preimage = Vec::with_capacity(1 + script_cbor.len());
        preimage.push(version);
        preimage.extend_from_slice(script_cbor);
        let hash: Hash<28> = Hasher::<224>::hash(&preimage);
        let flat_bytes = cbor_unwrap_bytes(script_cbor)
            .with_context(|| format!("CBOR unwrap failed for script {}", hex::encode(hash)))?;
        self.scripts.insert(hash, (flat_bytes, version));
        Ok(hash)
    }

    /// Serve the script stored under `existing` also under `alias`. Tests
    /// use it to stand up a second version of a module (a second hash of one
    /// kind) without a second compiled script.
    #[cfg(test)]
    pub fn alias(&mut self, existing: &Hash<28>, alias: Hash<28>) -> Result<()> {
        let script = self
            .scripts
            .get(existing)
            .cloned()
            .with_context(|| format!("no script {} to alias", hex::encode(existing)))?;
        self.scripts.insert(alias, script);
        Ok(())
    }

    /// Build a ScriptStore from a Blueprint's compiled code.
    ///
    /// For each validator with `compiled_code`, hex-decodes the script CBOR,
    /// computes the PlutusV3 hash, and CBOR-unwraps to FLAT bytes.
    /// This bypasses the need to index reference UTxOs from the chain.
    /// Build from blueprint compiled code. Used by test harness.
    // Not actually dead: feature `bench` uses it. But features are
    // crate-wide, so the scooper binary compiles it too, never calls it,
    // and would trip `clippy --all-features -D warnings` in CI.
    #[cfg(any(test, feature = "bench"))]
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn from_blueprint(blueprint: &crate::blueprint::Blueprint) -> Result<Self> {
        let mut store = BTreeMap::new();
        for validator in &blueprint.validators {
            if let Some(code_hex) = &validator.compiled_code {
                let script_cbor = hex::decode(code_hex).with_context(|| {
                    format!("invalid hex in compiled_code for '{}'", validator.title)
                })?;
                // PlutusV3 script hash = blake2b_224(0x03 || script_cbor)
                let mut preimage = Vec::with_capacity(1 + script_cbor.len());
                preimage.push(0x03);
                preimage.extend_from_slice(&script_cbor);
                let hash: Hash<28> = Hasher::<224>::hash(&preimage);
                // CBOR unwrap to get FLAT bytes
                let flat_bytes = cbor_unwrap_bytes(&script_cbor).with_context(|| {
                    format!(
                        "CBOR unwrap failed for '{}' ({})",
                        validator.title,
                        hex::encode(hash)
                    )
                })?;
                store.insert(hash, (flat_bytes, 3));
            }
        }
        Ok(ScriptStore { scripts: store })
    }

    pub fn get_with_version(&self, hash: &Hash<28>) -> Option<(&[u8], u8)> {
        self.scripts.get(hash).map(|(v, ver)| (v.as_slice(), *ver))
    }
}

/// Unwrap a CBOR bytestring, handling both definite and indefinite-length encoding.
///
/// Large Cardano scripts are often encoded as indefinite-length (chunked) CBOR
/// bytestrings which `minicbor::decode::<Vec<u8>>` doesn't handle.
fn cbor_unwrap_bytes(data: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = minicbor::Decoder::new(data);
    match decoder.datatype()? {
        minicbor::data::Type::Bytes => Ok(decoder.bytes()?.to_vec()),
        minicbor::data::Type::BytesIndef => {
            let mut result = Vec::new();
            for chunk in decoder.bytes_iter()? {
                result.extend_from_slice(chunk?);
            }
            Ok(result)
        }
        t => bail!("expected CBOR bytes, got {:?}", t),
    }
}

/// Result of evaluating all scripts in a transaction.
pub struct EvalResult {
    pub budgets: Vec<(RedeemersKey, ExUnits)>,
}

/// Information about a script eval failure that the caller can persist to
/// disk later (after confirming the tx made it on chain) for offline
/// comparison against the chain's view of the same context. Populated by
/// `evaluate_scoop_tx` via its optional `failure_capture` out-param.
pub struct FailedScriptContext {
    pub script_hash: Hash<28>,
    pub redeemer_key: RedeemersKey,
    pub context_cbor: Vec<u8>,
    /// Not read: callers surface the same message from the `Err` value.
    #[expect(dead_code)]
    pub error: String,
}

/// Mainnet's per-tx execution limits (protocol parameters): the default
/// tx limits and script budget (production passes
/// `ScooperExecution::script_budget`).
pub const SCRIPT_BUDGET: ExUnits = ExUnits {
    mem: 16_500_000,
    steps: 10_000_000_000,
};

/// Evaluate all scripts in a scoop transaction locally.
///
/// For each redeemer, builds the appropriate ScriptContext, looks up the script,
/// applies CIP-0069 convention (single argument for V3), and evaluates it
/// under `script_budget`.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_scoop_tx(
    tx_body: &conway::PseudoTransactionBody<TransactionOutput>,
    redeemers: &[(RedeemersKey, PlutusData, ExUnits)],
    resolved_inputs: &BTreeMap<cardano_types::TransactionInput, ResolvedTxOut>,
    resolved_ref_inputs: &BTreeMap<cardano_types::TransactionInput, ResolvedTxOut>,
    scripts: &ScriptStore,
    cost_model: &[i64],
    // PlutusV2 cost model — required only when the store contains V2
    // scripts referenced by this tx's redeemers (Butane legs).
    cost_model_v2: Option<&[i64]>,
    tx_hash: Hash<32>,
    slot_config: &crate::sundaev4::types::SlotConfig,
    failure_capture: Option<&mut Option<FailedScriptContext>>,
    script_budget: ExUnits,
) -> Result<EvalResult> {
    use amaru_kernel::cardano::plutus_version::PlutusVersion;
    use uplc_turbo::arena::Arena;
    use uplc_turbo::binder::DeBruijn;
    use uplc_turbo::data::PlutusData as UplcPlutusData;
    use uplc_turbo::machine::{CostModel, ExBudget};
    use uplc_turbo::term::Term;

    let redeemer_pairs: Vec<(RedeemersKey, PlutusData)> =
        redeemers.iter().map(|(k, d, _)| (k.clone(), d.clone())).collect();

    let mut budgets = Vec::new();

    for (key, redeemer_data, _ex_units) in redeemers {
        // Determine which script to run and build the ScriptPurpose
        let (script_hash, purpose) = resolve_script_and_purpose(key, tx_body, resolved_inputs)?;

        // Look up FLAT script bytes + language
        let (flat_bytes, version) = scripts
            .get_with_version(&script_hash)
            .with_context(|| format!("script {} not found in store", hex::encode(script_hash)))?;

        // Evaluate in a fresh arena (16MB stack not needed for single-threaded)
        let arena = Arena::new();

        // Decode FLAT script.
        //
        // The decoder gates builtins on (plutus version, protocol version).
        // `PROTOCOL_VERSION` is what the chain we build for admits; see its
        // definition for why it is 11.
        let plutus_version = if version == 2 {
            PlutusVersion::V2
        } else {
            PlutusVersion::V3
        };
        let (program, _remainder) = uplc_turbo::flat::decode::<DeBruijn>(
            &arena,
            flat_bytes,
            plutus_version,
            PROTOCOL_VERSION,
        )
        .map_err(|e| anyhow::anyhow!("FLAT decode failed for {}: {e}", hex::encode(script_hash)))?;

        // Build the version-appropriate context and argument list. V3 takes
        // one argument (the full ScriptContext, redeemer embedded); V2 takes
        // (datum,) redeemer, context as separate arguments.
        let budget = ExBudget {
            cpu: script_budget.steps as i64,
            mem: script_budget.mem as i64,
        };
        let (context_cbor, result) = if version == 3 {
            let context_cbor = script_context::build_script_context(
                tx_body,
                &redeemer_pairs,
                resolved_inputs,
                resolved_ref_inputs,
                tx_hash,
                &purpose,
                redeemer_data,
                slot_config,
            );
            let context_pd = UplcPlutusData::from_cbor(&arena, &context_cbor)
                .map_err(|e| anyhow::anyhow!("context CBOR decode failed: {e}"))?;
            // CIP-0069: V3 validators receive a single argument
            let applied = program.apply(&arena, Term::data(&arena, context_pd));
            let result = applied.eval(
                &arena,
                CostModel::new(PlutusVersion::V3, PROTOCOL_VERSION, cost_model),
                budget,
            );
            (context_cbor, result)
        } else if version == 2 {
            let cm2 = cost_model_v2.with_context(|| {
                format!(
                    "script {} is PlutusV2 but no V2 cost model is configured \
                     (execution.plutus-v2-cost-model)",
                    hex::encode(script_hash),
                )
            })?;
            let context_cbor = script_context::build_script_context_v2(
                tx_body,
                &redeemer_pairs,
                resolved_inputs,
                resolved_ref_inputs,
                tx_hash,
                &purpose,
                slot_config,
            );
            let context_pd = UplcPlutusData::from_cbor(&arena, &context_cbor)
                .map_err(|e| anyhow::anyhow!("V2 context CBOR decode failed: {e}"))?;
            let redeemer_cbor = minicbor::to_vec(redeemer_data).expect("CBOR encode redeemer");
            let redeemer_pd = UplcPlutusData::from_cbor(&arena, &redeemer_cbor)
                .map_err(|e| anyhow::anyhow!("redeemer CBOR decode failed: {e}"))?;
            // V2 argument order: [datum (spending only),] redeemer, context.
            let mut applied = program;
            if let script_context::ScriptPurpose::Spending(_, Some(datum)) = &purpose {
                let datum_cbor = minicbor::to_vec(datum).expect("CBOR encode datum");
                let datum_pd = UplcPlutusData::from_cbor(&arena, &datum_cbor)
                    .map_err(|e| anyhow::anyhow!("datum CBOR decode failed: {e}"))?;
                applied = applied.apply(&arena, Term::data(&arena, datum_pd));
            }
            let applied = applied
                .apply(&arena, Term::data(&arena, redeemer_pd))
                .apply(&arena, Term::data(&arena, context_pd));
            let result = applied.eval(
                &arena,
                CostModel::new(PlutusVersion::V2, PROTOCOL_VERSION, cm2),
                budget,
            );
            (context_cbor, result)
        } else {
            bail!("PlutusV{version} scripts are not supported by the evaluator");
        };

        match result.term {
            Ok(_) => {
                let consumed = ExUnits {
                    mem: result.info.consumed_budget.mem.max(0) as u64,
                    steps: result.info.consumed_budget.cpu.max(0) as u64,
                };
                budgets.push((key.clone(), consumed));
            }
            Err(e) => {
                // Log any trace output
                warn!(script = %hex::encode(script_hash), n_logs = result.info.logs.len(), "script eval failed; emitting any traces");
                for log in &result.info.logs {
                    warn!(script = %hex::encode(script_hash), "trace: {log}");
                }
                // The traces name the failing check when the validator kept
                // them (Indigo's orderbook does); carry them in the error so
                // tests and operators see the reason, not just the fact.
                let traces = if result.info.logs.is_empty() {
                    String::new()
                } else {
                    format!("; traces: {:?}", result.info.logs)
                };
                let err_msg = format!(
                    "script {} ({:?}[{}]) evaluation failed: {e:?}{traces}",
                    hex::encode(script_hash),
                    key.tag,
                    key.index,
                );
                // Stash the context bytes for the caller to persist *only* if
                // the tx ends up on chain. Writing here unconditionally would
                // spam /tmp with binary-search candidates that never submit.
                if let Some(slot) = failure_capture {
                    *slot = Some(FailedScriptContext {
                        script_hash,
                        redeemer_key: key.clone(),
                        context_cbor: context_cbor.clone(),
                        error: err_msg.clone(),
                    });
                }
                bail!(err_msg);
            }
        }
    }

    Ok(EvalResult { budgets })
}

/// Write the V3 ScriptContext this evaluator builds for every redeemer of a
/// tx to `/tmp/ctx-<tx>-<purpose><index>.cbor`, for diffing against the
/// context the node builds for the same tx. Returns the paths written.
#[allow(clippy::too_many_arguments)]
pub fn dump_script_contexts(
    tx_body: &conway::PseudoTransactionBody<TransactionOutput>,
    redeemers: &[(RedeemersKey, PlutusData, ExUnits)],
    resolved_inputs: &BTreeMap<cardano_types::TransactionInput, ResolvedTxOut>,
    resolved_ref_inputs: &BTreeMap<cardano_types::TransactionInput, ResolvedTxOut>,
    tx_hash: Hash<32>,
    slot_config: &crate::sundaev4::types::SlotConfig,
) -> Vec<String> {
    let redeemer_pairs: Vec<(RedeemersKey, PlutusData)> =
        redeemers.iter().map(|(k, d, _)| (k.clone(), d.clone())).collect();
    let mut paths = Vec::new();
    for (key, redeemer_data, _) in redeemers {
        let Ok((_, purpose)) = resolve_script_and_purpose(key, tx_body, resolved_inputs) else {
            continue;
        };
        let cbor = script_context::build_script_context(
            tx_body,
            &redeemer_pairs,
            resolved_inputs,
            resolved_ref_inputs,
            tx_hash,
            &purpose,
            redeemer_data,
            slot_config,
        );
        let path = format!(
            "/tmp/ctx-{}-{:?}{}.cbor",
            hex::encode(tx_hash),
            key.tag,
            key.index
        );
        if std::fs::write(&path, &cbor).is_ok() {
            paths.push(path);
        }
    }
    paths
}

/// Determine which script hash to evaluate and build the ScriptPurpose.
pub(crate) fn resolve_script_and_purpose(
    key: &RedeemersKey,
    tx_body: &conway::PseudoTransactionBody<TransactionOutput>,
    resolved_inputs: &BTreeMap<cardano_types::TransactionInput, ResolvedTxOut>,
) -> Result<(Hash<28>, ScriptPurpose)> {
    match key.tag {
        RedeemerTag::Spend => {
            // Find the input at this sorted index
            let mut sorted_inputs: Vec<_> = tx_body.inputs.iter().cloned().collect();
            sorted_inputs.sort_by(|a, b| {
                a.transaction_id.cmp(&b.transaction_id).then(a.index.cmp(&b.index))
            });
            let input = sorted_inputs
                .get(key.index as usize)
                .context("spend redeemer index out of bounds")?;

            let input_key = cardano_types::TransactionInput::new(input.transaction_id, input.index);
            let resolved =
                resolved_inputs.get(&input_key).context("resolved input not found for spend")?;

            // Extract script hash from the address
            let script_hash = extract_payment_script_hash(&resolved.address)
                .context("spend input address is not a script address")?;

            // Extract datum for spending purpose
            let datum = match &resolved.datum {
                DatumOption::InlineDatum(d) => Some(d.clone()),
                DatumOption::DatumHash(_) => None, // would need to look up
                DatumOption::None => None,
            };

            let oref = OutputReference {
                tx_hash: input.transaction_id,
                index: input.index,
            };
            Ok((script_hash, ScriptPurpose::Spending(oref, datum)))
        }
        RedeemerTag::Mint => {
            let mint = tx_body.mint.as_ref().context("mint redeemer but no mint in tx body")?;
            let mut policies: Vec<Hash<28>> = mint.iter().map(|(p, _)| *p).collect();
            policies.sort();
            let policy = policies
                .get(key.index as usize)
                .copied()
                .context("mint redeemer index out of bounds")?;
            Ok((policy, ScriptPurpose::Minting(policy)))
        }
        RedeemerTag::Reward => {
            // Find the withdrawal at this sorted index
            let withdrawals =
                tx_body.withdrawals.as_ref().context("reward redeemer but no withdrawals")?;
            let sorted_accounts: Vec<_> = withdrawals.iter().map(|(a, _)| a.clone()).collect();
            let account = sorted_accounts
                .get(key.index as usize)
                .context("reward redeemer index out of bounds")?;

            if account.len() != 29 {
                bail!("invalid reward account length: {}", account.len());
            }
            let hash_bytes: [u8; 28] = account[1..29]
                .try_into()
                .map_err(|_| anyhow::anyhow!("reward account hash not 28 bytes"))?;
            let script_hash: Hash<28> = hash_bytes.into();

            let header = account[0];
            let cred = if header & 0x10 != 0 {
                Credential::Script(script_hash)
            } else {
                Credential::PubKey(script_hash)
            };

            Ok((script_hash, ScriptPurpose::Rewarding(cred)))
        }
        _ => bail!("unsupported redeemer tag {:?}", key.tag),
    }
}

/// Extract the script hash from a Shelley script address.
fn extract_payment_script_hash(address_bytes: &[u8]) -> Option<Hash<28>> {
    use pallas_addresses::Address;

    let addr = Address::from_bytes(address_bytes).ok()?;
    match addr {
        Address::Shelley(shelley) => match shelley.payment() {
            pallas_addresses::ShelleyPaymentPart::Script(h) => Some(*h),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod debug_eval {
    /// Offline debug harness: apply a (traced) script to a dumped script
    /// context and print traces. Ignored by default; run with
    ///   SCRIPT_HEX_FILE=… CTX_FILE=… cargo test debug_eval -- --ignored --nocapture
    #[test]
    #[ignore]
    fn eval_dumped_context() {
        use super::PROTOCOL_VERSION;
        use amaru_kernel::cardano::plutus_version::PlutusVersion;
        use uplc_turbo::arena::Arena;
        use uplc_turbo::binder::DeBruijn;
        use uplc_turbo::data::PlutusData as UplcPlutusData;
        use uplc_turbo::machine::{CostModel, ExBudget};
        use uplc_turbo::term::Term;

        let script_hex =
            std::fs::read_to_string(std::env::var("SCRIPT_HEX_FILE").unwrap()).unwrap();
        let wrapped = hex::decode(script_hex.trim()).unwrap();
        let flat = super::cbor_unwrap_bytes(&wrapped)
            .and_then(|inner| super::cbor_unwrap_bytes(&inner).or(Ok(inner)))
            .unwrap();
        let ctx = std::fs::read(std::env::var("CTX_FILE").unwrap()).unwrap();

        let arena = Arena::new();
        let (program, _) = uplc_turbo::flat::decode::<DeBruijn>(
            &arena,
            &flat,
            PlutusVersion::V3,
            PROTOCOL_VERSION,
        )
        .unwrap();
        let context_pd = UplcPlutusData::from_cbor(&arena, &ctx).unwrap();
        let applied = program.apply(&arena, Term::data(&arena, context_pd));
        let budget = ExBudget {
            cpu: super::SCRIPT_BUDGET.steps as i64,
            mem: super::SCRIPT_BUDGET.mem as i64,
        };
        let cost_model: Vec<i64> = serde_json::from_str(
            &std::fs::read_to_string(std::env::var("COST_MODEL_FILE").unwrap()).unwrap(),
        )
        .unwrap();
        let result = applied.eval(
            &arena,
            CostModel::new(PlutusVersion::V3, PROTOCOL_VERSION, &cost_model),
            budget,
        );
        println!("logs ({}):", result.info.logs.len());
        for log in &result.info.logs {
            println!("  trace: {log}");
        }
        match result.term {
            Ok(t) => println!("OK: {t:?}"),
            Err(e) => println!("FAILED: {e:?}"),
        }
    }
}

#[cfg(test)]
mod builtin_profile_probe {
    //! Evaluate one script on one ScriptContext with uplc-turbo and print the
    //! total budget and the per-builtin profile. Diagnostic for the budget
    //! divergence from the node: set UPLC_FLAT, UPLC_CTX (file paths) and
    //! UPLC_COST_MODEL (a scooper config json) and run with --ignored.
    #[test]
    #[ignore = "diagnostic; needs UPLC_FLAT / UPLC_CTX / UPLC_COST_MODEL"]
    fn profile_one_script() {
        use amaru_kernel::cardano::plutus_version::PlutusVersion;
        use uplc_turbo::arena::Arena;
        use uplc_turbo::binder::DeBruijn;
        use uplc_turbo::data::PlutusData as UplcPlutusData;
        use uplc_turbo::machine::{CostModel, ExBudget};
        use uplc_turbo::term::Term;
        let flat = std::fs::read(std::env::var("UPLC_FLAT").unwrap()).unwrap();
        let ctx = std::fs::read(std::env::var("UPLC_CTX").unwrap()).unwrap();
        let cfg: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(std::env::var("UPLC_COST_MODEL").unwrap()).unwrap(),
        )
        .unwrap();
        let cost_model: Vec<i64> = cfg["protocol"]["v4"]["execution"]["plutus-v3-cost-model"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_i64().unwrap())
            .collect();
        let arena = Arena::new();
        let (program, _) = uplc_turbo::flat::decode::<DeBruijn>(
            &arena,
            &flat,
            PlutusVersion::V3,
            super::PROTOCOL_VERSION,
        )
        .unwrap();
        let context_pd = UplcPlutusData::from_cbor(&arena, &ctx).unwrap();
        let applied = program.apply(&arena, Term::data(&arena, context_pd));
        let budget = ExBudget {
            cpu: super::SCRIPT_BUDGET.steps as i64,
            mem: super::SCRIPT_BUDGET.mem as i64,
        };
        let result = applied.eval(
            &arena,
            CostModel::new(PlutusVersion::V3, super::PROTOCOL_VERSION, &cost_model),
            budget,
        );
        let spent = ExBudget {
            cpu: budget.cpu - result.info.consumed_budget.cpu,
            mem: budget.mem - result.info.consumed_budget.mem,
        };
        let _ = spent;
        println!("consumed: {:?}", result.info.consumed_budget);
    }
}
