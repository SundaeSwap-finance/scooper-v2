//! Network interactions: submit transactions via cardano-submit-api,
//! Blockfrost, or ogmios.

use anyhow::{Context, Result, bail};
use reqwest::StatusCode;

use crate::mempool::NodeSubmitError;

/// Submit HTTP client with a hard timeout. A default `reqwest::Client` has
/// NO timeout — one hung submit endpoint blocks the dispatch loop forever
/// (holding its state, starving the HTTP server, and letting the block-event
/// backlog grow without bound). Seen live: a wedged devnet submit-api froze
/// the scooper at 10+ GB RSS.
fn submit_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .expect("reqwest client builds")
}

/// Submit a CBOR-encoded signed transaction.
///
/// Backend selection from the URL:
/// - host contains `blockfrost.io` → Blockfrost `POST /tx/submit` with
///   `project_id` header taken from the URL's `project_id` query parameter
/// - URL contains `/api/submit/tx` → cardano-submit-api, or the same endpoint
///   of an Amaru node (raw CBOR POST)
/// - otherwise → Ogmios JSON-RPC (`submitTransaction`)
///
/// Returns the transaction hash on success.
pub async fn submit_tx(url: &str, cbor: &[u8]) -> Result<String> {
    if url.contains("blockfrost.io") {
        submit_blockfrost(url, cbor).await
    } else if url.contains("/api/submit/tx") {
        Ok(submit_cardano_api(url, cbor).await?)
    } else {
        submit_ogmios(url, cbor).await
    }
}

async fn submit_blockfrost(url: &str, cbor: &[u8]) -> Result<String> {
    // Pull `project_id` out of the URL query, then strip it before POSTing —
    // Blockfrost takes it as a header, not a query param.
    let parsed = url::Url::parse(url).context("invalid blockfrost submit URL")?;
    let project_id = parsed
        .query_pairs()
        .find(|(k, _)| k == "project_id")
        .map(|(_, v)| v.into_owned())
        .ok_or_else(|| {
            anyhow::anyhow!("blockfrost submit URL must include ?project_id=<token>; got `{url}`")
        })?;
    let mut clean = parsed.clone();
    clean.set_query(None);
    let endpoint = clean.as_str().trim_end_matches('/').to_string();
    let submit_url = if endpoint.ends_with("/tx/submit") {
        endpoint
    } else {
        format!("{}/tx/submit", endpoint)
    };

    let client = submit_client();
    let resp = client
        .post(&submit_url)
        .header("project_id", project_id)
        .header("Content-Type", "application/cbor")
        .body(cbor.to_vec())
        .send()
        .await
        .context("blockfrost submit request failed")?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if status.is_success() {
        // Blockfrost returns the tx hash as a quoted JSON string.
        Ok(body.trim().trim_matches('"').to_string())
    } else {
        bail!("blockfrost submit failed ({}): {}", status, body);
    }
}

/// Submit through a node's HTTP submit API: cardano-submit-api, or the one an
/// Amaru node serves with `--submit-api-listen-on`.
///
/// The error says who refused. A 400 is the node's own verdict on the tx, so
/// it is a [`NodeSubmitError::Rejected`] and carries the node's text, which
/// names the bad inputs. Anything else says nothing about the tx.
pub async fn submit_cardano_api(url: &str, cbor: &[u8]) -> Result<String, NodeSubmitError> {
    let transport = |e: reqwest::Error| NodeSubmitError::Transport(e.to_string());
    let resp = submit_client()
        .post(url)
        .header("Content-Type", "application/cbor")
        .body(cbor.to_vec())
        .send()
        .await
        .map_err(transport)?;

    let status = resp.status();
    let body = resp.text().await.map_err(transport)?;
    match status {
        // The submit API returns the tx hash as a JSON string.
        s if s.is_success() => Ok(body.trim().trim_matches('"').to_string()),
        // Amaru answers 409 when its mempool already holds the tx, for
        // example after a submit whose answer timed out. The tx is where we
        // wanted it.
        StatusCode::CONFLICT => {
            let tx = pallas_traverse::MultiEraTx::decode(cbor)
                .map_err(|e| NodeSubmitError::Transport(e.to_string()))?;
            Ok(hex::encode(tx.hash()))
        }
        StatusCode::BAD_REQUEST => Err(NodeSubmitError::Rejected(body)),
        _ => Err(NodeSubmitError::Transport(format!("{status}: {body}"))),
    }
}

async fn submit_ogmios(url: &str, cbor: &[u8]) -> Result<String> {
    let client = submit_client();
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "submitTransaction",
        "params": {
            "transaction": { "cbor": hex::encode(cbor) }
        },
        "id": 1
    });
    let resp = client.post(url).json(&body).send().await.context("ogmios submit request failed")?;

    let status = resp.status();
    let json: serde_json::Value = resp.json().await.context("ogmios response not valid JSON")?;

    if let Some(result) = json.get("result") {
        let hash = result
            .get("transaction")
            .and_then(|t| t.get("id"))
            .and_then(|id| id.as_str())
            .unwrap_or("unknown");
        Ok(hash.to_string())
    } else {
        let error = json.get("error").map(|e| e.to_string()).unwrap_or_default();
        bail!("ogmios submit failed ({}): {}", status, error);
    }
}

/// Ask an ogmios endpoint to MEASURE a tx's scripts (`evaluateTransaction`)
/// and return `(purpose, index, mem, steps)` per redeemer. The node's
/// numbers are the ones a submit is judged against, so after a phase-2
/// rejection they say which redeemer's declared budget was short.
/// `Err` when the endpoint is not ogmios or the evaluation itself fails.
pub async fn evaluate_ogmios(url: &str, cbor: &[u8]) -> Result<Vec<(String, u64, u64, u64)>> {
    let client = submit_client();
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "method": "evaluateTransaction",
        "params": { "transaction": { "cbor": hex::encode(cbor) } },
        "id": 1
    });
    let resp =
        client.post(url).json(&body).send().await.context("ogmios evaluate request failed")?;
    let json: serde_json::Value =
        resp.json().await.context("ogmios evaluate response not valid JSON")?;
    let Some(result) = json.get("result").and_then(|r| r.as_array()) else {
        bail!(
            "ogmios evaluate failed: {}",
            json.get("error").map(|e| e.to_string()).unwrap_or_default()
        );
    };
    Ok(result
        .iter()
        .filter_map(|e| {
            let v = e.get("validator")?;
            let budget = e.get("budget")?;
            Some((
                v.get("purpose")?.as_str()?.to_string(),
                v.get("index")?.as_u64()?,
                budget.get("memory")?.as_u64()?,
                budget.get("cpu")?.as_u64()?,
            ))
        })
        .collect())
}

/// Encode PlutusV3 cost model parameters as CBOR language views: `{2: [params...]}`.
pub fn encode_language_views(v3_params: &[i64]) -> Vec<u8> {
    encode_language_views_multi(v3_params, None)
}

/// Language views for the script integrity hash. Keys ascend (PlutusV2 = 1,
/// PlutusV3 = 2); V2 and V3 both use the plain definite encoding (only V1
/// has the legacy double-bagged quirk, and we never execute V1).
pub fn encode_language_views_multi(v3_params: &[i64], v2_params: Option<&[i64]>) -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut enc = minicbor::Encoder::new(&mut buf);
        let n = 1 + v2_params.is_some() as u64;
        enc.map(n).unwrap();
        if let Some(v2) = v2_params {
            enc.u32(1).unwrap(); // PlutusV2 = language 1
            enc.array(v2.len() as u64).unwrap();
            for &p in v2 {
                enc.i64(p).unwrap();
            }
        }
        enc.u32(2).unwrap(); // PlutusV3 = language 2
        enc.array(v3_params.len() as u64).unwrap();
        for &p in v3_params {
            enc.i64(p).unwrap();
        }
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    const TX: &str = include_str!("../../test/fixtures/mainnet-pool-create-4b814760.hex");

    /// A submit API that gives one answer to the tx it is sent. Returns its
    /// URL.
    async fn answering(status: u16, body: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/api/submit/tx", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            // Read the whole request before answering: head, then the body
            // it announces.
            loop {
                stream.read_buf(&mut request).await.unwrap();
                let text = String::from_utf8_lossy(&request).to_lowercase();
                let Some(head) = text.find("\r\n\r\n") else {
                    continue;
                };
                let length = text[..head]
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "))
                    .map_or(0, |n| n.parse().unwrap());
                let body_at = request.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                if request.len() >= body_at + length {
                    break;
                }
            }
            let answer = format!(
                "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(answer.as_bytes()).await.unwrap();
        });
        url
    }

    /// The scooper finds out who lost the race by looking for its inputs in
    /// the node's reason, and it recognizes a node's verdict by this prefix.
    #[tokio::test]
    async fn a_refused_tx_is_a_node_reject_with_the_nodes_reason() {
        let url = answering(400, "invalid inputs: Unknown input: ab12#0").await;
        let err = submit_tx(&url, b"tx").await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "node rejected tx: invalid inputs: Unknown input: ab12#0"
        );
    }

    #[tokio::test]
    async fn a_busy_node_has_not_judged_the_tx() {
        for status in [500, 503] {
            let url = answering(status, "Mempool is full").await;
            let err = submit_cardano_api(&url, b"tx").await.unwrap_err();
            assert!(
                matches!(err, NodeSubmitError::Transport(_)),
                "{status}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn a_tx_the_node_already_holds_counts_as_submitted() {
        let cbor = hex::decode(TX.trim()).unwrap();
        let hash = hex::encode(pallas_traverse::MultiEraTx::decode(&cbor).unwrap().hash());
        let url = answering(409, "Transaction is a duplicate").await;
        assert_eq!(submit_cardano_api(&url, &cbor).await.unwrap(), hash);
    }

    #[tokio::test]
    async fn an_accepted_tx_returns_its_hash() {
        let url = answering(202, "\"ab12\"").await;
        assert_eq!(submit_cardano_api(&url, b"tx").await.unwrap(), "ab12");
    }
}
