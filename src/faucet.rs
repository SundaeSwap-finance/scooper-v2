//! A proxy to a test-network faucet, at `POST /performance/faucet`.
//!
//! The faucet is IOG's `cardano-faucet`. Its API needs a key, and a browser
//! must not see it. The DEX page posts `{"address": "addr_test1…"}` here;
//! this module adds the key, asks the faucet, and answers
//! `{"txHash": "…", "lovelace": n}` or `{"error": "…"}`. It also lets each
//! address, and each client IP, claim one time only.
//!
//! The faucet sees every request come from this host's IP. Its key must
//! allow that: the per-client limit is the one in this module.
//!
//! The claims are kept in memory and appended to a file, so a restart does
//! not reset them. This is a throwaway service for a test network, so a
//! JSON-lines file is enough.

use std::{
    collections::HashSet,
    io::{BufRead, Write},
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::Mutex,
    time::Duration,
};

use anyhow::Context;
use hyper::{StatusCode, body::Bytes};
use pallas_addresses::{Address, Network};
use serde::{Deserialize, Serialize};

/// Config at `faucet`; absent = no faucet route.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct FaucetConfig {
    /// The faucet's `send-money` endpoint, for example
    /// `https://faucet.leios.play.dev.cardano.org/send-money`.
    pub url: String,
    /// A file that holds the faucet's API key, and nothing else. It is a
    /// separate file so that the config can stay readable to all.
    pub api_key_file: PathBuf,
    /// The file that keeps the claims. One JSON object per line.
    pub claims_file: PathBuf,
    /// Clients (as [`client_key`] names them) that may claim for any number
    /// of addresses: a tester's own network, say. An entry that ends in `.`
    /// or `:` is a prefix (`172.56.`), for a phone whose carrier changes its
    /// address. Each address still claims once.
    #[serde(default)]
    pub exempt_clients: Vec<String>,
}

/// How long the faucet API may take to answer.
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);

/// The most bytes of a faucet error that go to the log.
const LOGGED_BODY_BYTES: usize = 500;

/// One line of the claims file.
#[derive(Debug, Deserialize, Serialize)]
struct ClaimRecord {
    address: String,
    client: String,
    at: String,
}

#[derive(Default)]
struct Claims {
    addresses: HashSet<String>,
    clients: HashSet<String>,
}

pub struct Faucet {
    client: reqwest::Client,
    url: String,
    api_key: String,
    claims_file: PathBuf,
    exempt_clients: Vec<String>,
    claims: Mutex<Claims>,
}

/// The answer to give the browser.
#[derive(Debug, PartialEq, Eq)]
pub struct FaucetReply {
    pub status: StatusCode,
    pub content_type: String,
    pub body: Bytes,
}

impl FaucetReply {
    fn error(status: StatusCode, message: &str) -> Self {
        Self {
            status,
            content_type: "application/json".into(),
            body: Bytes::from(serde_json::json!({ "error": message }).to_string()),
        }
    }
}

impl Faucet {
    /// Reads the API key and the claims file (a missing claims file is no
    /// claims).
    pub fn new(config: &FaucetConfig) -> anyhow::Result<Self> {
        let api_key = std::fs::read_to_string(&config.api_key_file)
            .with_context(|| format!("read faucet api key file {}", config.api_key_file.display()))?
            .trim()
            .to_string();
        anyhow::ensure!(!api_key.is_empty(), "the faucet api key file is empty");

        let mut claims = Claims::default();
        match std::fs::File::open(&config.claims_file) {
            Ok(file) => {
                for line in std::io::BufReader::new(file).lines() {
                    let line = line.context("read faucet claims file")?;
                    let Ok(record) = serde_json::from_str::<ClaimRecord>(&line) else {
                        // A half-written last line after a crash.
                        continue;
                    };
                    claims.addresses.insert(record.address);
                    claims.clients.insert(record.client);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("open faucet claims file {}", config.claims_file.display())
                });
            }
        }
        tracing::info!(
            addresses = claims.addresses.len(),
            clients = claims.clients.len(),
            "faucet enabled"
        );

        Ok(Self {
            client: reqwest::Client::builder().timeout(UPSTREAM_TIMEOUT).build()?,
            url: config.url.clone(),
            api_key,
            claims_file: config.claims_file.clone(),
            exempt_clients: config.exempt_clients.clone(),
            claims: Mutex::new(claims),
        })
    }

    /// Handles one request body from `client`.
    ///
    /// 1. Reject a body without a test-network Shelley address.
    /// 2. Reserve the address and the client. Reject either if it has
    ///    claimed before, or has a claim in progress.
    /// 3. Forward the request to the faucet API.
    /// 4. If the faucet API fails, release both, so the user can try again.
    ///    If it succeeds, write the claim to the file.
    pub async fn claim(&self, body: &[u8], client: &str) -> FaucetReply {
        #[derive(Deserialize)]
        struct Request {
            address: String,
        }
        let Ok(request) = serde_json::from_slice::<Request>(body) else {
            return FaucetReply::error(
                StatusCode::BAD_REQUEST,
                "Send {\"address\": \"addr_test1…\"}.",
            );
        };
        let Some(address) = test_address(&request.address) else {
            return FaucetReply::error(
                StatusCode::BAD_REQUEST,
                "That is not a test-network wallet address.",
            );
        };

        if let Err(message) = self.reserve(&address, client) {
            return FaucetReply::error(StatusCode::TOO_MANY_REQUESTS, message);
        }

        let reply = self.forward(&address).await;
        if reply.status.is_success() {
            tracing::info!(%address, client, "faucet sent funds");
            self.record(&address, client);
        } else {
            self.release(&address, client);
        }
        reply
    }

    fn reserve(&self, address: &str, client: &str) -> Result<(), &'static str> {
        let mut claims = self.claims.lock().unwrap();
        if claims.addresses.contains(address) {
            return Err("This address already received test ADA.");
        }
        let exempt = self.exempt_clients.iter().any(|entry| {
            entry == client
                || ((entry.ends_with('.') || entry.ends_with(':'))
                    && client.starts_with(entry.as_str()))
        });
        if !exempt && claims.clients.contains(client) {
            return Err("Your network already received test ADA.");
        }
        claims.addresses.insert(address.to_string());
        if !exempt {
            claims.clients.insert(client.to_string());
        }
        Ok(())
    }

    fn release(&self, address: &str, client: &str) {
        let mut claims = self.claims.lock().unwrap();
        claims.addresses.remove(address);
        claims.clients.remove(client);
    }

    /// Appends the claim. A failed write keeps the claim in memory only, so
    /// it is logged and the user still gets their answer.
    fn record(&self, address: &str, client: &str) {
        let record = ClaimRecord {
            address: address.to_string(),
            client: client.to_string(),
            at: chrono::Utc::now().to_rfc3339(),
        };
        let line = format!("{}\n", serde_json::to_string(&record).unwrap());
        // The lock keeps two appends from interleaving.
        let _claims = self.claims.lock().unwrap();
        let written = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.claims_file)
            .and_then(|mut file| file.write_all(line.as_bytes()));
        if let Err(e) = written {
            tracing::error!(
                file = %self.claims_file.display(),
                "faucet claim not saved: {e}"
            );
        }
    }

    async fn forward(&self, address: &str) -> FaucetReply {
        let sent = self
            .client
            .get(&self.url)
            .query(&[("address", address), ("api_key", &self.api_key)])
            .send()
            .await;
        let response = match sent {
            Ok(r) => r,
            Err(e) => {
                // reqwest's error names the URL, which holds the key; log
                // only the kind.
                tracing::warn!(
                    timeout = e.is_timeout(),
                    connect = e.is_connect(),
                    "faucet API unreachable"
                );
                return FaucetReply::error(
                    StatusCode::BAD_GATEWAY,
                    "The faucet did not answer. Try again later.",
                );
            }
        };
        let status = response.status();
        let body = response.bytes().await.unwrap_or_default();
        let reply = faucet_reply(&body);
        if !reply.status.is_success() {
            let text = String::from_utf8_lossy(&body);
            tracing::warn!(
                status = status.as_u16(),
                body = %text.chars().take(LOGGED_BODY_BYTES).collect::<String>(),
                "faucet API refused"
            );
        }
        reply
    }
}

/// The browser's answer for a `send-money` reply.
///
/// The faucet answers HTTP 200 for errors too, so the body decides:
/// `{"txid", "txin", "amount": {"lovelace"}}` is a success, and
/// `{"error": {"tag", "contents"}}` is a refusal.
fn faucet_reply(body: &[u8]) -> FaucetReply {
    let value: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    if let Some(txid) = value.get("txid").and_then(|v| v.as_str()) {
        let lovelace = value.pointer("/amount/lovelace").and_then(|v| v.as_u64());
        return FaucetReply {
            status: StatusCode::OK,
            content_type: "application/json".into(),
            body: Bytes::from(
                serde_json::json!({ "txHash": txid, "lovelace": lovelace }).to_string(),
            ),
        };
    }
    let tag = value.pointer("/error/tag").and_then(|v| v.as_str()).unwrap_or("");
    let (status, message) = match tag {
        "FaucetWebErrorRateLimitExeeeded" => (
            StatusCode::TOO_MANY_REQUESTS,
            "The faucet is busy. Try again later.".to_string(),
        ),
        "FaucetWebErrorUtxoNotFound" => (
            StatusCode::SERVICE_UNAVAILABLE,
            "The faucet has no funds ready. Try again later.".to_string(),
        ),
        "FaucetWebErrorInvalidAddress" => (
            StatusCode::BAD_REQUEST,
            "The faucet did not accept this address.".to_string(),
        ),
        "" => (
            StatusCode::BAD_GATEWAY,
            "The faucet could not send test ADA. Try again later.".to_string(),
        ),
        other => (
            StatusCode::BAD_GATEWAY,
            format!(
                "The faucet could not send test ADA ({}).",
                other.trim_start_matches("FaucetWebError")
            ),
        ),
    };
    FaucetReply::error(status, &message)
}

/// The address in canonical bech32, if it is a Shelley address on a test
/// network.
fn test_address(raw: &str) -> Option<String> {
    let address = Address::from_bech32(raw.trim()).ok()?;
    match &address {
        Address::Shelley(shelley) if shelley.network() == Network::Testnet => {
            address.to_bech32().ok()
        }
        _ => None,
    }
}

/// The key a client's claim is kept under.
///
/// The peer is the client, unless it is a proxy on this host. Then the
/// client is the last `X-Forwarded-For` entry: the proxy appends the address
/// it saw, and the entries before it are whatever the client sent.
///
/// An IPv6 client usually has a whole /64, so the key is the /64.
pub fn client_key(peer: Option<SocketAddr>, forwarded_for: Option<&str>) -> Option<String> {
    let peer = peer?.ip();
    let ip = if peer.is_loopback() {
        match forwarded_for {
            Some(list) => list.rsplit(',').next()?.trim().parse::<IpAddr>().ok()?,
            None => peer,
        }
    } else {
        peer
    };
    Some(match ip.to_canonical() {
        IpAddr::V4(v4) => v4.to_string(),
        IpAddr::V6(v6) => {
            let s = v6.segments();
            format!("{:x}:{:x}:{:x}:{:x}::/64", s[0], s[1], s[2], s[3])
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use pallas_addresses::{ShelleyAddress, ShelleyDelegationPart, ShelleyPaymentPart};

    fn address(network: Network, key: u8) -> String {
        ShelleyAddress::new(
            network,
            ShelleyPaymentPart::key_hash([key; 28].into()),
            ShelleyDelegationPart::Null,
        )
        .to_bech32()
        .unwrap()
    }

    fn scratch_file(name: &str) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("faucet-test-{}-{name}.jsonl", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    /// A one-shot faucet API: answers `status` and `body` to each request
    /// and sends the request's text back on the channel.
    async fn fake_upstream(
        status: u16,
        body: &'static str,
    ) -> (String, tokio::sync::mpsc::UnboundedReceiver<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/send", listener.local_addr().unwrap());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let mut read = 0;
                // Read until the headers end: a GET has no body.
                loop {
                    let n = socket.read(&mut buf[read..]).await.unwrap();
                    read += n;
                    if n == 0 || buf[..read].ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                let _ = tx.send(String::from_utf8_lossy(&buf[..read]).into_owned());
                let reply = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        (url, rx)
    }

    fn faucet(url: String, file: PathBuf) -> Faucet {
        faucet_exempting(url, file, &[])
    }

    fn faucet_exempting(url: String, file: PathBuf, exempt: &[&str]) -> Faucet {
        let api_key_file = file.with_extension("key");
        std::fs::write(&api_key_file, "secret\n").unwrap();
        Faucet::new(&FaucetConfig {
            url,
            api_key_file,
            claims_file: file,
            exempt_clients: exempt.iter().map(|c| c.to_string()).collect(),
        })
        .unwrap()
    }

    fn body(address: &str) -> Vec<u8> {
        serde_json::json!({ "address": address }).to_string().into_bytes()
    }

    #[test]
    fn client_key_uses_the_proxys_entry() {
        let local: SocketAddr = "127.0.0.1:5000".parse().unwrap();
        let remote: SocketAddr = "203.0.113.9:5000".parse().unwrap();
        // The client sent a false entry; nginx appended the real one.
        assert_eq!(
            client_key(Some(local), Some("1.2.3.4, 198.51.100.7")).as_deref(),
            Some("198.51.100.7")
        );
        // A peer that is not on this host cannot choose its key.
        assert_eq!(
            client_key(Some(remote), Some("198.51.100.7")).as_deref(),
            Some("203.0.113.9")
        );
        assert_eq!(
            client_key(Some(local), Some("2001:db8:1:2:aaaa::1")).as_deref(),
            Some("2001:db8:1:2::/64")
        );
        assert_eq!(client_key(Some(local), Some("junk")), None);
    }

    #[test]
    fn test_address_rejects_mainnet_and_junk() {
        let ours = address(Network::Testnet, 1);
        assert_eq!(test_address(&ours).as_deref(), Some(ours.as_str()));
        assert_eq!(
            test_address(&format!(" {ours} ")).as_deref(),
            Some(ours.as_str())
        );
        assert_eq!(test_address(&address(Network::Mainnet, 1)), None);
        assert_eq!(test_address("hello"), None);
    }

    #[tokio::test]
    async fn an_exempt_client_claims_for_many_addresses_but_each_once() {
        let (url, _requests) = fake_upstream(
            200,
            r#"{"txid":"ab","txin":"ab#0","amount":{"lovelace":50000000}}"#,
        )
        .await;
        let file = scratch_file("exempt");
        let tester = "198.51.100.7";
        let faucet = faucet_exempting(url, file.clone(), &[tester]);
        let (a, b) = (address(Network::Testnet, 1), address(Network::Testnet, 2));

        assert_eq!(faucet.claim(&body(&a), tester).await.status, StatusCode::OK);
        assert_eq!(faucet.claim(&body(&b), tester).await.status, StatusCode::OK);
        assert_eq!(
            faucet.claim(&body(&a), tester).await.status,
            StatusCode::TOO_MANY_REQUESTS,
            "an address still claims once"
        );
        let c = address(Network::Testnet, 3);
        assert_eq!(
            faucet.claim(&body(&c), "198.51.100.8").await.status,
            StatusCode::OK
        );
        let prefixed = faucet_exempting(
            fake_upstream(
                200,
                r#"{"txid":"cd","txin":"cd#0","amount":{"lovelace":1}}"#,
            )
            .await
            .0,
            scratch_file("exempt-prefix"),
            &["172.56."],
        );
        for (n, ip) in [
            (5, "172.56.160.139"),
            (6, "172.56.167.188"),
            (7, "172.56.160.139"),
        ] {
            let reply = prefixed.claim(&body(&address(Network::Testnet, n)), ip).await;
            assert_eq!(reply.status, StatusCode::OK, "{ip} is under the prefix");
        }
        let d = address(Network::Testnet, 4);
        assert_eq!(
            faucet.claim(&body(&d), "198.51.100.8").await.status,
            StatusCode::TOO_MANY_REQUESTS,
            "other clients keep the limit"
        );
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn one_claim_per_address_and_client_survives_a_restart() {
        let (url, mut requests) = fake_upstream(
            200,
            r#"{"txid":"ab","txin":"ab#0","amount":{"lovelace":10000000}}"#,
        )
        .await;
        let file = scratch_file("restart");
        let ours = address(Network::Testnet, 1);
        let first = faucet(url.clone(), file.clone());

        let reply = first.claim(&body(&ours), "198.51.100.7").await;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(&reply.body[..], br#"{"txHash":"ab","lovelace":10000000}"#);
        let request = requests.recv().await.unwrap();
        let line = request.lines().next().unwrap();
        assert!(line.starts_with("GET /send?"), "{line}");
        assert!(line.contains(&format!("address={ours}")), "{line}");
        assert!(line.contains("api_key=secret"), "{line}");

        let again = first.claim(&body(&ours), "198.51.100.8").await;
        assert_eq!(again.status, StatusCode::TOO_MANY_REQUESTS);

        // A new process reads the file.
        let second = faucet(url, file.clone());
        let other = address(Network::Testnet, 2);
        let same_client = second.claim(&body(&other), "198.51.100.7").await;
        assert_eq!(same_client.status, StatusCode::TOO_MANY_REQUESTS);
        let same_address = second.claim(&body(&ours), "198.51.100.9").await;
        assert_eq!(same_address.status, StatusCode::TOO_MANY_REQUESTS);
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn a_failed_send_releases_the_claim() {
        let (url, _requests) = fake_upstream(
            200,
            r#"{"error":{"contents":[3600,"addr_test1"],"tag":"FaucetWebErrorRateLimitExeeeded"}}"#,
        )
        .await;
        let file = scratch_file("failed");
        let ours = address(Network::Testnet, 1);
        let faucet = faucet(url, file.clone());

        let reply = faucet.claim(&body(&ours), "198.51.100.7").await;
        assert_eq!(reply.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            &reply.body[..],
            br#"{"error":"The faucet is busy. Try again later."}"#
        );
        assert!(faucet.reserve(&ours, "198.51.100.7").is_ok());
        assert!(!file.exists());
    }

    #[tokio::test]
    async fn a_bad_body_is_refused_before_the_faucet() {
        let file = scratch_file("bad");
        let faucet = faucet("http://127.0.0.1:9/".into(), file);
        let reply = faucet.claim(b"{}", "198.51.100.7").await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST);
        let reply = faucet.claim(&body("addr1nope"), "198.51.100.7").await;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn an_unknown_faucet_error_names_its_tag() {
        let reply = faucet_reply(br#"{"error":{"tag":"FaucetWebErrorInvalidApiKey"}}"#);
        assert_eq!(reply.status, StatusCode::BAD_GATEWAY);
        assert_eq!(
            &reply.body[..],
            br#"{"error":"The faucet could not send test ADA (InvalidApiKey)."}"#
        );
        assert_eq!(faucet_reply(b"<html>").status, StatusCode::BAD_GATEWAY);
    }
}
