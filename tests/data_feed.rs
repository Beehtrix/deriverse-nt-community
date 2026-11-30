//! Feed lifecycle against a local websocket server standing in for the
//! Solana pubsub endpoint.
//! - Quotes flow again after the data client's session ends and `connect`
//!   runs again, whichever of `disconnect`, `stop` and `reset` ended it.
//! - A socket the peer closes after the handshake is retried with a growing
//!   delay.

mod common;

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;

use nautilus_common::clients::DataClient;
use nautilus_common::live::runner::replace_data_event_sender;
use nautilus_common::messages::data::{SubscribeQuotes, SubscriptionError};
use nautilus_common::messages::DataEvent;
use nautilus_core::{UnixNanos, UUID4};
use nautilus_model::data::Data;
use nautilus_model::identifiers::{ClientId, InstrumentId};

use nautilus_deriverse::common::enums::Commitment;
use nautilus_deriverse::config::DeriverseDataClientConfig;
use nautilus_deriverse::data::DeriverseDataClient;
use nautilus_deriverse::rpc::ws::DeriverseRpcSubscriptionClient;
use nautilus_deriverse::rpc::SolanaRpc;

use common::{eventually, instr0_pubkey, instr_snapshot_with_tob, ScriptedRpc};

/// One accepted socket: its outbound frames and the server-side ids of its
/// `accountSubscribe` requests.
struct Peer {
    out: mpsc::UnboundedSender<Message>,
    account_subs: Vec<u64>,
}

#[derive(Default)]
struct ServerState {
    /// Sockets accepted so far.
    accepted: AtomicUsize,
    /// Sockets accepted and not yet closed.
    open: AtomicUsize,
    /// The newest socket, while it is open.
    newest: Mutex<Option<Peer>>,
    /// The `x-api-key` header of each handshake, in order.
    api_keys: Mutex<Vec<Option<String>>>,
}

struct PubsubServer {
    url: String,
    state: Arc<ServerState>,
}

impl PubsubServer {
    /// Acknowledges every subscribe request with a fresh subscription id.
    async fn serving() -> Self {
        Self::start(true).await
    }

    /// Completes the websocket handshake, then closes the socket.
    async fn closing_after_handshake() -> Self {
        Self::start(false).await
    }

    async fn start(serve: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("addr"));
        let state = Arc::new(ServerState::default());
        let shared = Arc::clone(&state);
        tokio::spawn(async move {
            let mut next_sub_id = 100u64;
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let seen = Arc::clone(&shared);
                // The error type is the handshake callback's, not this test's.
                #[allow(clippy::result_large_err)]
                let capture = move |request: &Request, response: Response| {
                    let key = request
                        .headers()
                        .get("x-api-key")
                        .map(|v| v.to_str().expect("ascii header").to_string());
                    seen.api_keys.lock().expect("server lock").push(key);
                    Ok(response)
                };
                let Ok(socket) = tokio_tungstenite::accept_hdr_async(tcp, capture).await else {
                    continue;
                };
                shared.accepted.fetch_add(1, Ordering::SeqCst);
                if !serve {
                    drop(socket);
                    continue;
                }
                shared.open.fetch_add(1, Ordering::SeqCst);
                let (mut sink, mut stream) = socket.split();
                let (out, mut out_rx) = mpsc::unbounded_channel::<Message>();
                *shared.newest.lock().expect("server lock") = Some(Peer {
                    out: out.clone(),
                    account_subs: Vec::new(),
                });
                tokio::spawn(async move {
                    while let Some(frame) = out_rx.recv().await {
                        if sink.send(frame).await.is_err() {
                            break;
                        }
                    }
                });
                let first_sub_id = next_sub_id;
                next_sub_id += 1_000;
                let peer_state = Arc::clone(&shared);
                tokio::spawn(async move {
                    let mut sub_id = first_sub_id;
                    while let Some(Ok(frame)) = stream.next().await {
                        let Message::Text(text) = frame else {
                            continue;
                        };
                        let request: Value = serde_json::from_str(&text).expect("json request");
                        let method = request["method"].as_str().unwrap_or_default();
                        if !method.ends_with("Subscribe") {
                            continue;
                        }
                        sub_id += 1;
                        let mut newest = peer_state.newest.lock().expect("server lock");
                        let Some(peer) = newest.as_mut().filter(|p| p.out.same_channel(&out))
                        else {
                            continue;
                        };
                        if method == "accountSubscribe" {
                            peer.account_subs.push(sub_id);
                        }
                        let reply =
                            json!({"jsonrpc": "2.0", "id": request["id"], "result": sub_id});
                        let _ = peer.out.send(Message::Text(reply.to_string().into()));
                    }
                    peer_state.open.fetch_sub(1, Ordering::SeqCst);
                    let mut newest = peer_state.newest.lock().expect("server lock");
                    if newest.as_ref().is_some_and(|p| p.out.same_channel(&out)) {
                        *newest = None;
                    }
                });
            }
        });
        Self { url, state }
    }

    fn accepted(&self) -> usize {
        self.state.accepted.load(Ordering::SeqCst)
    }

    fn open(&self) -> usize {
        self.state.open.load(Ordering::SeqCst)
    }

    fn api_keys(&self) -> Vec<Option<String>> {
        self.state.api_keys.lock().expect("server lock").clone()
    }

    /// `accountSubscribe` requests acknowledged on the newest open socket.
    fn account_subscriptions(&self) -> usize {
        self.state
            .newest
            .lock()
            .expect("server lock")
            .as_ref()
            .map_or(0, |p| p.account_subs.len())
    }

    /// Push one `accountNotification` per account subscription of the
    /// newest open socket.
    fn notify_account(&self, slot: u64, bytes: &[u8]) {
        let newest = self.state.newest.lock().expect("server lock");
        let peer = newest.as_ref().expect("an open socket");
        let data = base64::engine::general_purpose::STANDARD.encode(bytes);
        for sub_id in &peer.account_subs {
            let frame = json!({
                "jsonrpc": "2.0",
                "method": "accountNotification",
                "params": {
                    "subscription": sub_id,
                    "result": {"context": {"slot": slot}, "value": {"data": [data, "base64"]}},
                },
            });
            peer.out
                .send(Message::Text(frame.to_string().into()))
                .expect("socket open");
        }
    }
}

/// Above the capture slot of the instrument the scripted venue serves by
/// REST: a notification below it is dropped as stale once a reconcile ran.
const FIRST_SLOT: u64 = 500_000_000;
/// Two books the REST instrument does not show, as raw (bid, ask).
const BOOK_ONE: (i64, i64) = (76_700_000_000, 76_800_000_000);
const BOOK_TWO: (i64, i64) = (77_700_000_000, 77_800_000_000);

fn spot() -> InstrumentId {
    InstrumentId::from("WSOL-USDC.DERIVERSE")
}

fn subscribe(client: &mut DeriverseDataClient) {
    client
        .subscribe_quotes(SubscribeQuotes::new(
            spot(),
            Some(ClientId::from("DERIVERSE")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect("subscribe_quotes");
}

/// A connected data client over the scripted venue and `server`, and the
/// receiver of the events it emits.
async fn connected(server: &PubsubServer) -> (DeriverseDataClient, UnboundedReceiver<DataEvent>) {
    connected_with(server, None).await
}

async fn connected_with(
    server: &PubsubServer,
    api_key_path: Option<PathBuf>,
) -> (DeriverseDataClient, UnboundedReceiver<DataEvent>) {
    let (tx, rx) = mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);
    let config = DeriverseDataClientConfig {
        ws_url: Some(server.url.clone()),
        api_key_path,
        ..DeriverseDataClientConfig::default()
    };
    let mut client = DeriverseDataClient::new(ClientId::from("DERIVERSE"), config)
        .expect("data client")
        .with_rpc(Arc::new(ScriptedRpc::mainnet()));
    client.connect().await.expect("connect");
    (client, rx)
}

/// The server pushes `book` at `slot`; the quote of that book arrives
/// within 2 s. Quotes of other books (the REST reconcile's) are passed over.
async fn assert_quote_arrives(
    server: &PubsubServer,
    rx: &mut UnboundedReceiver<DataEvent>,
    slot: u64,
    book: (i64, i64),
) {
    eventually(|| server.account_subscriptions() == 1).await;
    server.notify_account(slot, &instr_snapshot_with_tob(book.0, book.1));
    let pushed = (book.0 as f64 / 1e9, book.1 as f64 / 1e9);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let event = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no quote of the book pushed at slot {slot} within 2 s"))
            .expect("open channel");
        if let DataEvent::Data(Data::Quote(quote)) = event {
            assert_eq!(quote.instrument_id, spot());
            if (quote.bid_price.as_f64(), quote.ask_price.as_f64()) == pushed {
                return;
            }
        }
    }
}

#[tokio::test]
async fn quotes_flow_again_after_disconnect_then_connect() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    subscribe(&mut client);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;

    client.disconnect().await.expect("disconnect");
    eventually(|| server.open() == 0).await;
    client.connect().await.expect("connect again");

    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 100, BOOK_TWO).await;
    assert_eq!((server.accepted(), server.open()), (2, 1));
}

#[tokio::test]
async fn a_list_subscription_serves_its_known_members_and_names_them_in_the_error() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    // The unknown member comes first: it does not stop the one after it.
    let unknown = InstrumentId::from("NOPE-USDC.DERIVERSE");
    let error = client
        .subscribe_quotes(SubscribeQuotes::new(
            vec![unknown, spot()],
            Some(ClientId::from("DERIVERSE")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .expect_err("one member is outside the directory");
    let partial = error
        .downcast_ref::<SubscriptionError>()
        .expect("the error lists the accepted members");
    assert_eq!(partial.instrument_ids_accepted, [spot()]);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;
}

#[tokio::test]
async fn quotes_flow_again_after_stop_then_connect() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    subscribe(&mut client);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;

    client.stop().expect("stop");
    eventually(|| server.open() == 0).await;
    client.connect().await.expect("connect again");

    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 100, BOOK_TWO).await;
    assert_eq!((server.accepted(), server.open()), (2, 1));
}

/// `reset` forgets the subscriptions: the session it ends leaves no socket
/// behind, and a new subscription on the next session delivers.
#[tokio::test]
async fn reset_closes_the_socket_and_a_new_subscription_delivers() {
    let server = PubsubServer::serving().await;
    let (mut client, mut rx) = connected(&server).await;
    subscribe(&mut client);
    assert_quote_arrives(&server, &mut rx, FIRST_SLOT, BOOK_ONE).await;

    client.reset().expect("reset");
    eventually(|| server.open() == 0).await;
    client.connect().await.expect("connect again");
    subscribe(&mut client);

    assert_quote_arrives(&server, &mut rx, FIRST_SLOT + 100, BOOK_TWO).await;
    assert_eq!((server.accepted(), server.open()), (2, 1));
}

/// The reconcile pass is waiting on its read of the instrument when `stop`
/// ends the session. The read is then answered with a book no quote has
/// shown: a pass that outlived the session would emit it.
#[tokio::test]
async fn a_reconcile_pass_waiting_on_a_read_emits_nothing_after_stop() {
    let server = PubsubServer::serving().await;
    let (tx, mut rx) = mpsc::unbounded_channel::<DataEvent>();
    replace_data_event_sender(tx);
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let config = DeriverseDataClientConfig {
        ws_url: Some(server.url.clone()),
        reconcile_interval_secs: 1,
        ..DeriverseDataClientConfig::default()
    };
    let mut client = DeriverseDataClient::new(ClientId::from("DERIVERSE"), config)
        .expect("data client")
        .with_rpc(Arc::clone(&rpc) as Arc<dyn SolanaRpc>);
    client.connect().await.expect("connect");
    subscribe(&mut client);

    rpc.hold_account_reads(true);
    eventually(|| rpc.account_reads_waiting() == 1).await;
    client.stop().expect("stop");
    while rx.try_recv().is_ok() {}
    rpc.set_account(
        &instr0_pubkey(),
        &[FIRST_SLOT],
        instr_snapshot_with_tob(BOOK_ONE.0, BOOK_ONE.1),
    );
    rpc.hold_account_reads(false);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let after_stop: Vec<String> = std::iter::from_fn(|| rx.try_recv().ok())
        .filter_map(|event| match event {
            DataEvent::Data(Data::Quote(quote)) => Some(quote.to_string()),
            _ => None,
        })
        .collect();
    assert!(after_stop.is_empty(), "quotes after stop: {after_stop:?}");
}

/// Without a delay the actor reconnects as fast as the peer closes: hundreds
/// of handshakes in this window. With a 250 ms first delay that doubles, the
/// sockets open at 0, 250 and 750 ms.
#[tokio::test]
async fn a_socket_closed_after_the_handshake_is_retried_with_a_growing_delay() {
    let server = PubsubServer::closing_after_handshake().await;
    let ws = DeriverseRpcSubscriptionClient::new(server.url.clone(), Commitment::Confirmed, None);
    let _slots = ws.slot_subscribe();
    ws.connect();
    tokio::time::sleep(Duration::from_millis(600)).await;
    ws.disconnect();

    let sockets = server.accepted();
    assert!(
        (2..=3).contains(&sockets),
        "expected 2 sockets in 600 ms (3 at most), got {sockets}"
    );
}

/// The data client's sockets authenticate by header, on the first session
/// and on the one after a reconnect; a client without a key sends none.
#[tokio::test]
async fn every_websocket_handshake_carries_the_api_key() {
    let key_path = std::env::temp_dir().join(format!("{}-apikey-feed", std::process::id()));
    std::fs::write(&key_path, "k-5e2b-secret\n").expect("write key file");
    let server = PubsubServer::serving().await;
    let (mut client, _rx) = connected_with(&server, Some(key_path)).await;
    eventually(|| server.accepted() == 1).await;
    client.disconnect().await.expect("disconnect");
    client.connect().await.expect("connect again");
    eventually(|| server.accepted() == 2).await;
    let key = Some("k-5e2b-secret".to_string());
    assert_eq!(server.api_keys(), [key.clone(), key]);

    let keyless = PubsubServer::serving().await;
    let (_client, _rx) = connected(&keyless).await;
    eventually(|| keyless.accepted() == 1).await;
    assert_eq!(keyless.api_keys(), [None]);
}
