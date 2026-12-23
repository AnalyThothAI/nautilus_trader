// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Opens several connections and keeps the one with the shortest ping round trip.

use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use futures_util::{Sink, SinkExt, Stream, StreamExt, future::join_all, stream::FuturesUnordered};

use super::{
    config::FastestConnectionPolicy,
    types::{MessageReader, MessageWriter},
};
use crate::{
    dst::{
        self,
        time::{Instant, timeout},
    },
    transport::{BoxedWsTransport, Message, TransportError},
};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

type Halves = (MessageWriter, MessageReader);

/// An open connection and what it received while it was measured.
struct Candidate {
    halves: Halves,
    received: VecDeque<Message>,
    /// The shortest round trip, or `None` when a ping was not answered in time.
    round_trip: Option<Duration>,
}

/// Runs `dial` once for each candidate at the same time and returns the fastest connection.
///
/// `dial` receives the number of the candidate, from zero. A candidate that fails or closes before
/// it is measured is dropped. One that leaves a ping unanswered ranks last, so a server that ignores
/// pings still yields a connection. The first error is returned when every candidate fails.
pub(super) async fn connect_fastest<F, D>(
    policy: &FastestConnectionPolicy,
    dial: D,
) -> Result<Halves, TransportError>
where
    F: Future<Output = Result<Halves, TransportError>>,
    D: Fn(usize) -> F,
{
    let mut dials = (0..policy.candidates.get())
        .map(dial)
        .collect::<FuturesUnordered<_>>();
    let mut open = Vec::with_capacity(policy.candidates.get());
    let mut first_error = None;
    let mut deadline: Option<Instant> = None;

    // The other handshakes get a bounded time once a first connection is open. They finish before
    // any ping is sent, because a TLS handshake in the same task would delay reading the pongs.
    loop {
        let dialed = match deadline {
            None => dials.next().await,
            Some(deadline) => {
                let left = deadline.saturating_duration_since(Instant::now());
                timeout(left, dials.next()).await.unwrap_or(None)
            }
        };

        match dialed {
            Some(Ok(halves)) => {
                deadline.get_or_insert_with(|| Instant::now() + policy.timeout);
                open.push(halves);
            }
            Some(Err(e)) => {
                first_error.get_or_insert(e);
            }
            None => break,
        }
    }

    let mut measured = Vec::with_capacity(open.len());
    for result in join_all(open.into_iter().map(|halves| measure(halves, policy))).await {
        match result {
            Ok(candidate) => measured.push(candidate),
            Err(e) => {
                first_error.get_or_insert(e);
            }
        }
    }
    measured.sort_by_key(|candidate| candidate.round_trip.unwrap_or(Duration::MAX));

    let round_trips = measured
        .iter()
        .map(|candidate| {
            candidate.round_trip.map_or_else(
                || "none".to_string(),
                |round_trip| format!("{:.2}", round_trip.as_secs_f64() * 1e3),
            )
        })
        .collect::<Vec<_>>()
        .join(" ");

    let mut measured = measured.into_iter();
    let Some(fastest) = measured.next() else {
        return Err(first_error.unwrap_or(TransportError::ConnectionClosed));
    };
    log::info!(
        "Keeping the fastest of {} WebSocket connections, ping round trips (ms): {round_trips}",
        policy.candidates,
    );

    let slower = measured
        .map(|candidate| candidate.halves)
        .collect::<Vec<_>>();
    if !slower.is_empty() {
        dst::task::spawn(async move {
            join_all(slower.into_iter().map(|(mut writer, _reader)| async move {
                _ = timeout(CLOSE_TIMEOUT, writer.close()).await;
            }))
            .await;
        });
    }

    fastest.into_halves()
}

async fn measure(
    (mut writer, mut reader): Halves,
    policy: &FastestConnectionPolicy,
) -> Result<Candidate, TransportError> {
    let mut received = VecDeque::new();
    let pings = async {
        let mut shortest = Duration::MAX;

        for sequence in 0..policy.pings.get() {
            let payload = Bytes::copy_from_slice(&sequence.to_be_bytes());
            let sent = Instant::now();
            writer.send(Message::Ping(payload.clone())).await?;

            loop {
                match reader.next().await {
                    Some(Ok(Message::Pong(echo))) if echo == payload => break,
                    Some(Ok(Message::Close(frame))) => {
                        return Err(TransportError::ClosedByPeer(frame));
                    }
                    Some(Ok(message)) => received.push_back(message),
                    Some(Err(e)) => return Err(e),
                    None => return Err(TransportError::ConnectionClosed),
                }
            }

            shortest = shortest.min(sent.elapsed());
        }
        Ok(shortest)
    };

    let round_trip = match timeout(policy.timeout, pings).await {
        Ok(shortest) => Some(shortest?),
        Err(_) => None,
    };

    Ok(Candidate {
        halves: (writer, reader),
        received,
        round_trip,
    })
}

impl Candidate {
    /// Returns the connection with the messages read during the measurement still to be delivered.
    fn into_halves(self) -> Result<Halves, TransportError> {
        let (writer, reader) = self.halves;
        if self.received.is_empty() {
            return Ok((writer, reader));
        }

        let transport = reader
            .reunite(writer)
            .map_err(|e| TransportError::Other(e.to_string()))?;
        let transport: BoxedWsTransport = Box::pin(Replayed {
            received: self.received,
            transport,
        });
        Ok(transport.split())
    }
}

/// Delivers messages that were read early before those still on the wire.
struct Replayed {
    received: VecDeque<Message>,
    transport: BoxedWsTransport,
}

impl Stream for Replayed {
    type Item = Result<Message, TransportError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.received.pop_front() {
            Some(message) => Poll::Ready(Some(Ok(message))),
            None => self.transport.poll_next_unpin(cx),
        }
    }
}

impl Sink<Message> for Replayed {
    type Error = TransportError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.transport.poll_ready_unpin(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
        self.transport.start_send_unpin(item)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.transport.poll_flush_unpin(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.transport.poll_close_unpin(cx)
    }
}

#[cfg(test)]
#[cfg(not(feature = "turmoil"))]
#[cfg(not(all(feature = "simulation", madsim)))] // These tests drive real localhost sockets
#[cfg(target_os = "linux")] // Only run network tests on Linux (CI stability)
mod tests {
    use std::{
        num::{NonZeroU32, NonZeroUsize},
        sync::Arc,
        time::Duration,
    };

    use futures_util::{SinkExt, StreamExt};
    use rstest::rstest;
    use tokio::{
        net::{TcpListener, TcpStream},
        sync::mpsc,
        task::{self, JoinHandle},
        time::{sleep, timeout},
    };
    use tokio_tungstenite::{
        accept_async,
        tungstenite::{
            Message as WsMessage,
            protocol::frame::{CloseFrame, coding::CloseCode},
        },
    };
    use ustr::Ustr;

    use crate::{
        mode::ConnectionMode,
        ratelimiter::{RateLimiter, quota::Quota},
        websocket::{
            FastestConnectionPolicy, InitialConnectRetryPolicy, TransportBackend, WebSocketClient,
            WebSocketConfig, channel_message_handler,
        },
    };

    const LIMIT: Duration = Duration::from_secs(5);

    /// What the server does with one accepted connection.
    #[derive(Clone, Copy, Debug)]
    enum Behavior {
        /// Answers each ping after this many milliseconds.
        Answer(u64),
        /// Completes the handshake and then reads nothing.
        Ignore,
        /// Answers the first ping at once and then nothing.
        Stall,
        /// Completes the handshake and closes, as a server does while it restarts.
        Restart,
        /// Closes before the handshake.
        Refuse,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Seen {
        Accepted(usize),
        Ping(usize),
        Text(usize, String),
        Closed(usize),
    }

    struct Server {
        port: u16,
        seen: mpsc::UnboundedReceiver<Seen>,
        task: JoinHandle<()>,
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl Server {
        /// Greets each connection with its number, in the order of `behaviors`.
        async fn start(behaviors: Vec<Behavior>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let (seen_tx, seen) = mpsc::unbounded_channel();
            let task = task::spawn(async move {
                for (number, behavior) in behaviors.into_iter().enumerate() {
                    let (stream, _) = listener.accept().await.unwrap();
                    seen_tx.send(Seen::Accepted(number)).unwrap();
                    task::spawn(serve(stream, number, behavior, seen_tx.clone()));
                }
                std::future::pending::<()>().await;
            });

            Self { port, seen, task }
        }

        async fn next_except_pings(&mut self) -> Seen {
            loop {
                let seen = timeout(LIMIT, self.seen.recv()).await.unwrap().unwrap();
                if !matches!(seen, Seen::Ping(_)) {
                    return seen;
                }
            }
        }

        async fn accepted(&mut self, count: usize) -> Vec<usize> {
            let mut accepted = Vec::new();
            while accepted.len() < count {
                if let Seen::Accepted(number) = self.next_except_pings().await {
                    accepted.push(number);
                }
            }
            accepted
        }
    }

    async fn serve(
        stream: TcpStream,
        number: usize,
        behavior: Behavior,
        seen: mpsc::UnboundedSender<Seen>,
    ) {
        if matches!(behavior, Behavior::Refuse) {
            return;
        }

        let mut websocket = accept_async(stream).await.unwrap();
        _ = websocket
            .send(WsMessage::text(format!("greeting {number}")))
            .await;

        let delay = match behavior {
            Behavior::Answer(delay) => Duration::from_millis(delay),
            Behavior::Ignore => {
                std::future::pending::<()>().await;
                return;
            }
            Behavior::Stall => {
                _ = websocket.next().await;
                _ = websocket.flush().await;
                std::future::pending::<()>().await;
                return;
            }
            Behavior::Restart | Behavior::Refuse => {
                let frame = CloseFrame {
                    code: CloseCode::Restart,
                    reason: "restarting".into(),
                };
                _ = websocket.close(Some(frame)).await;
                return;
            }
        };

        while let Some(Ok(message)) = websocket.next().await {
            match message {
                // The library queues the pong and writes it on the next read
                WsMessage::Ping(_) => {
                    _ = seen.send(Seen::Ping(number));
                    sleep(delay).await;
                }
                WsMessage::Text(text) if text.as_str() == "disconnect" => return,
                WsMessage::Text(text) => _ = seen.send(Seen::Text(number, text.to_string())),
                WsMessage::Close(_) => _ = seen.send(Seen::Closed(number)),
                _ => {}
            }
        }
    }

    fn policy(candidates: usize) -> FastestConnectionPolicy {
        FastestConnectionPolicy {
            candidates: NonZeroUsize::new(candidates).unwrap(),
            pings: NonZeroUsize::new(2).unwrap(),
            timeout: Duration::from_millis(500),
        }
    }

    fn config(port: u16, backend: TransportBackend) -> WebSocketConfig {
        WebSocketConfig {
            url: format!("ws://127.0.0.1:{port}"),
            headers: vec![],
            heartbeat_interval_secs: None,
            heartbeat_payload: None,
            connect_timeout_ms: Some(5_000),
            reconnect_delay_initial_ms: Some(1),
            reconnect_backoff_factor: Some(1.0),
            reconnect_delay_max_ms: Some(1),
            reconnect_jitter_ms: Some(0),
            reconnect_max_attempts: None,
            heartbeat_timeout_secs: None,
            idle_timeout_ms: None,
            writer_capacity: None,
            backend,
            proxy_url: None,
            max_message_size_bytes: None,
            max_frame_size_bytes: None,
        }
    }

    async fn next_text(messages: &mut mpsc::UnboundedReceiver<WsMessage>) -> String {
        loop {
            let message = timeout(LIMIT, messages.recv()).await.unwrap().unwrap();
            if let WsMessage::Text(text) = message {
                return text.to_string();
            }
        }
    }

    #[rstest]
    #[case::tungstenite(TransportBackend::Tungstenite)]
    #[cfg_attr(
        feature = "transport-sockudo",
        case::sockudo(TransportBackend::Sockudo)
    )]
    #[tokio::test]
    async fn test_fastest_candidate_is_kept_with_its_first_messages(
        #[case] backend: TransportBackend,
    ) {
        let mut server = Server::start(vec![
            Behavior::Answer(80),
            Behavior::Answer(1),
            Behavior::Answer(40),
        ])
        .await;
        let (handler, mut messages) = channel_message_handler();

        let client = WebSocketClient::builder()
            .config(config(server.port, backend))
            .message_handler(handler)
            .fastest_connection(policy(3))
            .connect()
            .await
            .unwrap();

        assert_eq!(server.accepted(3).await, [0, 1, 2]);
        assert_eq!(next_text(&mut messages).await, "greeting 1");

        client.send_text("order".to_string(), None).await.unwrap();
        let mut after = Vec::new();
        for _ in 0..3 {
            after.push(server.next_except_pings().await);
        }
        assert!(
            after.contains(&Seen::Text(1, "order".to_string())),
            "{after:?}"
        );
        assert!(after.contains(&Seen::Closed(0)), "{after:?}");
        assert!(after.contains(&Seen::Closed(2)), "{after:?}");
        assert!(messages.try_recv().is_err());
    }

    #[rstest]
    #[case::restarting_server(vec![Behavior::Restart, Behavior::Answer(20)], "greeting 1")]
    #[case::refused(vec![Behavior::Refuse, Behavior::Answer(20)], "greeting 1")]
    #[case::no_pong_ranks_last(vec![Behavior::Ignore, Behavior::Answer(20)], "greeting 1")]
    #[case::one_fast_pong_ranks_last(vec![Behavior::Stall, Behavior::Answer(20)], "greeting 1")]
    #[case::no_pong_at_all(vec![Behavior::Ignore, Behavior::Refuse], "greeting 0")]
    #[tokio::test]
    async fn test_candidate_that_cannot_be_measured(
        #[case] behaviors: Vec<Behavior>,
        #[case] greeting: &str,
    ) {
        let server = Server::start(behaviors).await;
        let (handler, mut messages) = channel_message_handler();

        let client = WebSocketClient::builder()
            .config(config(server.port, TransportBackend::default()))
            .message_handler(handler)
            .fastest_connection(policy(2))
            .connect()
            .await
            .unwrap();

        assert_eq!(client.connection_mode(), ConnectionMode::Active);
        assert_eq!(next_text(&mut messages).await, greeting);
    }

    #[rstest]
    #[case::refused(Behavior::Refuse)]
    #[case::restarting(Behavior::Restart)]
    #[tokio::test]
    async fn test_error_when_every_candidate_fails(#[case] behavior: Behavior) {
        let server = Server::start(vec![behavior; 3]).await;
        let (handler, _messages) = channel_message_handler();

        let result = WebSocketClient::builder()
            .config(config(server.port, TransportBackend::default()))
            .message_handler(handler)
            .fastest_connection(policy(3))
            .connect()
            .await;

        assert!(result.is_err());
    }

    #[rstest]
    #[case::one_permit(1)]
    #[case::two_permits(2)]
    #[tokio::test]
    async fn test_candidates_without_a_connection_permit_are_left_out(#[case] permits: u32) {
        let mut server = Server::start(vec![Behavior::Answer(1); 4]).await;
        let (handler, _messages) = channel_message_handler();
        let key = Ustr::from("connect");
        let quota = Quota::with_period(Duration::from_secs(60))
            .unwrap()
            .allow_burst(NonZeroU32::new(permits).unwrap());
        let limiter = RateLimiter::new_with_quota(None, vec![(key, quota)]);

        let connect = WebSocketClient::builder()
            .config(config(server.port, TransportBackend::default()))
            .message_handler(handler)
            .connection_rate_limiter(Arc::new(limiter))
            .connection_rate_keys(Arc::from([key]))
            .fastest_connection(policy(4))
            .connect();
        let client = timeout(LIMIT, connect).await.unwrap().unwrap();

        assert_eq!(client.connection_mode(), ConnectionMode::Active);
        server.accepted(permits as usize).await;
        while let Ok(seen) = server.seen.try_recv() {
            assert!(!matches!(seen, Seen::Accepted(_)), "{seen:?}");
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_initial_retry_opens_one_connection() {
        let mut behaviors = vec![Behavior::Refuse; 3];
        behaviors.extend([Behavior::Answer(0); 2]);
        let mut server = Server::start(behaviors).await;
        let (handler, mut messages) = channel_message_handler();

        let _client = WebSocketClient::builder()
            .config(config(server.port, TransportBackend::default()))
            .message_handler(handler)
            .initial_connect_retry_policy(InitialConnectRetryPolicy {
                max_attempts: NonZeroU32::new(2).unwrap(),
                delay_initial: Duration::from_millis(1),
                delay_max: Duration::from_millis(1),
                backoff_factor: 1.0,
                jitter_ms: 0,
            })
            .fastest_connection(policy(3))
            .connect()
            .await
            .unwrap();

        assert_eq!(next_text(&mut messages).await, "greeting 3");
        assert_eq!(server.accepted(4).await, [0, 1, 2, 3]);
        sleep(Duration::from_millis(50)).await;
        assert!(
            server.seen.try_recv().is_err(),
            "one connection and no ping"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_reconnect_chooses_again_and_retries_with_one_connection() {
        let mut behaviors = vec![Behavior::Answer(1), Behavior::Answer(40)];
        behaviors.extend([Behavior::Refuse; 2]);
        behaviors.extend([Behavior::Answer(1); 2]);
        let mut server = Server::start(behaviors).await;
        let (handler, mut messages) = channel_message_handler();

        let client = WebSocketClient::builder()
            .config(config(server.port, TransportBackend::default()))
            .message_handler(handler)
            .fastest_connection(policy(2))
            .connect()
            .await
            .unwrap();
        assert_eq!(next_text(&mut messages).await, "greeting 0");

        client
            .send_text("disconnect".to_string(), None)
            .await
            .unwrap();

        assert_eq!(server.accepted(5).await, [0, 1, 2, 3, 4]);
        loop {
            let text = next_text(&mut messages).await;
            if text.starts_with("greeting") {
                assert_eq!(text, "greeting 4");
                break;
            }
        }
        sleep(Duration::from_millis(50)).await;
        while let Ok(seen) = server.seen.try_recv() {
            assert!(
                !matches!(seen, Seen::Accepted(_) | Seen::Ping(4)),
                "{seen:?}"
            );
        }
    }

    #[rstest]
    #[case::not_configured(None)]
    #[case::one_candidate(Some(policy(1)))]
    #[tokio::test]
    async fn test_one_connection_is_not_measured(#[case] policy: Option<FastestConnectionPolicy>) {
        let mut server = Server::start(vec![Behavior::Answer(0); 2]).await;
        let (handler, mut messages) = channel_message_handler();

        let _client = WebSocketClient::builder()
            .config(config(server.port, TransportBackend::default()))
            .message_handler(handler)
            .maybe_fastest_connection(policy)
            .connect()
            .await
            .unwrap();

        assert_eq!(next_text(&mut messages).await, "greeting 0");
        sleep(Duration::from_millis(50)).await;
        assert_eq!(server.seen.try_recv().unwrap(), Seen::Accepted(0));
        assert!(server.seen.try_recv().is_err());
    }
}
