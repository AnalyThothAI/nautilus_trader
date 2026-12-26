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
    num::NonZeroUsize,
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
        time::{Instant, sleep_until, timeout},
    },
    transport::{BoxedWsTransport, Message, TransportError},
};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

type Halves = (MessageWriter, MessageReader);

/// An open connection and what it received while it was measured.
struct Candidate {
    halves: Halves,
    received: VecDeque<Message>,
    /// The round trip that counts, or `None` when a ping was not answered in time.
    round_trip: Option<Duration>,
}

/// Runs `dial` once for each candidate at the same time and returns the fastest connection.
///
/// `dial` receives the number of the candidate, from zero. A candidate that fails or closes before
/// it is measured is dropped. One that leaves a ping unanswered ranks last, so a server that ignores
/// pings still yields a connection. The first error is returned when every candidate fails.
pub(super) async fn connect_fastest<F, D, E>(
    policy: &FastestConnectionPolicy,
    dial: D,
) -> Result<Halves, E>
where
    E: From<TransportError>,
    F: Future<Output = Result<Halves, E>>,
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
                first_error.get_or_insert(e.into());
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
        return Err(first_error.unwrap_or_else(|| TransportError::ConnectionClosed.into()));
    };
    log::info!(
        "Keeping the fastest of {} WebSocket connections, {}ping round trips (ms): {round_trips}",
        policy.candidates,
        policy.ping_interval.map_or("", |_| "mean "),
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

    fastest.into_halves().map_err(Into::into)
}

async fn measure(
    (mut writer, mut reader): Halves,
    policy: &FastestConnectionPolicy,
) -> Result<Candidate, TransportError> {
    let mut received = VecDeque::new();
    let halves = (&mut writer, &mut reader);
    let round_trip = match policy.ping_interval {
        None => {
            let pings = shortest_round_trip(halves, &mut received, policy.pings);
            timeout(policy.timeout, pings).await
        }
        Some(interval) => {
            let count = u32::try_from(policy.pings.get()).unwrap_or(u32::MAX);
            let last_ping = interval.saturating_mul(count - 1);
            let pings = mean_round_trip(halves, &mut received, count, interval);
            timeout(last_ping.saturating_add(policy.timeout), pings).await
        }
    };

    Ok(Candidate {
        halves: (writer, reader),
        received,
        round_trip: round_trip.ok().transpose()?,
    })
}

/// Sends each ping after the answer to the one before.
async fn shortest_round_trip(
    (writer, reader): (&mut MessageWriter, &mut MessageReader),
    received: &mut VecDeque<Message>,
    pings: NonZeroUsize,
) -> Result<Duration, TransportError> {
    let mut shortest = Duration::MAX;

    for sequence in 0..pings.get() {
        let payload = Bytes::copy_from_slice(&sequence.to_be_bytes());
        let sent = Instant::now();
        writer.send(Message::Ping(payload.clone())).await?;

        loop {
            match next_message(reader).await? {
                Message::Pong(echo) if echo == payload => break,
                message => received.push_back(message),
            }
        }

        shortest = shortest.min(sent.elapsed());
    }

    Ok(shortest)
}

/// Sends the pings at a fixed pace, so a late answer does not hold back the next ping.
async fn mean_round_trip(
    (writer, reader): (&mut MessageWriter, &mut MessageReader),
    received: &mut VecDeque<Message>,
    pings: u32,
    interval: Duration,
) -> Result<Duration, TransportError> {
    let mut sequence = 0;
    let mut next_ping = Instant::now();
    let mut unanswered = VecDeque::new();
    let mut total = Duration::ZERO;

    while sequence < pings || !unanswered.is_empty() {
        tokio::select! {
            biased;
            () = sleep_until(next_ping), if sequence < pings => {
                let payload = Bytes::copy_from_slice(&sequence.to_be_bytes());
                unanswered.push_back((payload.clone(), Instant::now()));
                writer.send(Message::Ping(payload)).await?;
                sequence += 1;
                next_ping += interval;
            }
            message = next_message(reader) => {
                let message = message?;
                let answered = match &message {
                    Message::Pong(echo) => unanswered.iter().position(|(payload, _)| payload == echo),
                    _ => None,
                };
                let Some(latest) = answered else {
                    received.push_back(message);
                    continue;
                };

                // A server may answer only the latest of the pings it has read (RFC 6455, 5.5.3)
                let now = Instant::now();
                total += unanswered
                    .drain(..=latest)
                    .map(|(_, sent)| now - sent)
                    .sum::<Duration>();
            }
        }
    }

    Ok(total / pings)
}

async fn next_message(reader: &mut MessageReader) -> Result<Message, TransportError> {
    match reader.next().await {
        Some(Ok(Message::Close(frame))) => Err(TransportError::ClosedByPeer(frame)),
        Some(message) => message,
        None => Err(TransportError::ConnectionClosed),
    }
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
        pin::Pin,
        sync::Arc,
        task::{Context, Poll},
        time::Duration,
    };

    use futures_util::{Sink, SinkExt, Stream, StreamExt};
    use rstest::rstest;
    use tokio::{
        net::{TcpListener, TcpStream},
        sync::mpsc,
        task::{self, JoinHandle},
        time::{Instant, sleep, timeout},
    };
    use tokio_tungstenite::{
        accept_async,
        tungstenite::{
            Message as WsMessage,
            protocol::frame::{CloseFrame, coding::CloseCode},
        },
    };
    use ustr::Ustr;

    use super::measure;
    use crate::{
        mode::ConnectionMode,
        ratelimiter::{RateLimiter, quota::Quota},
        transport::{BoxedWsTransport, Message, TransportError},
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
        /// Answers every other ping after this many milliseconds and the rest at once.
        LateAtTimes(u64),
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

        let mut delays = match behavior {
            Behavior::Answer(delay) => [delay; 2],
            Behavior::LateAtTimes(delay) => [0, delay],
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
        }
        .map(Duration::from_millis);

        while let Some(Ok(message)) = websocket.next().await {
            match message {
                // The library queues the pong and writes it on the next read
                WsMessage::Ping(_) => {
                    _ = seen.send(Seen::Ping(number));
                    sleep(delays[0]).await;
                    delays.reverse();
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
            ping_interval: None,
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
    #[case::shortest_round_trip(None, "greeting 0")]
    #[case::mean_round_trip(Some(Duration::from_millis(20)), "greeting 1")]
    #[tokio::test]
    async fn test_ping_interval_compares_the_mean(
        #[case] ping_interval: Option<Duration>,
        #[case] greeting: &str,
    ) {
        let server = Server::start(vec![Behavior::LateAtTimes(80), Behavior::Answer(15)]).await;
        let (handler, mut messages) = channel_message_handler();

        let _client = WebSocketClient::builder()
            .config(config(server.port, TransportBackend::default()))
            .message_handler(handler)
            .fastest_connection(FastestConnectionPolicy {
                pings: NonZeroUsize::new(4).unwrap(),
                ping_interval,
                ..policy(2)
            })
            .connect()
            .await
            .unwrap();

        assert_eq!(next_text(&mut messages).await, greeting);
    }

    /// A connection to a server that a test plays itself, so that paused time makes round trips
    /// exact.
    struct Played {
        written: mpsc::UnboundedSender<(Instant, Message)>,
        incoming: mpsc::UnboundedReceiver<Message>,
    }

    impl Stream for Played {
        type Item = Result<Message, TransportError>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.incoming.poll_recv(cx).map(|message| message.map(Ok))
        }
    }

    impl Sink<Message> for Played {
        type Error = TransportError;

        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn start_send(self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
            self.written
                .send((Instant::now(), item))
                .map_err(|_| TransportError::ConnectionClosed)
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    // The server takes the pings one after another and spends the given time on each. `None` leaves
    // a ping to the answer of a later one.
    #[rstest]
    #[case::on_time([Some(10), Some(20), Some(30)], Some(20))]
    #[case::late_answer_delays_the_next_ones([Some(250), Some(10), Some(10)], Some(160))]
    #[case::one_answer_for_two_pings([None, Some(20), Some(10)], Some(50))]
    #[case::last_answer_missing([Some(10), Some(10), None], None)]
    #[tokio::test(start_paused = true)]
    async fn test_mean_round_trip_of_paced_pings(
        #[case] answers: [Option<u64>; 3],
        #[case] expected_ms: Option<u64>,
    ) {
        let (written, mut pings) = mpsc::unbounded_channel();
        let (outgoing, incoming) = mpsc::unbounded_channel();
        let connection: BoxedWsTransport = Box::pin(Played { written, incoming });
        let started = Instant::now();

        let server = task::spawn(async move {
            let mut sent_ms = Vec::new();

            for answer in answers {
                let (sent, Message::Ping(payload)) = pings.recv().await.unwrap() else {
                    panic!("only pings are expected");
                };
                sent_ms.push((sent - started).as_millis());

                if let Some(delay) = answer {
                    sleep(Duration::from_millis(delay)).await;
                    outgoing.send(Message::Pong(payload)).unwrap();
                }
            }
            (sent_ms, outgoing)
        });

        let policy = FastestConnectionPolicy {
            pings: NonZeroUsize::new(3).unwrap(),
            ping_interval: Some(Duration::from_millis(100)),
            ..policy(2)
        };
        let candidate = measure(connection.split(), &policy).await.unwrap();

        assert_eq!(candidate.round_trip, expected_ms.map(Duration::from_millis));
        assert!(candidate.received.is_empty());
        let (sent_ms, _outgoing) = server.await.unwrap();
        assert_eq!(sent_ms, [0, 100, 200]);
        if expected_ms.is_none() {
            assert_eq!(started.elapsed(), Duration::from_millis(700));
        }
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
