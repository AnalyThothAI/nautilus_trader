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

//! Round trips of the heartbeats, which show how late the server of a connection answers.

use std::{fmt::Display, time::Duration};

/// Heartbeats in one summary, ten minutes at one every 30 seconds.
const SUMMARY_LEN: usize = 20;

/// An answer that takes this much longer than the fastest of the summary is late.
const LATE_BY: Duration = Duration::from_millis(20);

/// Collects the heartbeats of one connection.
#[derive(Debug, Default)]
pub(super) struct HeartbeatRoundTrips {
    sent: Option<tokio::time::Instant>,
    round_trips: Vec<Duration>,
}

impl HeartbeatRoundTrips {
    pub(super) fn on_sent(&mut self) {
        self.sent = Some(tokio::time::Instant::now());
    }

    /// Returns a summary with every [`SUMMARY_LEN`]th answer.
    pub(super) fn on_answered(&mut self) -> Option<HeartbeatSummary> {
        self.round_trips.push(self.sent.take()?.elapsed());

        if self.round_trips.len() < SUMMARY_LEN {
            return None;
        }

        let summary = HeartbeatSummary::new(&self.round_trips);
        self.round_trips.clear();
        summary
    }
}

/// The round trips of [`SUMMARY_LEN`] heartbeats on one connection.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct HeartbeatSummary {
    fastest: Duration,
    mean: Duration,
    late: usize,
}

impl HeartbeatSummary {
    fn new(round_trips: &[Duration]) -> Option<Self> {
        let fastest = *round_trips.iter().min()?;
        let count = u32::try_from(round_trips.len()).ok()?;

        Some(Self {
            fastest,
            mean: round_trips.iter().sum::<Duration>() / count,
            late: round_trips
                .iter()
                .filter(|round_trip| **round_trip > fastest + LATE_BY)
                .count(),
        })
    }
}

impl Display for HeartbeatSummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "fastest {:.1} ms, mean {:.1} ms, {} of {SUMMARY_LEN} later than the fastest by over {} ms",
            self.fastest.as_secs_f64() * 1e3,
            self.mean.as_secs_f64() * 1e3,
            self.late,
            LATE_BY.as_millis(),
        )
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn summary_follows_every_twentieth_answer() {
        let mut heartbeats = HeartbeatRoundTrips::default();
        assert_eq!(heartbeats.on_answered(), None, "nothing was sent");

        for summary in 0..2 {
            for sequence in 0..SUMMARY_LEN {
                heartbeats.on_sent();
                let round_trip = if sequence % 5 == 0 { 45 } else { 5 };
                tokio::time::advance(Duration::from_millis(round_trip)).await;
                let answered = heartbeats.on_answered();

                if sequence < SUMMARY_LEN - 1 {
                    assert_eq!(answered, None, "summary {summary}, answer {sequence}");
                } else {
                    assert_eq!(
                        answered.unwrap().to_string(),
                        "fastest 5.0 ms, mean 13.0 ms, 4 of 20 later than the fastest by over 20 ms",
                    );
                }
            }
        }
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn unanswered_heartbeat_is_left_out() {
        let mut heartbeats = HeartbeatRoundTrips::default();
        heartbeats.on_sent();
        tokio::time::advance(Duration::from_secs(30)).await;
        heartbeats.on_sent();
        tokio::time::advance(Duration::from_millis(5)).await;

        assert_eq!(heartbeats.on_answered(), None);
        assert_eq!(heartbeats.round_trips, [Duration::from_millis(5)]);
        assert_eq!(heartbeats.on_answered(), None);
        assert_eq!(heartbeats.round_trips.len(), 1);
    }
}
