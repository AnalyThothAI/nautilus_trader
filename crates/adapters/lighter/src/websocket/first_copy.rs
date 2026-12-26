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

//! The first copy of each order update, where two connections carry the same account.

use std::time::Duration;

use nautilus_common::cache::fifo::FifoCacheMap;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use crate::{
    http::models::LighterOrder,
    websocket::{messages::ExecutionReport, parse::parse_optional_order_timestamp},
};

// Orders and trades remembered. A connection lags the other by seconds at most.
const REMEMBERED: usize = 10_000;
// A repeat this much later than its first copy is counted as a late delivery avoided
const LATE: Duration = Duration::from_millis(100);
const REPEATS_PER_LOG: u64 = 1_000;

/// The connection an account update came over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AccountSocket {
    /// Carries every private stream, and transactions unless they have their own connection.
    Main,
    /// Only listens to the account's orders and trades.
    Copy,
}

/// Puts the updates of one order in sequence: the venue's time of the update, the version of its
/// last modification, what it has filled, and whether it has ended. `transaction_time` is no use
/// here, as it stays that of the create. The version is the number the sender of a modification
/// may give it and does not count updates, so it only decides within one millisecond.
type OrderVersion = (UnixNanos, u64, Decimal, bool);

fn version_of(order: &LighterOrder) -> Option<OrderVersion> {
    let updated = [order.updated_at, order.created_at, order.timestamp]
        .into_iter()
        .filter_map(|time| parse_optional_order_timestamp(time).ok())
        .max()
        .filter(|time| *time != UnixNanos::default())?;
    Some((
        updated,
        order.order_version.unwrap_or_default(),
        order.filled_base_amount,
        order.status.is_terminal(),
    ))
}

#[derive(Debug)]
struct Seen<T> {
    what: T,
    socket: AccountSocket,
    at: tokio::time::Instant,
}

/// Drops the order updates one connection repeats after the other.
///
/// Each connection delivers an order's updates in sequence, so an update no newer than one taken
/// from the other connection has been acted on or superseded. Passing it on would let an order
/// that has ended look open again. Updates from the connection that delivered the newest one pass
/// as they do without a second connection.
///
/// Every trade passes. The dispatch takes each trade ID once, and only after the trade has been
/// processed, so a copy that fails does not cost the fill.
#[derive(Debug)]
pub(crate) struct FirstCopies {
    orders: FifoCacheMap<i64, Seen<OrderVersion>, REMEMBERED>,
    trades: FifoCacheMap<i64, Seen<()>, REMEMBERED>,
    repeats: u64,
    copy_first: u64,
    late: u64,
}

impl FirstCopies {
    pub(crate) fn new() -> Self {
        Self {
            orders: FifoCacheMap::new(),
            trades: FifoCacheMap::new(),
            repeats: 0,
            copy_first: 0,
            late: 0,
        }
    }

    /// Keeps the order updates this connection is the first to bring, and every trade.
    pub(crate) fn keep(
        &mut self,
        mut reports: Vec<ExecutionReport>,
        socket: AccountSocket,
        now: tokio::time::Instant,
    ) -> Vec<ExecutionReport> {
        reports.retain(|report| match report {
            ExecutionReport::Settlement(_) => socket == AccountSocket::Main,
            ExecutionReport::Order(order) => self.keep_order(order, socket, now),
            ExecutionReport::Fill(trade) => {
                self.count_trade(trade.trade_id, socket, now);
                true
            }
        });
        reports
    }

    fn keep_order(
        &mut self,
        order: &LighterOrder,
        socket: AccountSocket,
        now: tokio::time::Instant,
    ) -> bool {
        // Without the venue's time there is no telling news from a repeat
        let Some(version) = version_of(order) else {
            return socket == AccountSocket::Main;
        };

        if let Some(seen) = self.orders.get(&order.order_index)
            && version <= seen.what
        {
            if seen.socket != socket {
                let (first, at) = (seen.socket, seen.at);
                self.repeated(first, now.duration_since(at), version == seen.what);
                return false;
            }
            return true;
        }

        self.orders.insert(
            order.order_index,
            Seen {
                what: version,
                socket,
                at: now,
            },
        );
        true
    }

    fn count_trade(&mut self, trade_id: i64, socket: AccountSocket, now: tokio::time::Instant) {
        if let Some(seen) = self.trades.get(&trade_id) {
            if seen.socket != socket {
                let (first, at) = (seen.socket, seen.at);
                self.repeated(first, now.duration_since(at), true);
            }
            return;
        }

        self.trades.insert(
            trade_id,
            Seen {
                what: (),
                socket,
                at: now,
            },
        );
    }

    fn repeated(&mut self, first: AccountSocket, after: Duration, same: bool) {
        self.repeats += 1;

        if first == AccountSocket::Copy && same {
            self.copy_first += 1;

            if after >= LATE {
                self.late += 1;
            }
        }

        if self.repeats.is_multiple_of(REPEATS_PER_LOG) {
            log::info!("{}", self.summary());
        }
    }

    /// How often the second connection was ahead.
    pub(crate) fn summary(&self) -> String {
        format!(
            "Lighter account updates seen on both connections: {}, first on the second one: {}, \
             of those {} ms or more ahead: {}",
            self.repeats,
            self.copy_first,
            LATE.as_millis(),
            self.late,
        )
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::{Value, json};

    use super::*;

    const CREATED: i64 = 1_777_941_383_576;

    fn order(updated_ms: i64, filled: &str, status: &str) -> ExecutionReport {
        let frame: Value = serde_json::from_str(include_str!(
            "../../test_data/ws_account_orders_update.json"
        ))
        .unwrap();
        let mut order = frame["orders"]["0"][0].clone();
        order["updated_at"] = json!(CREATED + updated_ms);
        order["filled_base_amount"] = json!(filled);
        order["status"] = json!(status);
        ExecutionReport::Order(serde_json::from_value(order).unwrap())
    }

    fn fill(trade_id: i64) -> ExecutionReport {
        let frame: Value = serde_json::from_str(include_str!(
            "../../test_data/ws_account_all_trades_update.json"
        ))
        .unwrap();
        let mut trade = frame["trades"]["0"][0].clone();
        trade["trade_id"] = json!(trade_id);
        ExecutionReport::Fill(serde_json::from_value(trade).unwrap())
    }

    fn passes(first: &mut FirstCopies, socket: AccountSocket, report: ExecutionReport) -> bool {
        !first
            .keep(vec![report], socket, tokio::time::Instant::now())
            .is_empty()
    }

    #[rstest]
    #[case(AccountSocket::Main, AccountSocket::Copy)]
    #[case(AccountSocket::Copy, AccountSocket::Main)]
    fn an_ended_order_is_not_reopened_by_the_slower_connection(
        #[case] fast: AccountSocket,
        #[case] slow: AccountSocket,
    ) {
        let mut first = FirstCopies::new();
        assert!(passes(&mut first, fast, order(0, "0", "open")));
        assert!(passes(&mut first, fast, order(20, "0", "canceled")));
        assert!(!passes(&mut first, slow, order(0, "0", "open")));
        assert!(!passes(&mut first, slow, order(20, "0", "canceled")));
    }

    #[rstest]
    fn either_connection_can_bring_the_next_update_first() {
        let mut first = FirstCopies::new();
        assert!(passes(
            &mut first,
            AccountSocket::Main,
            order(0, "0", "open")
        ));
        assert!(!passes(
            &mut first,
            AccountSocket::Copy,
            order(0, "0", "open")
        ));
        assert!(passes(
            &mut first,
            AccountSocket::Copy,
            order(5, "0.0010", "open")
        ));
        assert!(passes(
            &mut first,
            AccountSocket::Main,
            order(9, "0.0020", "open")
        ));
        assert!(!passes(
            &mut first,
            AccountSocket::Copy,
            order(9, "0.0020", "open")
        ));
        assert_eq!(first.repeats, 2);
    }

    /// A connection may merge two updates into the later one.
    #[rstest]
    fn an_update_the_faster_connection_skipped_is_old_news() {
        let mut first = FirstCopies::new();
        assert!(passes(
            &mut first,
            AccountSocket::Copy,
            order(20, "0", "canceled")
        ));
        assert!(!passes(
            &mut first,
            AccountSocket::Main,
            order(0, "0", "open")
        ));
    }

    #[rstest]
    fn a_fill_or_the_end_within_the_same_millisecond_is_newer() {
        let mut first = FirstCopies::new();
        assert!(passes(
            &mut first,
            AccountSocket::Main,
            order(0, "0", "open")
        ));
        assert!(passes(
            &mut first,
            AccountSocket::Copy,
            order(0, "0.0010", "open")
        ));
        assert!(passes(
            &mut first,
            AccountSocket::Main,
            order(0, "0.0010", "canceled")
        ));
        assert!(!passes(
            &mut first,
            AccountSocket::Copy,
            order(0, "0.0010", "canceled")
        ));
    }

    #[rstest]
    #[case::newer(8, true)]
    #[case::same(7, false)]
    #[case::older(6, false)]
    fn a_versioned_modification_decides_within_the_same_millisecond(
        #[case] version: u64,
        #[case] expected: bool,
    ) {
        let modified = |version| {
            let ExecutionReport::Order(mut order) = order(0, "0", "open") else {
                unreachable!()
            };
            order.order_version = Some(version);
            ExecutionReport::Order(order)
        };
        let mut first = FirstCopies::new();
        assert!(passes(&mut first, AccountSocket::Copy, modified(7)));
        assert_eq!(
            passes(&mut first, AccountSocket::Main, modified(version)),
            expected
        );
    }

    /// As without a second connection, for instance after a resubscription.
    #[rstest]
    fn repeats_on_one_connection_pass() {
        let mut first = FirstCopies::new();

        for _ in 0..2 {
            assert!(passes(
                &mut first,
                AccountSocket::Main,
                order(0, "0", "open")
            ));
            assert!(passes(&mut first, AccountSocket::Main, fill(7)));
        }
        assert_eq!(first.repeats, 0);
    }

    #[rstest]
    fn an_order_without_a_venue_time_comes_from_the_main_connection_only() {
        let untimed = || {
            let ExecutionReport::Order(mut order) = order(0, "0", "open") else {
                unreachable!()
            };
            (order.updated_at, order.created_at, order.timestamp) = (0, 0, 0);
            ExecutionReport::Order(order)
        };
        let mut first = FirstCopies::new();
        assert!(!passes(&mut first, AccountSocket::Copy, untimed()));
        assert!(passes(&mut first, AccountSocket::Main, untimed()));
    }

    #[rstest]
    fn every_trade_passes_and_late_deliveries_are_counted() {
        let mut first = FirstCopies::new();
        let start = tokio::time::Instant::now();
        let mut told = |socket, id, ms| {
            let at = start + Duration::from_millis(ms);
            assert_eq!(first.keep(vec![fill(id)], socket, at).len(), 1);
        };
        told(AccountSocket::Copy, 1, 0);
        told(AccountSocket::Main, 1, 99);
        told(AccountSocket::Copy, 2, 100);
        told(AccountSocket::Main, 2, 200);
        told(AccountSocket::Main, 3, 200);
        told(AccountSocket::Copy, 3, 900);
        assert_eq!((first.repeats, first.copy_first, first.late), (3, 2, 1));
    }
}
