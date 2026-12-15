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

//! Reserve one request before signing. Refund a reservation only if known unsent.

use std::{collections::VecDeque, num::NonZeroU32, sync::Arc, time::Duration};

use nautilus_network::ratelimiter::{RateLimiter, clock::MonotonicClock, quota::Quota};
use parking_lot::Mutex;
use tokio::{sync::Notify, time::Instant};
use ustr::Ustr;

use super::{LIGHTER_TX_BUCKET, resolve_quota};
use crate::common::enums::LighterTxType;

/// Attempts at the write boundary. These are not acknowledgements or confirmed charges.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct TxCounts {
    /// Ordinary requests including scheduled cancellations and mixed batches.
    pub ordinary: u64,
    /// Pure cancel requests.
    pub cancels: u64,
    /// Individual transactions within pure cancel requests.
    pub cancel_orders: u64,
    /// All children across both classes, including cancels inside mixed batches.
    pub transactions: u64,
    /// Grid transactions subject to quota before exemptions or venue rejection.
    pub quota_candidates: u64,
    /// WS writer outcomes unknown, including dropped write futures.
    pub uncertain_ws: u64,
    /// Scheduled cancellations included in ordinary, by write time (Unix nanoseconds).
    pub renewal_times_ns: Vec<u64>,
}

/// Optional single-consumer observer across the account's HTTP and WS writers.
#[derive(Debug, Default)]
pub struct LighterTxActivity {
    counts: Mutex<TxCounts>,
    first_renewal_due_ns: Mutex<Option<u64>>,
}

impl LighterTxActivity {
    /// Atomically drains writes since the preceding account observation.
    #[must_use]
    pub fn take(&self) -> TxCounts {
        std::mem::take(&mut *self.counts.lock())
    }

    /// Returns the first periodic refresh after a successful arm, in Unix nanoseconds.
    /// Extra reconnect writes do not shift this schedule or drain it with the counts.
    #[must_use]
    pub fn first_renewal_due_ns(&self) -> Option<u64> {
        *self.first_renewal_due_ns.lock()
    }

    pub(crate) fn set_first_renewal_due_ns(&self, due: u64) {
        *self.first_renewal_due_ns.lock() = Some(due);
    }
}

pub(crate) fn cancel_only(types: &[u8]) -> bool {
    !types.is_empty() && types.iter().all(|&t| t == LighterTxType::CancelOrder as u8)
}

#[derive(Debug)]
enum Admission {
    Shared(RateLimiter<Ustr, MonotonicClock>),
    Split {
        ordinary: Arc<Window>,
        cancels: Arc<Window>,
    },
}

/// Per-client transaction admission shared by both transports.
#[derive(Debug)]
pub struct LighterTxRateLimiter {
    admission: Admission,
    activity: Option<Arc<LighterTxActivity>>,
}

impl LighterTxRateLimiter {
    pub(crate) fn shared(quota: Quota) -> Self {
        Self {
            admission: Admission::Shared(RateLimiter::new_with_quota(
                None,
                vec![(Ustr::from(LIGHTER_TX_BUCKET), quota)],
            )),
            activity: None,
        }
    }

    /// Whether pure cancels have an independent allocation.
    #[must_use]
    pub fn separate_cancels(&self) -> bool {
        matches!(self.admission, Admission::Split { .. })
    }

    fn window(&self, cancel: bool) -> Option<&Arc<Window>> {
        match &self.admission {
            Admission::Shared(_) => None,
            Admission::Split { ordinary, cancels } => Some(if cancel { cancels } else { ordinary }),
        }
    }

    pub(crate) fn record_request(&self, types: &[u8], renewal_ns: Option<u64>, uncertain_ws: bool) {
        use LighterTxType::{CancelAllOrders, CreateGroupedOrders, CreateOrder, ModifyOrder};

        let Some(activity) = &self.activity else {
            return;
        };
        let billable = [
            CreateOrder as u8,
            ModifyOrder as u8,
            CancelAllOrders as u8,
            CreateGroupedOrders as u8,
        ];
        let candidates = types.iter().filter(|t| billable.contains(t)).count() as u64;
        let mut counts = activity.counts.lock();
        if cancel_only(types) {
            counts.cancels += 1;
            counts.cancel_orders += types.len() as u64;
        } else {
            counts.ordinary += 1;
        }
        counts.transactions += types.len() as u64;
        counts.quota_candidates += candidates;
        counts.uncertain_ws += u64::from(uncertain_ws);
        if let Some(at) = renewal_ns {
            counts.renewal_times_ns.push(at);
        }
    }

    async fn acquire(&self, cancel: bool) {
        match &self.admission {
            Admission::Shared(shared) => {
                shared
                    .await_keys_ready(Some(&[Ustr::from(LIGHTER_TX_BUCKET)]))
                    .await;
            }
            Admission::Split { .. } => reserve_tx_quota(self, cancel).await.commit(),
        }
    }
}

/// Count both signers holding reservations and writes inside the last minute.
#[derive(Debug)]
struct Window {
    limit: usize,
    state: Mutex<Usage>,
    changed: Notify,
}

#[derive(Debug, Default)]
struct Usage {
    held: usize,
    sent: VecDeque<Instant>,
}

impl Window {
    fn new(limit: NonZeroU32) -> Arc<Self> {
        Arc::new(Self {
            limit: limit.get() as usize,
            state: Mutex::default(),
            changed: Notify::new(),
        })
    }

    fn try_hold(&self) -> Result<(), Option<Instant>> {
        const MINUTE: Duration = Duration::from_secs(60);
        let mut usage = self.state.lock();
        let now = Instant::now();
        while usage.sent.front().is_some_and(|&at| at + MINUTE <= now) {
            usage.sent.pop_front();
        }

        if usage.sent.len() + usage.held >= self.limit {
            return Err(usage.sent.front().map(|&at| at + MINUTE));
        }
        usage.held += 1;
        Ok(())
    }

    fn finish(&self, sent: bool) {
        let mut usage = self.state.lock();
        usage.held -= 1;
        if sent {
            usage.sent.push_back(Instant::now());
        }
        drop(usage);
        self.changed.notify_waiters();
    }
}

/// Dropping an unused reservation releases the slot. Commit ambiguous writes.
#[derive(Debug)]
#[must_use]
pub(crate) struct TxPermit(Option<Arc<Window>>);

impl TxPermit {
    pub(crate) fn commit(mut self) {
        if let Some(window) = self.0.take() {
            window.finish(true);
        }
    }
}

impl Drop for TxPermit {
    fn drop(&mut self) {
        if let Some(window) = self.0.take() {
            window.finish(false);
        }
    }
}

pub(crate) async fn reserve_tx_quota(limiter: &LighterTxRateLimiter, cancel: bool) -> TxPermit {
    let window = limiter.window(cancel).expect("split admission is enabled");
    let mut waiting = None;

    loop {
        // Register before checking usage so a simultaneous refund cannot be missed.
        let changed = window.changed.notified();
        let Err(deadline) = window.try_hold() else {
            break;
        };
        waiting.get_or_insert_with(Instant::now);

        match deadline {
            None => changed.await,
            Some(deadline) => tokio::select! {
                () = changed => {},
                () = tokio::time::sleep_until(deadline) => {},
            },
        }
    }

    if let Some(start) = waiting {
        log::debug!(
            "Lighter request quota wait: cancel_only={cancel} elapsed_us={}",
            start.elapsed().as_micros(),
        );
    }
    TxPermit(Some(Arc::clone(window)))
}

pub(crate) fn try_reserve_tx_quota(
    limiter: &LighterTxRateLimiter,
    cancel: bool,
) -> Option<TxPermit> {
    let window = limiter.window(cancel)?;
    window.try_hold().ok()?;
    Some(TxPermit(Some(Arc::clone(window))))
}

/// Builds the original shared limiter.
#[must_use]
pub fn build_tx_rate_limiter(sendtx_per_min: Option<u32>) -> Arc<LighterTxRateLimiter> {
    build_tx_rate_limiter_with_cancel(sendtx_per_min, None, None)
}

/// Builds a limiter with a send bucket and, when `cancel_per_min` is set, a separate
/// cancel-only bucket.
///
/// Requests containing only `L2CancelOrder` use the cancel bucket. Every other request,
/// including a batch that mixes cancels with other types, uses the send bucket only.
/// A missing or zero cancel quota keeps one shared bucket.
#[must_use]
pub fn build_tx_rate_limiter_with_cancel(
    sendtx_per_min: Option<u32>,
    cancel_per_min: Option<u32>,
    activity: Option<Arc<LighterTxActivity>>,
) -> Arc<LighterTxRateLimiter> {
    let Some(cancels) = cancel_per_min.and_then(NonZeroU32::new) else {
        return Arc::new(LighterTxRateLimiter {
            activity,
            ..LighterTxRateLimiter::shared(resolve_quota(sendtx_per_min))
        });
    };
    let ordinary = resolve_quota(sendtx_per_min).burst_size();
    Arc::new(LighterTxRateLimiter {
        admission: Admission::Split {
            ordinary: Window::new(ordinary),
            cancels: Window::new(cancels),
        },
        activity,
    })
}

/// Admits one ordinary request, including account-wide cancellation.
pub async fn await_tx_quota(limiter: &LighterTxRateLimiter) {
    limiter.acquire(false).await;
}

/// Admits one pure cancel request, using the shared quota if required.
pub async fn await_cancel_quota(limiter: &LighterTxRateLimiter) {
    limiter.acquire(true).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    fn allocation_is_refundable_until_write_and_independent_by_class() {
        let limiter = build_tx_rate_limiter_with_cancel(Some(1), Some(1), None);
        let first = try_reserve_tx_quota(&limiter, false).unwrap();
        assert!(try_reserve_tx_quota(&limiter, false).is_none());
        try_reserve_tx_quota(&limiter, true).unwrap().commit();
        drop(first);
        try_reserve_tx_quota(&limiter, false).unwrap().commit();
        assert!(try_reserve_tx_quota(&limiter, false).is_none());
        assert!(try_reserve_tx_quota(&limiter, true).is_none());
    }

    #[rstest::rstest]
    fn venue_shape_has_full_send_and_cancel_buckets() {
        let limiter = build_tx_rate_limiter_with_cancel(Some(2), Some(2), None);

        for cancel in [false, true] {
            for _ in 0..2 {
                try_reserve_tx_quota(&limiter, cancel).unwrap().commit();
            }
            assert!(try_reserve_tx_quota(&limiter, cancel).is_none());
        }
    }

    #[rstest::rstest]
    fn classifies_final_requests_and_drains_each_renewal_once() {
        assert!(!cancel_only(&[]));
        assert!(!cancel_only(&[15, 14]));
        assert!(!cancel_only(&[16]));
        let activity = Arc::new(LighterTxActivity::default());
        let limiter = build_tx_rate_limiter_with_cancel(Some(4), Some(1), Some(activity.clone()));
        limiter.record_request(&[15; 4], None, false);
        for _ in 0..4 {
            limiter.record_request(&[14], None, false);
        }
        assert_eq!(
            activity.take(),
            TxCounts {
                ordinary: 4,
                cancels: 1,
                cancel_orders: 4,
                transactions: 8,
                quota_candidates: 4,
                ..TxCounts::default()
            },
        );
        limiter.record_request(&[15, 14, 15, 14, 15, 14, 15, 14, 15, 14], None, false);
        limiter.record_request(&[16], Some(42), false);
        assert_eq!(
            activity.take(),
            TxCounts {
                ordinary: 2,
                cancels: 0,
                cancel_orders: 0,
                transactions: 11,
                quota_candidates: 6,
                uncertain_ws: 0,
                renewal_times_ns: vec![42],
            },
        );
        limiter.record_request(&[15, 15], None, false);
        limiter.record_request(&[15, 15], None, false);
        limiter.record_request(&[17, 28], None, false);
        let split = activity.take();
        assert_eq!(
            (
                split.cancels,
                split.cancel_orders,
                split.ordinary,
                split.quota_candidates
            ),
            (2, 4, 1, 2)
        );
        assert_eq!(activity.take(), TxCounts::default());
    }
}
