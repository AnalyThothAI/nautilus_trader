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

use serde::{Deserialize, Serialize};

/// Configuration for `OrderMatchingEngine` instances.
///
/// With `defer_option_settlement`, automatic checks at the exact option expiry
/// timestamp cancel orders but defer settlement to `process_instrument_expiration`.
/// To settle at expiry, the caller schedules that call after processing the
/// timestamp's market data. Automatic checks after expiry can also settle.
/// Explicit contract-close events bypass this deferral.
#[derive(Clone, Debug, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
pub struct OrderMatchingEngineConfig {
    #[builder(default = true)]
    pub bar_execution: bool,
    #[builder(default)]
    pub bar_adaptive_high_low_ordering: bool,
    #[builder(default = true)]
    pub trade_execution: bool,
    #[builder(default)]
    pub liquidity_consumption: bool,
    #[builder(default = true)]
    pub reject_stop_orders: bool,
    #[builder(default = true)]
    pub support_gtd_orders: bool,
    #[builder(default = true)]
    pub support_contingent_orders: bool,
    #[builder(default = true)]
    pub use_position_ids: bool,
    #[builder(default)]
    pub use_random_ids: bool,
    #[builder(default = true)]
    pub use_reduce_only: bool,
    #[builder(default)]
    pub use_market_order_acks: bool,
    #[builder(default)]
    pub queue_position: bool,
    #[builder(default)]
    pub oto_full_trigger: bool,
    #[builder(default)]
    pub defer_option_settlement: bool,
    pub price_protection_points: Option<u32>,
    /// The queue-priority reset policy for successful modify commands.
    #[builder(default)]
    pub order_priority_reset_policy: OrderPriorityResetPolicy,
    /// How a resting maker limit order fills when a book update, not a trade, moves the other
    /// side to or through its price.
    #[builder(default)]
    pub book_cross_fill_policy: BookCrossFillPolicy,
    /// The delay for [`BookCrossFillPolicy::Delayed`], in nanoseconds.
    #[builder(default)]
    pub book_cross_fill_delay_ns: u64,
    /// How an aggregate (L2) decrease of a tracked level moves the quantity ahead.
    #[builder(default)]
    pub queue_decrease_policy: QueueDecreasePolicy,
}

impl Default for OrderMatchingEngineConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Determines when successful modify commands reset queue position and same-price priority.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(
        frozen,
        eq,
        eq_int,
        module = "nautilus_trader.execution",
        from_py_object,
        rename_all = "SCREAMING_SNAKE_CASE",
    )
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass_enum(module = "nautilus_trader.execution")
)]
pub enum OrderPriorityResetPolicy {
    /// Preserve quantity-only modifications and retain existing price-change handling.
    #[default]
    PriceChange = 0,
    /// Reset when the limit or trigger price changes, or the total order quantity increases.
    PriceOrQuantityIncrease = 1,
    /// Reset after every successful modify command, including unchanged values.
    AnyModify = 2,
}

/// Determines how a resting maker limit order fills when a book update, not a trade, moves the
/// other side to or through its price.
///
/// A recorded book does not contain the simulated order. A quote that reached its price in the
/// recording either would have been refused (post-only) or would have traded against it as a
/// taker. Venues that delay takers behind a speed bump let a resting order cancel first.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BookCrossFillPolicy {
    /// Fill at once: the book is authoritative.
    #[default]
    Immediate = 0,
    /// Fill once the order has stayed resting and crossed for `book_cross_fill_delay_ns` since a
    /// book update first crossed it, as a taker held by the venue's speed bump would.
    Delayed = 1,
    /// Never fill from a book update: only trades fill a resting order, as if every crossing quote
    /// were post-only.
    Never = 2,
}

/// Determines how an aggregate (L2) size decrease at a tracked order's level moves the quantity
/// ahead of it, when `queue_position` is enabled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QueueDecreasePolicy {
    /// Cap the quantity ahead at the level's new displayed size: cancellations come from behind.
    #[default]
    Cap = 0,
    /// Spread the part of the decrease that the trades at the level since its last update do not
    /// explain over the level in proportion: the quantity ahead loses its share of those
    /// cancellations, then is capped at the new size.
    Proportional = 1,
}

#[cfg(feature = "python")]
#[pyo3::pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl OrderPriorityResetPolicy {
    #[allow(
        clippy::trivially_copy_pass_by_ref,
        reason = "PyO3 protocol methods borrow their receivers"
    )]
    const fn __hash__(&self) -> isize {
        *self as isize
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_default() {
        let config = OrderMatchingEngineConfig::default();
        assert!(config.bar_execution);
        assert!(!config.bar_adaptive_high_low_ordering);
        assert!(config.trade_execution);
        assert!(!config.liquidity_consumption);
        assert!(config.reject_stop_orders);
        assert!(config.support_gtd_orders);
        assert!(config.support_contingent_orders);
        assert!(config.use_position_ids);
        assert!(!config.use_random_ids);
        assert!(config.use_reduce_only);
        assert!(!config.use_market_order_acks);
        assert!(!config.queue_position);
        assert_eq!(
            config.order_priority_reset_policy,
            OrderPriorityResetPolicy::PriceChange
        );
        assert_eq!(
            config.book_cross_fill_policy,
            BookCrossFillPolicy::Immediate
        );
        assert_eq!(config.book_cross_fill_delay_ns, 0);
        assert_eq!(config.queue_decrease_policy, QueueDecreasePolicy::Cap);
        assert!(!config.oto_full_trigger);
        assert!(!config.defer_option_settlement);
        assert_eq!(config.price_protection_points, None);
    }

    #[rstest]
    #[case(OrderPriorityResetPolicy::PriceChange, "PRICE_CHANGE")]
    #[case(
        OrderPriorityResetPolicy::PriceOrQuantityIncrease,
        "PRICE_OR_QUANTITY_INCREASE"
    )]
    #[case(OrderPriorityResetPolicy::AnyModify, "ANY_MODIFY")]
    fn test_order_priority_reset_policy_serde(
        #[case] policy: OrderPriorityResetPolicy,
        #[case] name: &str,
    ) {
        let value = serde_json::Value::String(name.to_owned());
        assert_eq!(serde_json::to_value(policy).unwrap(), value);
        assert_eq!(
            serde_json::from_value::<OrderPriorityResetPolicy>(value).unwrap(),
            policy
        );
    }
}
