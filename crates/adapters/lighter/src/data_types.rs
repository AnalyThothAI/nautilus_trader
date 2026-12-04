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

//! Public ticker evidence that cannot be represented by a two-sided quote.

use std::sync::Arc;

use nautilus_core::UnixNanos;
use nautilus_model::{
    custom_data,
    data::{CustomData, CustomDataTrait, DataType},
    identifiers::InstrumentId,
};

/// A ticker frame explicitly reported an empty side. The previous two-sided quote is
/// no longer current, even when no new depth batch has arrived.
#[cfg_attr(feature = "arrow", nautilus_serialization::arrow_custom_data)]
#[custom_data]
pub struct LighterQuoteUnavailable {
    pub instrument_id: InstrumentId,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

impl LighterQuoteUnavailable {
    #[must_use]
    pub fn data_type(instrument: InstrumentId) -> DataType {
        DataType::new(Self::type_name_static(), None, Some(instrument.to_string()))
    }

    #[must_use]
    pub fn into_custom(self) -> CustomData {
        let kind = Self::data_type(self.instrument_id);
        CustomData::new(Arc::new(self), kind)
    }
}
