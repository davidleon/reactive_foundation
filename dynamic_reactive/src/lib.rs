//! A high-performance dynamic reactive programming system with efficient type-value storage

mod dynamic_value;
mod type_info;
mod conversions;
mod reactive_store;
mod macros;
mod property_macros;
mod reactive_macros;

pub use dynamic_value::{DynamicValue, ValueType};
pub use conversions::{ConversionError, FromDynamicValue};
pub use reactive_store::{ReactiveStore, R};
pub use macros::{ToDynamicValue};
// Note: Macros with #[macro_export] are automatically available at the crate root