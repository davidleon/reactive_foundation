/// Macro to access properties using a dot notation-like syntax on ReactiveStore
/// 
/// Usage:
/// - `rget!(R, prop)` to get R.get_prop("prop")
/// - `rset!(R, prop, value)` to set a property
/// - `rhas!(R, prop)` to check if property exists
/// 
/// Note: This macro uses identifiers instead of string literals to simulate dot notation
#[macro_export]
macro_rules! rget {
    ($store:expr, $prop:ident) => {
        $store.get(stringify!($prop))
    };
}

/// Macro to set properties using a dot notation-like syntax on ReactiveStore
/// 
/// Usage:
/// - `rset!(R, prop, value)` to call R.set("prop", value)
#[macro_export]
macro_rules! rset {
    ($store:expr, $prop:ident, $value:expr) => {
        $store.set(stringify!($prop).to_string(), $crate::ToDynamicValue::to_dynamic_value($value))
    };
}

/// Macro to check if properties exist using a dot notation-like syntax on ReactiveStore
/// 
/// Usage:
/// - `rhas!(R, prop)` to call R.has("prop")
#[macro_export]
macro_rules! rhas {
    ($store:expr, $prop:ident) => {
        $store.has(stringify!($prop))
    };
}

/// More advanced macro to access reactive store with a syntax that's closer to dot notation
/// 
/// Usage:
/// - `r!(store, prop)` to get property "prop" from store R
/// - `r!(store, prop, value)` to set property "prop" to value in store R
/// - `r_has!(store, prop)` to check if property exists
#[macro_export]
macro_rules! r {
    // Getter: r!(store, prop)
    ($store:expr, $prop:ident) => {
        $store.get(stringify!($prop))
    };
    // Setter: r!(store, prop, value)
    ($store:expr, $prop:ident, $value:expr) => {
        $store.set(stringify!($prop).to_string(), $crate::ToDynamicValue::to_dynamic_value($value))
    };
}

/// Helper macro for checking property existence with r-style syntax
#[macro_export]
macro_rules! r_has {
    ($store:expr, $prop:ident) => {
        $store.has(stringify!($prop))
    };
}