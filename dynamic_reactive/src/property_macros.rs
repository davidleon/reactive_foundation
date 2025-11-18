/// Macro to access properties using dot notation syntax
/// 
/// Usage:
/// - `prop!(obj, "prop1")` to get obj.get_prop("prop1")
/// - `prop!(obj, "prop1", "prop2")` for nested access obj.get_prop("prop1").unwrap().get_prop("prop2")
/// 
/// For setting properties, use `set_prop!`:
/// - `set_prop!(obj, "prop1", value)` to call obj.set_prop("prop1", value)
#[macro_export]
macro_rules! prop {
    ($obj:expr, $key:expr) => {
        $obj.get_prop($key)
    };
    ($obj:expr, $key:expr, $($nested_key:expr),+) => {
        {
            let mut current = $obj.get_prop($key);
            $(
                current = if let Some(ref val) = current {
                    val.get_prop($nested_key)
                } else {
                    None
                };
            )+
            current
        }
    };
}

/// Macro to set properties using dot notation syntax
/// 
/// Usage:
/// - `set_prop!(obj, "prop1", value)` to call obj.set_prop("prop1", value)
#[macro_export]
macro_rules! set_prop {
    ($obj:expr, $key:expr, $value:expr) => {
        $obj.set_prop($key, $crate::ToDynamicValue::to_dynamic_value($value))
    };
}

/// Macro to check if property exists using dot notation syntax
/// 
/// Usage:
/// - `has_prop!(obj, "prop1")` to call obj.has_prop("prop1")
#[macro_export]
macro_rules! has_prop {
    ($obj:expr, $key:expr) => {
        $obj.has_prop($key)
    };
}

/// Macro to remove properties using dot notation syntax
/// 
/// Usage:
/// - `remove_prop!(obj, "prop1")` to call obj.remove_prop("prop1")
#[macro_export]
macro_rules! remove_prop {
    ($obj:expr, $key:expr) => {
        $obj.remove_prop($key)
    };
}

/// More advanced macro that can be used for chained operations
/// This allows for deeper property access like obj.prop1.prop2
#[macro_export]
macro_rules! get_nested_prop {
    ($obj:expr, $key:expr) => {
        $obj.get_prop($key)
    };
    ($obj:expr, $key:expr $(, $nested_key:expr)+) => {
        {
            let mut result = $obj.get_prop($key);
            $(
                match result {
                    Some(ref val) if val.is_map() => {
                        result = val.get_prop($nested_key);
                    },
                    _ => result = None,
                }
            )+
            result
        }
    };
}