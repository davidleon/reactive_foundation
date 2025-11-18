/// Macro for easily creating DynamicValue lists with mixed types
/// 
/// Usage:
/// - `list![1, 2, 3]` creates a list of integers
/// - `list!["hello", 42, true]` creates a heterogeneous list
/// - `list![]` creates an empty list
#[macro_export]
macro_rules! list {
    () => {
        $crate::DynamicValue::list(Vec::new())
    };
    ($($item:expr),+ $(,)?) => {
        $crate::DynamicValue::list(vec![$($crate::ToDynamicValue::to_dynamic_value($item)),+])
    };
}

/// Macro for easily creating DynamicValue maps
/// 
/// Usage:
/// - `map!{"key1" => "value1", "key2" => 42}` creates a map with mixed value types
/// - `map!{}` creates an empty map
#[macro_export]
macro_rules! map {
    () => {
        $crate::DynamicValue::map(std::collections::HashMap::new())
    };
    ($($key:expr => $value:expr),+ $(,)?) => {
        {
            let mut m = std::collections::HashMap::new();
            $(
                m.insert($key.to_string(), $crate::ToDynamicValue::to_dynamic_value($value));
            )+
            $crate::DynamicValue::map(m)
        }
    };
}

/// Trait to convert common types to DynamicValue
pub trait ToDynamicValue {
    fn to_dynamic_value(self) -> crate::DynamicValue;
}

// Implement ToDynamicValue for common types
impl ToDynamicValue for crate::DynamicValue {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        self
    }
}

impl ToDynamicValue for bool {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::Bool(self)
    }
}

impl ToDynamicValue for i8 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::Int8(self)
    }
}

impl ToDynamicValue for i16 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::Int16(self)
    }
}

impl ToDynamicValue for i32 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::Int32(self)
    }
}

impl ToDynamicValue for i64 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::Int64(self)
    }
}

impl ToDynamicValue for u8 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::UInt8(self)
    }
}

impl ToDynamicValue for u16 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::UInt16(self)
    }
}

impl ToDynamicValue for u32 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::UInt32(self)
    }
}

impl ToDynamicValue for u64 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::UInt64(self)
    }
}

impl ToDynamicValue for f32 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::Float32(self)
    }
}

impl ToDynamicValue for f64 {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::Float64(self)
    }
}

impl ToDynamicValue for &str {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::String(self.to_string())
    }
}

impl ToDynamicValue for String {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::String(self)
    }
}

impl ToDynamicValue for Vec<crate::DynamicValue> {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::List(self)
    }
}

impl ToDynamicValue for std::collections::HashMap<String, crate::DynamicValue> {
    fn to_dynamic_value(self) -> crate::DynamicValue {
        crate::DynamicValue::Map(self)
    }
}

/// Macro for creating DynamicValue directly from primitive types
/// 
/// Usage:
/// - `dv!(42)` creates DynamicValue::Int32(42)
/// - `dv!("hello")` creates DynamicValue::String("hello")
/// - `dv!(true)` creates DynamicValue::Bool(true)
/// - `dv!(3.14)` creates DynamicValue::Float64(3.14)
#[macro_export]
macro_rules! dv {
    ($val:expr) => {
        $crate::ToDynamicValue::to_dynamic_value($val)
    };
}

/// Convenience functions for creating DynamicValue from literals
impl crate::DynamicValue {
    /// Create a DynamicValue from an i32
    pub fn from_i32(val: i32) -> Self {
        Self::Int32(val)
    }
    
    /// Create a DynamicValue from a string
    pub fn from_str(val: &str) -> Self {
        Self::String(val.to_string())
    }
    
    /// Create a DynamicValue from a boolean
    pub fn from_bool(val: bool) -> Self {
        Self::Bool(val)
    }
    
    /// Create a DynamicValue from a float
    pub fn from_f64(val: f64) -> Self {
        Self::Float64(val)
    }
    
    /// Create a DynamicValue from i64
    pub fn from_i64(val: i64) -> Self {
        Self::Int64(val)
    }
    
    /// Create a DynamicValue from u32
    pub fn from_u32(val: u32) -> Self {
        Self::UInt32(val)
    }
}