use std::collections::HashMap;
use std::fmt::Debug;
use serde::{Deserialize, Serialize};
use crate::conversions::ConversionError;

/// Runtime type information for DynamicValue
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ValueType {
    Null,
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    String,
    List,
    Map,
    Custom,
}

// We need a custom implementation for DynamicValue that doesn't derive Clone/Serialize/Deserialize for the Custom variant
#[derive(Debug)]
pub enum DynamicValue {
    Null,
    Bool(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    String(String),
    List(Vec<DynamicValue>),
    Map(HashMap<String, DynamicValue>),
    // Custom types via Box<dyn Any> as fallback
    Custom(Box<dyn std::any::Any + Send + Sync>),
}

impl Clone for DynamicValue {
    fn clone(&self) -> Self {
        match self {
            DynamicValue::Null => DynamicValue::Null,
            DynamicValue::Bool(b) => DynamicValue::Bool(*b),
            DynamicValue::Int8(i) => DynamicValue::Int8(*i),
            DynamicValue::Int16(i) => DynamicValue::Int16(*i),
            DynamicValue::Int32(i) => DynamicValue::Int32(*i),
            DynamicValue::Int64(i) => DynamicValue::Int64(*i),
            DynamicValue::UInt8(u) => DynamicValue::UInt8(*u),
            DynamicValue::UInt16(u) => DynamicValue::UInt16(*u),
            DynamicValue::UInt32(u) => DynamicValue::UInt32(*u),
            DynamicValue::UInt64(u) => DynamicValue::UInt64(*u),
            DynamicValue::Float32(f) => DynamicValue::Float32(*f),
            DynamicValue::Float64(f) => DynamicValue::Float64(*f),
            DynamicValue::String(s) => DynamicValue::String(s.clone()),
            DynamicValue::List(v) => DynamicValue::List(v.iter().map(|x| x.clone()).collect()),
            DynamicValue::Map(m) => DynamicValue::Map(m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
            DynamicValue::Custom(_) => panic!("Cannot clone Custom type"),
        }
    }
}

impl PartialEq for DynamicValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (DynamicValue::Null, DynamicValue::Null) => true,
            (DynamicValue::Bool(a), DynamicValue::Bool(b)) => a == b,
            (DynamicValue::Int8(a), DynamicValue::Int8(b)) => a == b,
            (DynamicValue::Int16(a), DynamicValue::Int16(b)) => a == b,
            (DynamicValue::Int32(a), DynamicValue::Int32(b)) => a == b,
            (DynamicValue::Int64(a), DynamicValue::Int64(b)) => a == b,
            (DynamicValue::UInt8(a), DynamicValue::UInt8(b)) => a == b,
            (DynamicValue::UInt16(a), DynamicValue::UInt16(b)) => a == b,
            (DynamicValue::UInt32(a), DynamicValue::UInt32(b)) => a == b,
            (DynamicValue::UInt64(a), DynamicValue::UInt64(b)) => a == b,
            (DynamicValue::Float32(a), DynamicValue::Float32(b)) => (a.is_nan() && b.is_nan()) || a == b,
            (DynamicValue::Float64(a), DynamicValue::Float64(b)) => (a.is_nan() && b.is_nan()) || a == b,
            (DynamicValue::String(a), DynamicValue::String(b)) => a == b,
            (DynamicValue::List(a), DynamicValue::List(b)) => a == b,
            (DynamicValue::Map(a), DynamicValue::Map(b)) => a == b,
            (DynamicValue::Custom(_), DynamicValue::Custom(_)) => false, // Cannot compare custom types
            _ => false,
        }
    }
}

// Serializable version of DynamicValue for types that can be serialized
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
enum SerializableDynamicValue {
    Null,
    Bool(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    String(String),
    List(Vec<SerializableDynamicValue>),
    Map(HashMap<String, SerializableDynamicValue>),
}

impl From<SerializableDynamicValue> for DynamicValue {
    fn from(value: SerializableDynamicValue) -> Self {
        match value {
            SerializableDynamicValue::Null => DynamicValue::Null,
            SerializableDynamicValue::Bool(b) => DynamicValue::Bool(b),
            SerializableDynamicValue::Int8(i) => DynamicValue::Int8(i),
            SerializableDynamicValue::Int16(i) => DynamicValue::Int16(i),
            SerializableDynamicValue::Int32(i) => DynamicValue::Int32(i),
            SerializableDynamicValue::Int64(i) => DynamicValue::Int64(i),
            SerializableDynamicValue::UInt8(u) => DynamicValue::UInt8(u),
            SerializableDynamicValue::UInt16(u) => DynamicValue::UInt16(u),
            SerializableDynamicValue::UInt32(u) => DynamicValue::UInt32(u),
            SerializableDynamicValue::UInt64(u) => DynamicValue::UInt64(u),
            SerializableDynamicValue::Float32(f) => DynamicValue::Float32(f),
            SerializableDynamicValue::Float64(f) => DynamicValue::Float64(f),
            SerializableDynamicValue::String(s) => DynamicValue::String(s),
            SerializableDynamicValue::List(v) => DynamicValue::List(v.into_iter().map(|x| x.into()).collect()),
            SerializableDynamicValue::Map(m) => DynamicValue::Map(m.into_iter().map(|(k, v)| (k, v.into())).collect()),
        }
    }
}

impl From<DynamicValue> for SerializableDynamicValue {
    fn from(value: DynamicValue) -> Self {
        match value {
            DynamicValue::Null => SerializableDynamicValue::Null,
            DynamicValue::Bool(b) => SerializableDynamicValue::Bool(b),
            DynamicValue::Int8(i) => SerializableDynamicValue::Int8(i),
            DynamicValue::Int16(i) => SerializableDynamicValue::Int16(i),
            DynamicValue::Int32(i) => SerializableDynamicValue::Int32(i),
            DynamicValue::Int64(i) => SerializableDynamicValue::Int64(i),
            DynamicValue::UInt8(u) => SerializableDynamicValue::UInt8(u),
            DynamicValue::UInt16(u) => SerializableDynamicValue::UInt16(u),
            DynamicValue::UInt32(u) => SerializableDynamicValue::UInt32(u),
            DynamicValue::UInt64(u) => SerializableDynamicValue::UInt64(u),
            DynamicValue::Float32(f) => SerializableDynamicValue::Float32(f),
            DynamicValue::Float64(f) => SerializableDynamicValue::Float64(f),
            DynamicValue::String(s) => SerializableDynamicValue::String(s),
            DynamicValue::List(v) => SerializableDynamicValue::List(v.into_iter().map(|x| x.into()).collect()),
            DynamicValue::Map(m) => SerializableDynamicValue::Map(m.into_iter().map(|(k, v)| (k, v.into())).collect()),
            DynamicValue::Custom(_) => panic!("Cannot serialize Custom type"),
        }
    }
}

impl Serialize for DynamicValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            DynamicValue::Custom(_) => Err(serde::ser::Error::custom("Cannot serialize Custom type")),
            _ => {
                let serializable: SerializableDynamicValue = self.clone().into();
                serializable.serialize(serializer)
            }
        }
    }
}

impl<'de> Deserialize<'de> for DynamicValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let serializable = SerializableDynamicValue::deserialize(deserializer)?;
        Ok(serializable.into())
    }
}

impl DynamicValue {
    /// Create a new Null value
    pub fn null() -> Self {
        DynamicValue::Null
    }

    /// Create a new Bool value
    pub fn bool(value: bool) -> Self {
        DynamicValue::Bool(value)
    }

    /// Create a new Int8 value
    pub fn int8(value: i8) -> Self {
        DynamicValue::Int8(value)
    }

    /// Create a new Int16 value
    pub fn int16(value: i16) -> Self {
        DynamicValue::Int16(value)
    }

    /// Create a new Int32 value
    pub fn int32(value: i32) -> Self {
        DynamicValue::Int32(value)
    }

    /// Create a new Int64 value
    pub fn int64(value: i64) -> Self {
        DynamicValue::Int64(value)
    }

    /// Create a new UInt8 value
    pub fn uint8(value: u8) -> Self {
        DynamicValue::UInt8(value)
    }

    /// Create a new UInt16 value
    pub fn uint16(value: u16) -> Self {
        DynamicValue::UInt16(value)
    }

    /// Create a new UInt32 value
    pub fn uint32(value: u32) -> Self {
        DynamicValue::UInt32(value)
    }

    /// Create a new UInt64 value
    pub fn uint64(value: u64) -> Self {
        DynamicValue::UInt64(value)
    }

    /// Create a new Float32 value
    pub fn float32(value: f32) -> Self {
        DynamicValue::Float32(value)
    }

    /// Create a new Float64 value
    pub fn float64(value: f64) -> Self {
        DynamicValue::Float64(value)
    }

    /// Create a new String value
    pub fn string<S: Into<String>>(value: S) -> Self {
        DynamicValue::String(value.into())
    }

    /// Create a new List value
    pub fn list(values: Vec<DynamicValue>) -> Self {
        DynamicValue::List(values)
    }

    /// Create a new Map value
    pub fn map(values: HashMap<String, DynamicValue>) -> Self {
        DynamicValue::Map(values)
    }

    /// Create a new Custom value
    pub fn custom<T: 'static + Send + Sync>(value: T) -> Self {
        DynamicValue::Custom(Box::new(value))
    }
}

impl Default for DynamicValue {
    fn default() -> Self {
        DynamicValue::Null
    }
}

impl DynamicValue {
    /// Get the type of the DynamicValue
    pub fn value_type(&self) -> ValueType {
        match self {
            DynamicValue::Null => ValueType::Null,
            DynamicValue::Bool(_) => ValueType::Bool,
            DynamicValue::Int8(_) => ValueType::Int8,
            DynamicValue::Int16(_) => ValueType::Int16,
            DynamicValue::Int32(_) => ValueType::Int32,
            DynamicValue::Int64(_) => ValueType::Int64,
            DynamicValue::UInt8(_) => ValueType::UInt8,
            DynamicValue::UInt16(_) => ValueType::UInt16,
            DynamicValue::UInt32(_) => ValueType::UInt32,
            DynamicValue::UInt64(_) => ValueType::UInt64,
            DynamicValue::Float32(_) => ValueType::Float32,
            DynamicValue::Float64(_) => ValueType::Float64,
            DynamicValue::String(_) => ValueType::String,
            DynamicValue::List(_) => ValueType::List,
            DynamicValue::Map(_) => ValueType::Map,
            DynamicValue::Custom(_) => ValueType::Custom,
        }
    }

    /// Check if this value is of a specific type
    pub fn is_type(&self, value_type: ValueType) -> bool {
        self.value_type() == value_type
    }

    /// Check if this value is null
    pub fn is_null(&self) -> bool {
        matches!(self, DynamicValue::Null)
    }

    /// Check if this value is boolean
    pub fn is_bool(&self) -> bool {
        matches!(self, DynamicValue::Bool(_))
    }

    /// Check if this value is i8
    pub fn is_int8(&self) -> bool {
        matches!(self, DynamicValue::Int8(_))
    }

    /// Check if this value is i16
    pub fn is_int16(&self) -> bool {
        matches!(self, DynamicValue::Int16(_))
    }

    /// Check if this value is i32
    pub fn is_int32(&self) -> bool {
        matches!(self, DynamicValue::Int32(_))
    }

    /// Check if this value is i64
    pub fn is_int64(&self) -> bool {
        matches!(self, DynamicValue::Int64(_))
    }

    /// Check if this value is u8
    pub fn is_uint8(&self) -> bool {
        matches!(self, DynamicValue::UInt8(_))
    }

    /// Check if this value is u16
    pub fn is_uint16(&self) -> bool {
        matches!(self, DynamicValue::UInt16(_))
    }

    /// Check if this value is u32
    pub fn is_uint32(&self) -> bool {
        matches!(self, DynamicValue::UInt32(_))
    }

    /// Check if this value is u64
    pub fn is_uint64(&self) -> bool {
        matches!(self, DynamicValue::UInt64(_))
    }

    /// Check if this value is f32
    pub fn is_float32(&self) -> bool {
        matches!(self, DynamicValue::Float32(_))
    }

    /// Check if this value is f64
    pub fn is_float64(&self) -> bool {
        matches!(self, DynamicValue::Float64(_))
    }

    /// Check if this value is String
    pub fn is_string(&self) -> bool {
        matches!(self, DynamicValue::String(_))
    }

    /// Check if this value is List
    pub fn is_list(&self) -> bool {
        matches!(self, DynamicValue::List(_))
    }

    /// Check if this value is Map
    pub fn is_map(&self) -> bool {
        matches!(self, DynamicValue::Map(_))
    }

    /// Check if this value is Custom
    pub fn is_custom(&self) -> bool {
        matches!(self, DynamicValue::Custom(_))
    }

    /// Check if this map contains a specific property key
    pub fn has_prop(&self, key: &str) -> bool {
        if let DynamicValue::Map(map) = self {
            map.contains_key(key)
        } else {
            false
        }
    }

    /// Get a property value from a map by key
    pub fn get_prop(&self, key: &str) -> Option<&DynamicValue> {
        if let DynamicValue::Map(map) = self {
            map.get(key)
        } else {
            None
        }
    }

    /// Set a property value in a map
    pub fn set_prop(&mut self, key: &str, value: DynamicValue) -> Result<(), ConversionError> {
        if let DynamicValue::Map(map) = self {
            map.insert(key.to_string(), value);
            Ok(())
        } else {
            Err(ConversionError::TypeMismatch {
                expected: ValueType::Map,
                actual: self.value_type(),
            })
        }
    }

    /// Remove a property from a map
    pub fn remove_prop(&mut self, key: &str) -> Option<DynamicValue> {
        if let DynamicValue::Map(map) = self {
            map.remove(key)
        } else {
            None
        }
    }

    /// Create an empty map DynamicValue
    pub fn empty_map() -> Self {
        DynamicValue::Map(HashMap::new())
    }
}

impl DynamicValue {
    /// Convert to a specific type with potential type conversion
    pub fn convert_to<T>(&self) -> Result<T, crate::conversions::ConversionError>
    where
        T: crate::conversions::FromDynamicValue,
    {
        T::from_dynamic_value(self)
    }
}