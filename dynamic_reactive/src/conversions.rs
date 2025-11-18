use std::collections::HashMap;
use serde::{Deserialize, Serialize};
use crate::dynamic_value::{DynamicValue, ValueType};

/// Error type for conversion operations
#[derive(Debug, thiserror::Error)]
pub enum ConversionError {
    #[error("Type mismatch: expected {expected:?}, got {actual:?}")]
    TypeMismatch { expected: ValueType, actual: ValueType },
    #[error("Value is null and cannot be converted")]
    NullValue,
    #[error("Custom type cannot be converted to primitive")]
    CustomType,
    #[error("Invalid number conversion: {0}")]
    NumberConversion(String),
}

impl DynamicValue {
    /// Extract a boolean value, returning an error if the type doesn't match
    pub fn as_bool(&self) -> Result<bool, ConversionError> {
        match self {
            DynamicValue::Bool(b) => Ok(*b),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Bool,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract an i8 value, returning an error if the type doesn't match
    pub fn as_int8(&self) -> Result<i8, ConversionError> {
        match self {
            DynamicValue::Int8(i) => Ok(*i),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Int8,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract an i16 value, returning an error if the type doesn't match
    pub fn as_int16(&self) -> Result<i16, ConversionError> {
        match self {
            DynamicValue::Int16(i) => Ok(*i),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Int16,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract an i32 value, returning an error if the type doesn't match
    pub fn as_int32(&self) -> Result<i32, ConversionError> {
        match self {
            DynamicValue::Int32(i) => Ok(*i),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Int32,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract an i64 value, returning an error if the type doesn't match
    pub fn as_int64(&self) -> Result<i64, ConversionError> {
        match self {
            DynamicValue::Int64(i) => Ok(*i),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Int64,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a u8 value, returning an error if the type doesn't match
    pub fn as_uint8(&self) -> Result<u8, ConversionError> {
        match self {
            DynamicValue::UInt8(u) => Ok(*u),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::UInt8,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a u16 value, returning an error if the type doesn't match
    pub fn as_uint16(&self) -> Result<u16, ConversionError> {
        match self {
            DynamicValue::UInt16(u) => Ok(*u),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::UInt16,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a u32 value, returning an error if the type doesn't match
    pub fn as_uint32(&self) -> Result<u32, ConversionError> {
        match self {
            DynamicValue::UInt32(u) => Ok(*u),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::UInt32,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a u64 value, returning an error if the type doesn't match
    pub fn as_uint64(&self) -> Result<u64, ConversionError> {
        match self {
            DynamicValue::UInt64(u) => Ok(*u),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::UInt64,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract an f32 value, returning an error if the type doesn't match
    pub fn as_float32(&self) -> Result<f32, ConversionError> {
        match self {
            DynamicValue::Float32(f) => Ok(*f),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Float32,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract an f64 value, returning an error if the type doesn't match
    pub fn as_float64(&self) -> Result<f64, ConversionError> {
        match self {
            DynamicValue::Float64(f) => Ok(*f),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Float64,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a string value, returning an error if the type doesn't match
    pub fn as_string(&self) -> Result<&String, ConversionError> {
        match self {
            DynamicValue::String(s) => Ok(s),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::String,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a list value, returning an error if the type doesn't match
    pub fn as_list(&self) -> Result<&Vec<DynamicValue>, ConversionError> {
        match self {
            DynamicValue::List(v) => Ok(v),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::List,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a map value, returning an error if the type doesn't match
    pub fn as_map(&self) -> Result<&HashMap<String, DynamicValue>, ConversionError> {
        match self {
            DynamicValue::Map(m) => Ok(m),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Map,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a mutable list value, returning an error if the type doesn't match
    pub fn as_list_mut(&mut self) -> Result<&mut Vec<DynamicValue>, ConversionError> {
        match self {
            DynamicValue::List(v) => Ok(v),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::List,
                actual: self.value_type(),
            }),
        }
    }

    /// Extract a mutable map value, returning an error if the type doesn't match
    pub fn as_map_mut(&mut self) -> Result<&mut HashMap<String, DynamicValue>, ConversionError> {
        match self {
            DynamicValue::Map(m) => Ok(m),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Map,
                actual: self.value_type(),
            }),
        }
    }

    }

/// Trait for converting DynamicValue to specific types
pub trait FromDynamicValue {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError>
    where
        Self: Sized;
}

impl FromDynamicValue for bool {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_bool()
    }
}

impl FromDynamicValue for i8 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_int8()
    }
}

impl FromDynamicValue for i16 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_int16()
    }
}

impl FromDynamicValue for i32 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_int32()
    }
}

impl FromDynamicValue for i64 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_int64()
    }
}

impl FromDynamicValue for u8 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_uint8()
    }
}

impl FromDynamicValue for u16 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_uint16()
    }
}

impl FromDynamicValue for u32 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_uint32()
    }
}

impl FromDynamicValue for u64 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_uint64()
    }
}

impl FromDynamicValue for f32 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_float32()
    }
}

impl FromDynamicValue for f64 {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        value.as_float64()
    }
}

impl FromDynamicValue for String {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        match value {
            DynamicValue::String(s) => Ok(s.clone()),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::String,
                actual: value.value_type(),
            }),
        }
    }
}

impl FromDynamicValue for Vec<DynamicValue> {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        match value {
            DynamicValue::List(v) => Ok(v.clone()),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::List,
                actual: value.value_type(),
            }),
        }
    }
}

impl FromDynamicValue for HashMap<String, DynamicValue> {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        match value {
            DynamicValue::Map(m) => Ok(m.clone()),
            DynamicValue::Null => Err(ConversionError::NullValue),
            _ => Err(ConversionError::TypeMismatch {
                expected: ValueType::Map,
                actual: value.value_type(),
            }),
        }
    }
}