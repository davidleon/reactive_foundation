//! Cross-DSL Function Bindings
//! Provides a standard way to make functions available across different DSL runtimes

use std::collections::HashMap;
use std::sync::Arc;
use async_trait::async_trait;

/// A trait for cross-DSL function bindings
#[async_trait]
pub trait DSLFunction {
    async fn call(&self, args: Vec<DSLValue>) -> Result<DSLValue, anyhow::Error>;
    fn name(&self) -> &str;
    fn description(&self) -> &str;
    fn argument_count(&self) -> usize;
}

/// A registry for cross-DSL functions
pub struct DSLFunctionRegistry {
    functions: HashMap<String, Arc<dyn DSLFunction + Send + Sync>>,
}

impl DSLFunctionRegistry {
    pub fn new() -> Self {
        let mut registry = Self {
            functions: HashMap::new(),
        };
        
        // Register standard functions
        registry.register_function(UUID4Function::new());
        registry.register_function(TimeNowFunction::new());
        registry.register_function(MathRandomFunction::new());
        
        registry
    }
    
    pub fn register_function(&mut self, function: Arc<dyn DSLFunction + Send + Sync>) {
        self.functions.insert(function.name().to_string(), function);
    }
    
    pub fn get_function(&self, name: &str) -> Option<Arc<dyn DSLFunction + Send + Sync>> {
        self.functions.get(name).cloned()
    }
    
    pub fn list_functions(&self) -> Vec<String> {
        self.functions.keys().cloned().collect()
    }
}

// UUID4 function implementation
pub struct UUID4Function;

impl UUID4Function {
    pub fn new() -> Arc<Self> {
        Arc::new(Self)
    }
}

#[async_trait]
impl DSLFunction for UUID4Function {
    async fn call(&self, _args: Vec<DSLValue>) -> Result<DSLValue, anyhow::Error> {
        // Generate a UUID using the same logic as our Python implementation
        use std::time::{SystemTime, UNIX_EPOCH};
        
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| anyhow::anyhow!("Time error: {}", e))?;
        
        let timestamp = now.as_micros() as u64;
        let random_part = (now.subsec_nanos() as u64) & 0xFFFFFFFFFFFF;
        
        let full_num = (timestamp as u128) << 48 | random_part as u128;
        let hex_str = format!("{:032x}", full_num);
        
        // Format as UUID: 8-4-4-4-12 (RFC 4122 format for UUID4)
        // Proper UUID4 format: xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx
        // Where 4 indicates version 4 and y is one of 8, 9, A, or B (variant bits)
        let part1 = &hex_str[0..8];
        let part2 = &hex_str[8..12];
        let part3 = format!("4{}", &hex_str[13..16]); // Version 4: 4xxx
        let variant_char = (u8::from_str_radix(&hex_str[16..17], 16)? | 0x8) as u8;
        let part4 = format!("{}{}", format!("{:x}", variant_char), &hex_str[17..20]); // Variant: yxxx
        let part5 = &hex_str[20..32];
        
        let formatted = format!("{}-{}-{}-{}-{}", part1, part2, part3, part4, part5);
        
        Ok(DSLValue::String(formatted))
    }

    fn name(&self) -> &str {
        "uuid4"
    }
    
    fn description(&self) -> &str {
        "Generate a random UUID4"
    }
    
    fn argument_count(&self) -> usize {
        0
    }
}

// TimeNow function implementation
pub struct TimeNowFunction;

impl TimeNowFunction {
    pub fn new() -> Arc<Self> {
        Arc::new(Self)
    }
}

#[async_trait]
impl DSLFunction for TimeNowFunction {
    async fn call(&self, _args: Vec<DSLValue>) -> Result<DSLValue, anyhow::Error> {
        use std::time::{SystemTime, UNIX_EPOCH};
        
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| anyhow::anyhow!("Time error: {}", e))?;
        
        Ok(DSLValue::Float(now.as_secs_f64()))
    }

    fn name(&self) -> &str {
        "time_now"
    }
    
    fn description(&self) -> &str {
        "Get current time in seconds since epoch"
    }
    
    fn argument_count(&self) -> usize {
        0
    }
}

// MathRandom function implementation
pub struct MathRandomFunction;

impl MathRandomFunction {
    pub fn new() -> Arc<Self> {
        Arc::new(Self)
    }
}

#[async_trait]
impl DSLFunction for MathRandomFunction {
    async fn call(&self, _args: Vec<DSLValue>) -> Result<DSLValue, anyhow::Error> {
        // Use a simple time-based pseudo-random number generator
        use std::time::{SystemTime, UNIX_EPOCH};
        
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| anyhow::anyhow!("Time error: {}", e))?;
        
        // Use nanoseconds component for a pseudo-random value
        let nanos = now.subsec_nanos() as f64;
        let random_val = (nanos * 0.000_000_001) % 1.0;  // Convert to [0, 1) range
        
        Ok(DSLValue::Float(random_val))
    }

    fn name(&self) -> &str {
        "random"
    }
    
    fn description(&self) -> &str {
        "Generate a pseudo-random number between 0 and 1"
    }
    
    fn argument_count(&self) -> usize {
        0
    }
}

// DSLValue enum (assuming it's defined elsewhere, defining here for completeness)
#[derive(Debug, Clone, PartialEq)]
pub enum DSLValue {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    String(String),
    List(Vec<DSLValue>),
    Map(HashMap<String, DSLValue>),
}

impl DSLValue {
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            DSLValue::Boolean(b) => Some(*b),
            DSLValue::Integer(i) => Some(*i != 0),
            DSLValue::Float(f) => Some(*f != 0.0),
            DSLValue::String(s) => Some(!s.is_empty()),
            DSLValue::Null => Some(false),
            _ => None,
        }
    }

    pub fn as_integer(&self) -> Option<i64> {
        match self {
            DSLValue::Integer(i) => Some(*i),
            DSLValue::Float(f) => Some(*f as i64),
            DSLValue::Boolean(b) => Some(if *b { 1 } else { 0 }),
            _ => None,
        }
    }

    pub fn as_float(&self) -> Option<f64> {
        match self {
            DSLValue::Float(f) => Some(*f),
            DSLValue::Integer(i) => Some(*i as f64),
            DSLValue::Boolean(b) => Some(if *b { 1.0 } else { 0.0 }),
            _ => None,
        }
    }

    pub fn as_string(&self) -> Option<String> {
        match self {
            DSLValue::String(s) => Some(s.clone()),
            DSLValue::Integer(i) => Some(i.to_string()),
            DSLValue::Float(f) => Some(f.to_string()),
            DSLValue::Boolean(b) => Some(b.to_string()),
            DSLValue::Null => Some("null".to_string()),
            _ => None,
        }
    }

    pub fn as_list(&self) -> Option<Vec<DSLValue>> {
        match self {
            DSLValue::List(l) => Some(l.clone()),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<HashMap<String, DSLValue>> {
        match self {
            DSLValue::Map(m) => Some(m.clone()),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[allow(unused_imports)]
    use std::sync::Arc;

    #[tokio::test]
    async fn test_uuid4_function() {
        let uuid_func = UUID4Function::new();
        
        assert_eq!(uuid_func.name(), "uuid4");
        assert_eq!(uuid_func.description(), "Generate a random UUID4");
        assert_eq!(uuid_func.argument_count(), 0);
        
        let result = uuid_func.call(vec![]).await.unwrap();
        if let DSLValue::String(uuid_str) = result {
            // Check that it looks like a UUID (8-4-4-4-12 hex digits with dashes)
            let parts: Vec<&str> = uuid_str.split('-').collect();
            assert_eq!(parts.len(), 5);
            assert_eq!(parts[0].len(), 8);
            assert_eq!(parts[1].len(), 4);
            assert_eq!(parts[2].len(), 4);
            assert_eq!(parts[3].len(), 4);
            assert_eq!(parts[4].len(), 12);
            
            // Check that version 4 is set (the first character of part 2 should be '4')
            let part_2 = parts[2];
            assert_eq!(part_2.chars().nth(0).unwrap(), '4');
        } else {
            panic!("Expected string result from uuid4 function");
        }
    }

    #[tokio::test]
    async fn test_time_now_function() {
        let time_func = TimeNowFunction::new();
        
        assert_eq!(time_func.name(), "time_now");
        assert_eq!(time_func.description(), "Get current time in seconds since epoch");
        assert_eq!(time_func.argument_count(), 0);
        
        let result = time_func.call(vec![]).await.unwrap();
        if let DSLValue::Float(time_val) = result {
            // Check that it's a reasonable timestamp (should be > 1600000000 since epoch started in 1970)
            assert!(time_val > 1600000000.0);
        } else {
            panic!("Expected float result from time_now function");
        }
    }

    #[tokio::test]
    async fn test_random_function() {
        let random_func = MathRandomFunction::new();
        
        assert_eq!(random_func.name(), "random");
        assert_eq!(random_func.description(), "Generate a pseudo-random number between 0 and 1");
        assert_eq!(random_func.argument_count(), 0);
        
        let result = random_func.call(vec![]).await.unwrap();
        if let DSLValue::Float(random_val) = result {
            // Check that it's between 0 and 1
            assert!(random_val >= 0.0 && random_val <= 1.0);
        } else {
            panic!("Expected float result from random function");
        }
    }

    #[tokio::test]
    async fn test_function_registry() {
        let registry = DSLFunctionRegistry::new();
        
        // Check that standard functions are registered
        assert!(registry.get_function("uuid4").is_some());
        assert!(registry.get_function("time_now").is_some());
        assert!(registry.get_function("random").is_some());
        
        // Check that a non-existent function is not found
        assert!(registry.get_function("non_existent").is_none());
        
        // List functions and verify they're all there
        let functions = registry.list_functions();
        assert!(functions.contains(&"uuid4".to_string()));
        assert!(functions.contains(&"time_now".to_string()));
        assert!(functions.contains(&"random".to_string()));
    }

    #[tokio::test]
    async fn test_registry_function_calls() {
        let registry = DSLFunctionRegistry::new();
        
        // Test uuid4 function through registry
        let uuid_func = registry.get_function("uuid4").unwrap();
        let uuid_result = uuid_func.call(vec![]).await.unwrap();
        assert!(matches!(uuid_result, DSLValue::String(_)));
        
        // Test time_now function through registry
        let time_func = registry.get_function("time_now").unwrap();
        let time_result = time_func.call(vec![]).await.unwrap();
        assert!(matches!(time_result, DSLValue::Float(_)));
        
        // Test random function through registry
        let random_func = registry.get_function("random").unwrap();
        let random_result = random_func.call(vec![]).await.unwrap();
        assert!(matches!(random_result, DSLValue::Float(_)));
    }

    #[test]
    fn test_dsl_value_conversions() {
        // Test null
        let null_val = DSLValue::Null;
        assert_eq!(null_val.as_bool(), Some(false));
        assert_eq!(null_val.as_string(), Some("null".to_string()));
        
        // Test boolean
        let bool_val = DSLValue::Boolean(true);
        assert_eq!(bool_val.as_bool(), Some(true));
        assert_eq!(bool_val.as_integer(), Some(1));
        assert_eq!(bool_val.as_float(), Some(1.0));
        assert_eq!(bool_val.as_string(), Some("true".to_string()));
        
        let bool_val_false = DSLValue::Boolean(false);
        assert_eq!(bool_val_false.as_bool(), Some(false));
        assert_eq!(bool_val_false.as_integer(), Some(0));
        assert_eq!(bool_val_false.as_float(), Some(0.0));
        assert_eq!(bool_val_false.as_string(), Some("false".to_string()));
        
        // Test integer
        let int_val = DSLValue::Integer(42);
        assert_eq!(int_val.as_integer(), Some(42));
        assert_eq!(int_val.as_float(), Some(42.0));
        assert_eq!(int_val.as_string(), Some("42".to_string()));
        
        // Test float
        let float_val = DSLValue::Float(3.14);
        assert_eq!(float_val.as_float(), Some(3.14));
        assert_eq!(float_val.as_integer(), Some(3)); // Should truncate
        assert_eq!(float_val.as_string(), Some("3.14".to_string()));
        
        // Test string
        let string_val = DSLValue::String("hello".to_string());
        assert_eq!(string_val.as_string(), Some("hello".to_string()));
        
        // Test list
        let list_val = DSLValue::List(vec![DSLValue::Integer(1), DSLValue::Integer(2)]);
        let list_result = list_val.as_list().unwrap();
        assert_eq!(list_result.len(), 2);
        assert_eq!(list_result[0], DSLValue::Integer(1));
        
        // Test map
        let mut map = std::collections::HashMap::new();
        map.insert("key1".to_string(), DSLValue::String("value1".to_string()));
        let map_val = DSLValue::Map(map);
        let map_result = map_val.as_map().unwrap();
        assert_eq!(map_result.get("key1"), Some(&DSLValue::String("value1".to_string())));
    }
}