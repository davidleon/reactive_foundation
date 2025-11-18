//! Comprehensive tests for the dynamic reactive crate

use dynamic_reactive::{DynamicValue, ValueType, ConversionError, FromDynamicValue, ReactiveStore, R};

#[test]
fn test_dynamic_value_creation() {
    // Test null value
    let null_val = DynamicValue::null();
    assert_eq!(null_val.value_type(), ValueType::Null);
    assert!(null_val.is_null());

    // Test boolean value
    let bool_val = DynamicValue::bool(true);
    assert_eq!(bool_val.value_type(), ValueType::Bool);
    assert!(bool_val.as_bool().is_ok());
    assert_eq!(bool_val.as_bool().unwrap(), true);

    // Test integer values
    let int8_val = DynamicValue::int8(42);
    assert_eq!(int8_val.value_type(), ValueType::Int8);
    assert!(int8_val.as_int8().is_ok());
    assert_eq!(int8_val.as_int8().unwrap(), 42);

    let int32_val = DynamicValue::int32(1000);
    assert_eq!(int32_val.value_type(), ValueType::Int32);
    assert!(int32_val.as_int32().is_ok());
    assert_eq!(int32_val.as_int32().unwrap(), 1000);

    let int64_val = DynamicValue::int64(1000000);
    assert_eq!(int64_val.value_type(), ValueType::Int64);
    assert!(int64_val.as_int64().is_ok());
    assert_eq!(int64_val.as_int64().unwrap(), 1000000);

    // Test unsigned integer values
    let uint8_val = DynamicValue::uint8(255);
    assert_eq!(uint8_val.value_type(), ValueType::UInt8);
    assert!(uint8_val.as_uint8().is_ok());
    assert_eq!(uint8_val.as_uint8().unwrap(), 255);

    let uint32_val = DynamicValue::uint32(4000);
    assert_eq!(uint32_val.value_type(), ValueType::UInt32);
    assert!(uint32_val.as_uint32().is_ok());
    assert_eq!(uint32_val.as_uint32().unwrap(), 4000);

    // Test float values
    let float32_val = DynamicValue::float32(3.14);
    assert_eq!(float32_val.value_type(), ValueType::Float32);
    assert!(float32_val.as_float32().is_ok());
    assert!((float32_val.as_float32().unwrap() - 3.14).abs() < f32::EPSILON);

    let float64_val = DynamicValue::float64(2.71828);
    assert_eq!(float64_val.value_type(), ValueType::Float64);
    assert!(float64_val.as_float64().is_ok());
    assert!((float64_val.as_float64().unwrap() - 2.71828).abs() < f64::EPSILON);

    // Test string value
    let string_val = DynamicValue::string("Hello, World!");
    assert_eq!(string_val.value_type(), ValueType::String);
    assert!(string_val.as_string().is_ok());
    assert_eq!(string_val.as_string().unwrap(), "Hello, World!");

    // Test list value
    let list_val = DynamicValue::list(vec![
        DynamicValue::int32(1),
        DynamicValue::int32(2),
        DynamicValue::int32(3),
    ]);
    assert_eq!(list_val.value_type(), ValueType::List);
    let list_content = list_val.as_list().unwrap();
    assert_eq!(list_content.len(), 3);
    assert!(list_content[0].as_int32().is_ok());
    assert_eq!(list_content[0].as_int32().unwrap(), 1);
    assert!(list_content[1].as_int32().is_ok());
    assert_eq!(list_content[1].as_int32().unwrap(), 2);
    assert!(list_content[2].as_int32().is_ok());
    assert_eq!(list_content[2].as_int32().unwrap(), 3);

    // Test map value
    use std::collections::HashMap;
    let mut map = HashMap::new();
    map.insert("key1".to_string(), DynamicValue::string("value1"));
    map.insert("key2".to_string(), DynamicValue::int32(42));
    let map_val = DynamicValue::map(map);
    assert_eq!(map_val.value_type(), ValueType::Map);
    let map_content = map_val.as_map().unwrap();
    assert_eq!(map_content.len(), 2);
    assert!(map_content.get("key1").unwrap().as_string().is_ok());
    assert_eq!(map_content.get("key1").unwrap().as_string().unwrap(), "value1");
    assert!(map_content.get("key2").unwrap().as_int32().is_ok());
    assert_eq!(map_content.get("key2").unwrap().as_int32().unwrap(), 42);
}

#[test]
fn test_type_checking() {
    let int_val = DynamicValue::int32(42);
    assert!(int_val.is_type(ValueType::Int32));
    assert!(!int_val.is_type(ValueType::String));
    
    let string_val = DynamicValue::string("test");
    assert!(string_val.is_type(ValueType::String));
    assert!(!string_val.is_type(ValueType::Int32));
}

#[test]
fn test_type_conversion() {
    // Test integer to integer conversion
    let int_val = DynamicValue::int32(42);
    let converted: i32 = int_val.convert_to().unwrap();
    assert_eq!(converted, 42);

    // Test string to string conversion
    let string_val = DynamicValue::string("hello");
    let converted: String = string_val.convert_to().unwrap();
    assert_eq!(converted, "hello");

    // Test float32 to f32 conversion
    let float_val = DynamicValue::float32(3.14);
    let converted: f32 = float_val.convert_to().unwrap();
    assert!((converted - 3.14).abs() < f32::EPSILON);

    // Test float64 to f64 conversion
    let float_val = DynamicValue::float64(2.71828);
    let converted: f64 = float_val.convert_to().unwrap();
    assert!((converted - 2.71828).abs() < f64::EPSILON);

    // Test string to integer conversion (should fail)
    let string_val = DynamicValue::string("not_a_number");
    let result: Result<i32, ConversionError> = string_val.convert_to();
    assert!(result.is_err());
}

#[test]
fn test_conversion_errors() {
    // Test null value conversion error
    let null_val = DynamicValue::null();
    let result: Result<i32, ConversionError> = null_val.convert_to();
    assert!(matches!(result, Err(ConversionError::NullValue)));

    // Test type mismatch error
    let string_val = DynamicValue::string("hello");
    let result: Result<i32, ConversionError> = string_val.convert_to();
    assert!(matches!(result, Err(ConversionError::TypeMismatch { .. })));
}

#[test]
fn test_reactive_store_basic_operations() {
    // Create a new reactive store
    let store = ReactiveStore::new();

    // Test creating and getting a property
    let result = store.create("counter".to_string(), DynamicValue::int32(0));
    assert!(result.is_ok());

    let value = store.get("counter");
    assert!(value.is_ok());
    assert_eq!(value.unwrap().as_int32().unwrap(), 0);

    // Test setting and getting a property
    let result = store.set("counter".to_string(), DynamicValue::int32(42));
    assert!(result.is_ok());

    let value = store.get("counter");
    assert!(value.is_ok());
    assert_eq!(value.unwrap().as_int32().unwrap(), 42);

    // Test getting property as specific type
    let value: Result<i32, ConversionError> = store.get_as("counter");
    assert!(value.is_ok());
    assert_eq!(value.unwrap(), 42);

    // Test non-existent property
    let value = store.get("nonexistent");
    assert!(value.is_err());
}

#[test]
fn test_reactive_store_complex_types() {
    let store = ReactiveStore::new();

    // Test with complex types
    use std::collections::HashMap;
    
    // Create a map
    let mut map = HashMap::new();
    map.insert("name".to_string(), DynamicValue::string("John"));
    map.insert("age".to_string(), DynamicValue::int32(30));
    let user = DynamicValue::map(map);

    // Store the map
    let result = store.create("user".to_string(), user);
    assert!(result.is_ok());

    // Retrieve the map
    let value = store.get("user");
    assert!(value.is_ok());
    
    let value_clone = value.unwrap();
    let retrieved_map = value_clone.as_map().unwrap();
    assert_eq!(retrieved_map.get("name").unwrap().as_string().unwrap(), "John");
    assert_eq!(retrieved_map.get("age").unwrap().as_int32().unwrap(), 30);

    // Test with list
    let list = DynamicValue::list(vec![
        DynamicValue::string("item1".to_string()),
        DynamicValue::int32(42),
        DynamicValue::bool(true),
    ]);

    let result = store.create("items".to_string(), list);
    assert!(result.is_ok());

    let value = store.get("items");
    assert!(value.is_ok());
    
    let value_clone = value.unwrap();
    let retrieved_list = value_clone.as_list().unwrap();
    assert_eq!(retrieved_list.len(), 3);
    assert!(retrieved_list[0].as_string().is_ok());
    assert_eq!(retrieved_list[0].as_string().unwrap(), "item1");
    assert!(retrieved_list[1].as_int32().is_ok());
    assert_eq!(retrieved_list[1].as_int32().unwrap(), 42);
    assert!(retrieved_list[2].as_bool().is_ok());
    assert_eq!(retrieved_list[2].as_bool().unwrap(), true);
}

#[test]
fn test_global_reactive_store() {
    // Test the global R store
    let result = R::create("global_counter".to_string(), DynamicValue::int32(0));
    assert!(result.is_ok());

    let value: Result<i32, ConversionError> = R::get_as("global_counter");
    assert!(value.is_ok());
    assert_eq!(value.unwrap(), 0);

    let result = R::set("global_counter".to_string(), DynamicValue::int32(100));
    assert!(result.is_ok());

    let value: Result<i32, ConversionError> = R::get_as("global_counter");
    assert!(value.is_ok());
    assert_eq!(value.unwrap(), 100);
}

#[test]
fn test_dynamic_value_serialization() {
    // Test serialization and deserialization
    let original = DynamicValue::string("test serialization".to_string());
    
    // Serialize to JSON
    let json_str = serde_json::to_string(&original).unwrap();
    
    // Deserialize from JSON
    let deserialized: DynamicValue = serde_json::from_str(&json_str).unwrap();
    
    assert_eq!(original.value_type(), deserialized.value_type());
    assert_eq!(original.as_string().unwrap(), deserialized.as_string().unwrap());

    // Test with complex nested structure
    use std::collections::HashMap;
    
    let mut map = HashMap::new();
    map.insert("nested_string".to_string(), DynamicValue::string("nested"));
    map.insert("nested_int".to_string(), DynamicValue::int32(123));
    let nested_list = DynamicValue::list(vec![
        DynamicValue::float64(1.5),
        DynamicValue::bool(true),
    ]);
    map.insert("nested_list".to_string(), nested_list);
    
    let original_complex = DynamicValue::map(map);
    let json_str = serde_json::to_string(&original_complex).unwrap();
    let deserialized_complex: DynamicValue = serde_json::from_str(&json_str).unwrap();
    
    assert_eq!(original_complex.value_type(), deserialized_complex.value_type());
    
    let orig_value = original_complex.as_map();
    let deserialized_value = deserialized_complex.as_map();
    
    assert!(orig_value.is_ok());
    assert!(deserialized_value.is_ok());
    
    let orig_map = orig_value.unwrap();
    let deserialized_map = deserialized_value.unwrap();
    
    assert_eq!(orig_map.len(), deserialized_map.len());
    assert!(orig_map.get("nested_string").unwrap().as_string().is_ok());
    assert!(deserialized_map.get("nested_string").unwrap().as_string().is_ok());
    assert_eq!(orig_map.get("nested_string").unwrap().as_string().unwrap(), 
               deserialized_map.get("nested_string").unwrap().as_string().unwrap());
    assert!(orig_map.get("nested_int").unwrap().as_int32().is_ok());
    assert!(deserialized_map.get("nested_int").unwrap().as_int32().is_ok());
    assert_eq!(orig_map.get("nested_int").unwrap().as_int32().unwrap(), 
               deserialized_map.get("nested_int").unwrap().as_int32().unwrap());
    
    let orig_list_value = orig_map.get("nested_list").unwrap().as_list();
    let deserialized_list_value = deserialized_map.get("nested_list").unwrap().as_list();
    
    assert!(orig_list_value.is_ok());
    assert!(deserialized_list_value.is_ok());
    
    let orig_list = orig_list_value.unwrap();
    let deserialized_list = deserialized_list_value.unwrap();
    
    assert_eq!(orig_list.len(), deserialized_list.len());
    assert!(orig_list[0].as_float64().is_ok());
    assert!(deserialized_list[0].as_float64().is_ok());
    assert_eq!(orig_list[0].as_float64().unwrap(), deserialized_list[0].as_float64().unwrap());
    assert!(orig_list[1].as_bool().is_ok());
    assert!(deserialized_list[1].as_bool().is_ok());
    assert_eq!(orig_list[1].as_bool().unwrap(), deserialized_list[1].as_bool().unwrap());
}

#[test]
fn test_type_safe_operations() {
    // Test type safety with various operations
    let int_val = DynamicValue::int32(42);
    let string_val = DynamicValue::string("hello");

    // Ensure type safety - accessing wrong type should fail
    let result = string_val.as_int32();
    assert!(result.is_err());

    let result = int_val.as_string();
    assert!(result.is_err());

    // Test type checking
    assert!(int_val.is_type(ValueType::Int32));
    assert!(!int_val.is_type(ValueType::String));
    assert!(string_val.is_type(ValueType::String));
    assert!(!string_val.is_type(ValueType::Int32));
}

#[tokio::test]
async fn test_reactive_store_with_reactive_trio_integration() {
    // Test integration with reactive trio if available
    use std::sync::Arc;
    
    // Create a reactive store
    let store = Arc::new(ReactiveStore::new());
    
    // Create some reactive properties using the dynamic store
    let result = store.create("temperature".to_string(), DynamicValue::float64(20.0));
    assert!(result.is_ok());
    
    let result = store.create("humidity".to_string(), DynamicValue::float64(60.0));
    assert!(result.is_ok());
    
    // Simulate a reactive computation
    let temp_val: Result<f64, ConversionError> = store.get_as("temperature");
    let hum_val: Result<f64, ConversionError> = store.get_as("humidity");
    
    assert!(temp_val.is_ok());
    assert!(hum_val.is_ok());
    
    let temperature = temp_val.unwrap();
    let humidity = hum_val.unwrap();
    
    // Calculate heat index as an example computation
    let heat_index = calculate_heat_index(temperature, humidity);
    
    // Store the result
    let result = store.create("heat_index".to_string(), DynamicValue::float64(heat_index));
    assert!(result.is_ok());
    
    // Verify the result
    let calculated: Result<f64, ConversionError> = store.get_as("heat_index");
    assert!(calculated.is_ok());
    assert!((calculated.unwrap() - heat_index).abs() < f64::EPSILON);
}

// Helper function for the integration test
fn calculate_heat_index(temp: f64, humidity: f64) -> f64 {
    // Simplified heat index calculation
    temp + 0.5 * (humidity - 50.0)
}

#[test]
fn test_custom_type_conversion() {
    // Test custom type conversion implementation
    #[derive(Debug, PartialEq)]
    struct Person {
        name: String,
        age: i32,
    }

    impl FromDynamicValue for Person {
        fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
            if let ValueType::Map = value.value_type() {
                let map = value.as_map()?;
                let name = map.get("name")
                    .ok_or(ConversionError::TypeMismatch {
                        expected: ValueType::String,
                        actual: ValueType::Null,
                    })?
                    .as_string()?
                    .clone();
                let age = map.get("age")
                    .ok_or(ConversionError::TypeMismatch {
                        expected: ValueType::Int32,
                        actual: ValueType::Null,
                    })?
                    .as_int32()?;
                
                Ok(Person { name, age })
            } else {
                Err(ConversionError::TypeMismatch {
                    expected: ValueType::Map,
                    actual: value.value_type(),
                })
            }
        }
    }

    // Create a DynamicValue representing a Person
    use std::collections::HashMap;
    let mut person_map = HashMap::new();
    person_map.insert("name".to_string(), DynamicValue::string("Alice"));
    person_map.insert("age".to_string(), DynamicValue::int32(30));
    let person_val = DynamicValue::map(person_map);

    // Convert back to Person
    let person: Person = person_val.convert_to().unwrap();
    assert_eq!(person.name, "Alice");
    assert_eq!(person.age, 30);
}