use dynamic_reactive::{DynamicValue, R, ReactiveStore, ValueType, ConversionError};

#[tokio::test]
async fn test_dynamic_value_creation() {
    // Test creating different types of DynamicValue
    let null_val = DynamicValue::null();
    assert!(null_val.is_null());
    
    let bool_val = DynamicValue::bool(true);
    assert!(bool_val.is_bool());
    assert_eq!(bool_val.as_bool().unwrap(), true);
    
    let int8_val = DynamicValue::int8(127);
    assert!(int8_val.is_int8());
    assert_eq!(int8_val.as_int8().unwrap(), 127);
    
    let int16_val = DynamicValue::int16(32767);
    assert!(int16_val.is_int16());
    assert_eq!(int16_val.as_int16().unwrap(), 32767);
    
    let int32_val = DynamicValue::int32(42);
    assert!(int32_val.is_int32());
    assert_eq!(int32_val.as_int32().unwrap(), 42);
    
    let int64_val = DynamicValue::int64(999_999_999);
    assert!(int64_val.is_int64());
    assert_eq!(int64_val.as_int64().unwrap(), 999_999_999);
    
    let uint8_val = DynamicValue::uint8(255);
    assert!(uint8_val.is_uint8());
    assert_eq!(uint8_val.as_uint8().unwrap(), 255);
    
    let uint16_val = DynamicValue::uint16(65535);
    assert!(uint16_val.is_uint16());
    assert_eq!(uint16_val.as_uint16().unwrap(), 65535);
    
    let uint32_val = DynamicValue::uint32(4_000_000_000);
    assert!(uint32_val.is_uint32());
    assert_eq!(uint32_val.as_uint32().unwrap(), 4_000_000_000);
    
    let uint64_val = DynamicValue::uint64(18_000_000_000_000_000_000);
    assert!(uint64_val.is_uint64());
    assert_eq!(uint64_val.as_uint64().unwrap(), 18_000_000_000_000_000_000);
    
    let float32_val = DynamicValue::float32(3.14159);
    assert!(float32_val.is_float32());
    assert!((float32_val.as_float32().unwrap() - 3.14159).abs() < f32::EPSILON);
    
    let float64_val = DynamicValue::float64(3.141592653589793);
    assert!(float64_val.is_float64());
    assert!((float64_val.as_float64().unwrap() - 3.141592653589793).abs() < f64::EPSILON);
    
    let string_val = DynamicValue::string("hello");
    assert!(string_val.is_string());
    assert_eq!(string_val.as_string().unwrap(), "hello");
    
    let list_val = DynamicValue::list(vec![
        DynamicValue::int32(1),
        DynamicValue::int32(2),
        DynamicValue::int32(3),
    ]);
    assert!(list_val.is_list());
    assert_eq!(list_val.as_list().unwrap().len(), 3);
    
    let mut map_data = std::collections::HashMap::new();
    map_data.insert("key1".to_string(), DynamicValue::string("value1"));
    map_data.insert("key2".to_string(), DynamicValue::int32(123));
    let map_val = DynamicValue::map(map_data);
    assert!(map_val.is_map());
    assert_eq!(map_val.as_map().unwrap().len(), 2);
}

#[tokio::test]
async fn test_value_type_info() {
    let null_val = DynamicValue::null();
    assert_eq!(null_val.value_type(), ValueType::Null);
    assert!(null_val.is_type(ValueType::Null));
    
    let bool_val = DynamicValue::bool(true);
    assert_eq!(bool_val.value_type(), ValueType::Bool);
    assert!(bool_val.is_type(ValueType::Bool));
    
    let int_val = DynamicValue::int32(42);
    assert_eq!(int_val.value_type(), ValueType::Int32);
    assert!(int_val.is_type(ValueType::Int32));
    
    let string_val = DynamicValue::string("test");
    assert_eq!(string_val.value_type(), ValueType::String);
    assert!(string_val.is_type(ValueType::String));
    
    let list_val = DynamicValue::list(vec![]);
    assert_eq!(list_val.value_type(), ValueType::List);
    assert!(list_val.is_type(ValueType::List));
    
    let map_val = DynamicValue::map(std::collections::HashMap::new());
    assert_eq!(map_val.value_type(), ValueType::Map);
    assert!(map_val.is_type(ValueType::Map));
}

#[tokio::test]
async fn test_reactive_store() {
    let store = ReactiveStore::new();
    
    // Test creating and setting values
    store.create("test_int".to_string(), DynamicValue::int32(100)).unwrap();
    store.set("test_string".to_string(), DynamicValue::string("hello world")).unwrap();
    
    // Test getting values
    let int_val: i32 = store.get_as("test_int").unwrap();
    assert_eq!(int_val, 100);
    
    let string_val: String = store.get_as("test_string").unwrap();
    assert_eq!(string_val, "hello world");
    
    // Test direct get
    let retrieved = store.get("test_int").unwrap();
    assert!(retrieved.is_int32());
    assert_eq!(retrieved.as_int32().unwrap(), 100);
    
    // Test property existence
    assert!(store.has("test_int"));
    assert!(!store.has("nonexistent"));
    
    // Test removing property
    store.remove("test_int");
    assert!(!store.has("test_int"));
    
    // Test store statistics
    assert_eq!(store.len(), 1); // Only test_string remains
    assert!(!store.is_empty());
    
    store.remove("test_string");
    assert_eq!(store.len(), 0);
    assert!(store.is_empty());
}

#[tokio::test]
async fn test_global_reactive_store() {
    // Test the global R interface
    R::create("global_int".to_string(), DynamicValue::int64(999)).unwrap();
    
    let val: i64 = R::get_as("global_int").unwrap();
    assert_eq!(val, 999);
    
    R::set("global_int".to_string(), DynamicValue::int64(888)).unwrap();
    
    let val: i64 = R::get_as("global_int").unwrap();
    assert_eq!(val, 888);
}

#[tokio::test]
async fn test_complex_nested_data() {
    let store = ReactiveStore::new();
    
    // Create a complex nested structure
    let mut inner_map = std::collections::HashMap::new();
    inner_map.insert("inner_value".to_string(), DynamicValue::int32(42));
    
    let complex_list = DynamicValue::list(vec![
        DynamicValue::string("first"),
        DynamicValue::bool(true),
        DynamicValue::map(inner_map),
        DynamicValue::list(vec![
            DynamicValue::float64(3.14),
            DynamicValue::uint64(100)
        ]),
    ]);
    
    store.create("complex_data".to_string(), complex_list).unwrap();
    
    // Retrieve and verify the complex structure
    let retrieved = store.get("complex_data").unwrap();
    assert!(retrieved.is_list());
    
    let list = retrieved.as_list().unwrap();
    assert_eq!(list.len(), 4);
    
    assert!(list[0].is_string());
    assert_eq!(list[0].as_string().unwrap(), "first");
    
    assert!(list[1].is_bool());
    assert_eq!(list[1].as_bool().unwrap(), true);
    
    assert!(list[2].is_map());
    let inner_map_retrieved = list[2].as_map().unwrap();
    assert!(inner_map_retrieved.contains_key("inner_value"));
    assert_eq!(inner_map_retrieved.get("inner_value").unwrap().as_int32().unwrap(), 42);
    
    assert!(list[3].is_list());
    let inner_list = list[3].as_list().unwrap();
    assert_eq!(inner_list.len(), 2);
    assert!((inner_list[0].as_float64().unwrap() - 3.14).abs() < f64::EPSILON);
    assert_eq!(inner_list[1].as_uint64().unwrap(), 100);
}

#[tokio::test]
async fn test_type_conversions_and_error_handling() {
    let bool_val = DynamicValue::bool(true);
    let int_val = DynamicValue::int32(42);
    let string_val = DynamicValue::string("test");
    let null_val = DynamicValue::null();
    
    // Valid conversions
    assert_eq!(bool_val.as_bool().unwrap(), true);
    assert_eq!(int_val.as_int32().unwrap(), 42);
    assert_eq!(string_val.as_string().unwrap(), "test");
    
    // Invalid conversions should return errors
    match bool_val.as_int32() {
        Err(ConversionError::TypeMismatch { expected: ValueType::Int32, actual: ValueType::Bool }) => (),
        _ => panic!("Expected TypeMismatch error for bool -> i32 conversion"),
    }
    
    match int_val.as_string() {
        Err(ConversionError::TypeMismatch { expected: ValueType::String, actual: ValueType::Int32 }) => (),
        _ => panic!("Expected TypeMismatch error for i32 -> string conversion"),
    }
    
    match string_val.as_bool() {
        Err(ConversionError::TypeMismatch { expected: ValueType::Bool, actual: ValueType::String }) => (),
        _ => panic!("Expected TypeMismatch error for string -> bool conversion"),
    }
    
    // Null value conversions should return NullValue error
    match null_val.as_int32() {
        Err(ConversionError::NullValue) => (),
        _ => panic!("Expected NullValue error for null -> i32 conversion"),
    }
    
    match null_val.as_string() {
        Err(ConversionError::NullValue) => (),
        _ => panic!("Expected NullValue error for null -> string conversion"),
    }
    
    // Test generic conversion trait using the method directly
    let int_val = DynamicValue::int32(123);
    let converted: i32 = int_val.convert_to().unwrap();
    assert_eq!(converted, 123);
    
    let string_val = DynamicValue::string("hello");
    let converted: String = string_val.convert_to().unwrap();
    assert_eq!(converted, "hello");
    
    // Test failed generic conversion
    let int_val = DynamicValue::int32(123);
    let result: Result<String, ConversionError> = int_val.convert_to();
    assert!(result.is_err());
}

#[tokio::test]
async fn test_list_and_map_mut_operations() {
    let mut list_val = DynamicValue::list(vec![
        DynamicValue::int32(1),
        DynamicValue::int32(2),
        DynamicValue::int32(3),
    ]);
    
    // Test mutable list access
    {
        let list_mut = list_val.as_list_mut().unwrap();
        list_mut.push(DynamicValue::int32(4));
    }
    
    assert_eq!(list_val.as_list().unwrap().len(), 4);
    assert_eq!(list_val.as_list().unwrap()[3].as_int32().unwrap(), 4);
    
    let mut map_val = DynamicValue::map({
        let mut m = std::collections::HashMap::new();
        m.insert("key1".to_string(), DynamicValue::string("value1"));
        m
    });
    
    // Test mutable map access
    {
        let map_mut = map_val.as_map_mut().unwrap();
        map_mut.insert("key2".to_string(), DynamicValue::int32(100));
    }
    
    assert_eq!(map_val.as_map().unwrap().len(), 2);
    assert_eq!(map_val.as_map().unwrap().get("key2").unwrap().as_int32().unwrap(), 100);
}

#[test]
fn test_serialization_deserialization() {
    use serde_json;
    
    // Test serialization of basic types
    let int_val = DynamicValue::int32(42);
    let serialized = serde_json::to_string(&int_val).unwrap();
    assert_eq!(serialized, r#"{"Int32":42}"#);
    
    let deserialized: DynamicValue = serde_json::from_str(&serialized).unwrap();
    assert_eq!(deserialized, int_val);
    assert!(deserialized.is_int32());
    assert_eq!(deserialized.as_int32().unwrap(), 42);
    
    // Test serialization of string
    let string_val = DynamicValue::string("hello world");
    let serialized = serde_json::to_string(&string_val).unwrap();
    assert_eq!(serialized, r#"{"String":"hello world"}"#);
    
    let deserialized: DynamicValue = serde_json::from_str(&serialized).unwrap();
    assert_eq!(deserialized, string_val);
    assert!(deserialized.is_string());
    assert_eq!(deserialized.as_string().unwrap(), "hello world");
    
    // Test serialization of complex nested structure
    let mut inner_map = std::collections::HashMap::new();
    inner_map.insert("nested".to_string(), DynamicValue::bool(true));
    
    let complex_val = DynamicValue::list(vec![
        DynamicValue::int64(123),
        DynamicValue::string("test".to_string()),
        DynamicValue::map(inner_map),
        DynamicValue::list(vec![DynamicValue::float64(3.14)]),
    ]);
    
    let serialized = serde_json::to_string(&complex_val).unwrap();
    let deserialized: DynamicValue = serde_json::from_str(&serialized).unwrap();
    
    assert_eq!(deserialized, complex_val);
    
    // Verify structure after deserialization
    let list = deserialized.as_list().unwrap();
    assert_eq!(list[0].as_int64().unwrap(), 123);
    assert_eq!(list[1].as_string().unwrap(), "test");
    let nested_map = list[2].as_map().unwrap();
    assert_eq!(nested_map.get("nested").unwrap().as_bool().unwrap(), true);
    let inner_list = list[3].as_list().unwrap();
    assert!((inner_list[0].as_float64().unwrap() - 3.14).abs() < f64::EPSILON);
}

#[test]
fn test_serialization_errors() {
    use serde_json;
    
    // Test that Custom types cannot be serialized
    let custom_val = DynamicValue::custom("test");
    
    match serde_json::to_string(&custom_val) {
        Err(e) => {
            // Verify the error message mentions that Custom type cannot be serialized
            assert!(e.to_string().contains("Cannot serialize Custom type"));
        }
        Ok(_) => panic!("Expected serialization to fail for Custom type"),
    }
    
    // Verify that custom types can still be created and used normally
    assert!(custom_val.is_custom());
}

#[tokio::test]
async fn test_clone_operations() {
    let original = DynamicValue::list(vec![
        DynamicValue::int32(1),
        DynamicValue::string("test".to_string()),
        DynamicValue::bool(true),
    ]);
    
    // Test cloning
    let cloned = original.clone();
    assert_eq!(original, cloned);
    
    // Modify original list and ensure clone is independent
    let mut original_mut = original;
    if let DynamicValue::List(ref mut list) = original_mut {
        list.push(DynamicValue::float64(3.14));
    }
    
    // The cloned value should not be affected
    assert_eq!(cloned.as_list().unwrap().len(), 3);
    assert_eq!(original_mut.as_list().unwrap().len(), 4);
}