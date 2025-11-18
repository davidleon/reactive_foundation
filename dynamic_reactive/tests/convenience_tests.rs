use dynamic_reactive::{DynamicValue, R, ReactiveStore, list, map, dv};

#[tokio::test]
async fn test_very_convenient_syntax() {
    // Using the new dv! macro - super concise!
    let int_val = dv!(30);
    let string_val = dv!("hello");
    let bool_val = dv!(true);
    let float_val = dv!(3.14);
    
    // Verify types
    assert!(int_val.is_int32());
    assert_eq!(int_val.as_int32().unwrap(), 30);
    
    assert!(string_val.is_string());
    assert_eq!(string_val.as_string().unwrap(), "hello");
    
    assert!(bool_val.is_bool());
    assert_eq!(bool_val.as_bool().unwrap(), true);
    
    assert!(float_val.is_float64());
    assert!((float_val.as_float64().unwrap() - 3.14).abs() < f64::EPSILON);
    
    // Using the dv! macro in list! macro - extremely convenient!
    let mixed_list = list![dv!("adf"), dv!(123), dv!(true), dv!(3.14)];
    
    // Or even more concise with automatic conversion:
    let mixed_list2 = list!["adf", 123, true, 3.14];  // This already worked from previous implementation
    
    // Verify both lists are the same
    assert_eq!(mixed_list, mixed_list2);
    
    // Using convenience methods directly on DynamicValue
    let int_from_method = DynamicValue::from_i32(42);
    let str_from_method = DynamicValue::from_str("world");
    let bool_from_method = DynamicValue::from_bool(false);
    let float_from_method = DynamicValue::from_f64(2.718);
    
    // Verify types
    assert_eq!(int_from_method.as_int32().unwrap(), 42);
    assert_eq!(str_from_method.as_string().unwrap(), "world");
    assert_eq!(bool_from_method.as_bool().unwrap(), false);
    assert!((float_from_method.as_float64().unwrap() - 2.718).abs() < f64::EPSILON);
    
    // Create complex structures with the most convenient syntax
    let complex_structure = list![
        "start",
        42,
        true,
        3.14159,
        list!["nested", 100],  // Nested list with convenience syntax
        map!{                  // Nested map with convenience syntax
            "key1" => "value1",
            "key2" => 200,
            "key3" => false
        }
    ];
    
    // Verify the complex structure
    let elements = complex_structure.as_list().unwrap();
    assert_eq!(elements.len(), 6);
    assert_eq!(elements[0].as_string().unwrap(), "start");
    assert_eq!(elements[1].as_int32().unwrap(), 42);
    assert_eq!(elements[2].as_bool().unwrap(), true);
    assert!((elements[3].as_float64().unwrap() - 3.14159).abs() < f64::EPSILON);
    
    // Check nested list
    let nested_list = elements[4].as_list().unwrap();
    assert_eq!(nested_list.len(), 2);
    assert_eq!(nested_list[0].as_string().unwrap(), "nested");
    assert_eq!(nested_list[1].as_int32().unwrap(), 100);
    
    // Check nested map
    let nested_map = elements[5].as_map().unwrap();
    assert_eq!(nested_map.len(), 3);
    assert_eq!(nested_map.get("key1").unwrap().as_string().unwrap(), "value1");
    assert_eq!(nested_map.get("key2").unwrap().as_int32().unwrap(), 200);
    assert_eq!(nested_map.get("key3").unwrap().as_bool().unwrap(), false);
    
    // Test in reactive store
    let store = ReactiveStore::new();
    store.create("simple_int".to_string(), dv!(999)).unwrap();
    store.set("simple_string".to_string(), dv!("test")).unwrap();
    
    assert_eq!(store.get_as::<i32>("simple_int").unwrap(), 999);
    assert_eq!(store.get_as::<String>("simple_string").unwrap(), "test");
}

#[tokio::test]
async fn test_dv_macro_with_different_types() {
    // Test dv! macro with different numeric types
    let i8_val = dv!(42i8);
    let i16_val = dv!(1000i16);
    let i32_val = dv!(50000i32);
    let i64_val = dv!(1000000i64);
    let u8_val = dv!(200u8);
    let u16_val = dv!(40000u16);
    let u32_val = dv!(3000000000u32);
    let u64_val = dv!(18000000000000000000u64);
    let f32_val = dv!(2.5f32);
    let f64_val = dv!(3.14159f64);
    
    // Verify types
    assert_eq!(i8_val.as_int8().unwrap(), 42);
    assert_eq!(i16_val.as_int16().unwrap(), 1000);
    assert_eq!(i32_val.as_int32().unwrap(), 50000);
    assert_eq!(i64_val.as_int64().unwrap(), 1000000);
    assert_eq!(u8_val.as_uint8().unwrap(), 200);
    assert_eq!(u16_val.as_uint16().unwrap(), 40000);
    assert_eq!(u32_val.as_uint32().unwrap(), 3000000000);
    assert_eq!(u64_val.as_uint64().unwrap(), 18000000000000000000);
    assert!((f32_val.as_float32().unwrap() - 2.5).abs() < f32::EPSILON);
    assert!((f64_val.as_float64().unwrap() - 3.14159).abs() < f64::EPSILON);
}

#[tokio::test]
async fn test_convenience_methods() {
    // Test all the convenience methods
    assert_eq!(DynamicValue::from_i32(123).as_int32().unwrap(), 123);
    assert_eq!(DynamicValue::from_str("test").as_string().unwrap(), "test");
    assert_eq!(DynamicValue::from_bool(true).as_bool().unwrap(), true);
    assert!((DynamicValue::from_f64(2.718).as_float64().unwrap() - 2.718).abs() < f64::EPSILON);
    assert_eq!(DynamicValue::from_i64(999999).as_int64().unwrap(), 999999);
    assert_eq!(DynamicValue::from_u32(888888).as_uint32().unwrap(), 888888);
}