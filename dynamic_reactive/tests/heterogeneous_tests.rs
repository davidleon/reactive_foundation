use dynamic_reactive::{DynamicValue, ReactiveStore};

#[tokio::test]
async fn test_heterogeneous_list() {
    // Create a heterogeneous list similar to ["adf", 123]
    let heterogeneous_list = DynamicValue::list(vec![
        DynamicValue::string("adf"),  // String element
        DynamicValue::int32(123),     // Integer element
        DynamicValue::bool(true),     // Boolean element
        DynamicValue::float64(3.14),  // Float element
    ]);
    
    // Verify the list is properly created
    assert!(heterogeneous_list.is_list());
    assert_eq!(heterogeneous_list.as_list().unwrap().len(), 4);
    
    // Extract and verify individual elements
    let list = heterogeneous_list.as_list().unwrap();
    
    // First element: string
    assert!(list[0].is_string());
    assert_eq!(list[0].as_string().unwrap(), "adf");
    
    // Second element: integer
    assert!(list[1].is_int32());
    assert_eq!(list[1].as_int32().unwrap(), 123);
    
    // Third element: boolean
    assert!(list[2].is_bool());
    assert_eq!(list[2].as_bool().unwrap(), true);
    
    // Fourth element: float
    assert!(list[3].is_float64());
    assert!((list[3].as_float64().unwrap() - 3.14).abs() < f64::EPSILON);
    
    // Test storing and retrieving the heterogeneous list in the reactive store
    let store = ReactiveStore::new();
    store.create("mixed_list".to_string(), heterogeneous_list).unwrap();
    
    let retrieved_list = store.get("mixed_list").unwrap();
    assert!(retrieved_list.is_list());
    
    let retrieved_elements = retrieved_list.as_list().unwrap();
    assert_eq!(retrieved_elements.len(), 4);
    assert_eq!(retrieved_elements[0].as_string().unwrap(), "adf");
    assert_eq!(retrieved_elements[1].as_int32().unwrap(), 123);
}

#[tokio::test]
async fn test_complex_heterogeneous_nested_list() {
    // Create a more complex nested heterogeneous structure
    let complex_list = DynamicValue::list(vec![
        DynamicValue::string("hello"),
        DynamicValue::int64(999_999_999_999i64),
        DynamicValue::list(vec![  // Nested list
            DynamicValue::bool(true),
            DynamicValue::float32(2.718f32),
        ]),
        DynamicValue::map({  // Nested map
            let mut map = std::collections::HashMap::new();
            map.insert("key".to_string(), DynamicValue::string("value"));
            map.insert("number".to_string(), DynamicValue::uint32(42));
            map
        }),
    ]);
    
    // Verify the complex structure
    assert!(complex_list.is_list());
    let elements = complex_list.as_list().unwrap();
    assert_eq!(elements.len(), 4);
    
    // First element: string
    assert!(elements[0].is_string());
    assert_eq!(elements[0].as_string().unwrap(), "hello");
    
    // Second element: large integer
    assert!(elements[1].is_int64());
    assert_eq!(elements[1].as_int64().unwrap(), 999_999_999_999i64);
    
    // Third element: nested list
    assert!(elements[2].is_list());
    let nested_list = elements[2].as_list().unwrap();
    assert_eq!(nested_list.len(), 2);
    assert!(nested_list[0].is_bool());
    assert_eq!(nested_list[0].as_bool().unwrap(), true);
    assert!(nested_list[1].is_float32());
    assert!((nested_list[1].as_float32().unwrap() - 2.718).abs() < f32::EPSILON);
    
    // Fourth element: map
    assert!(elements[3].is_map());
    let nested_map = elements[3].as_map().unwrap();
    assert_eq!(nested_map.len(), 2);
    assert_eq!(nested_map.get("key").unwrap().as_string().unwrap(), "value");
    assert_eq!(nested_map.get("number").unwrap().as_uint32().unwrap(), 42);
}