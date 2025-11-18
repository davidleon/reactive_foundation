use dynamic_reactive::{DynamicValue, R, ReactiveStore, list, map};

#[tokio::test]
async fn test_improved_syntax() {
    // Using the new list! macro - much more ergonomic!
    let mixed_list = list!["adf", 123, true, 3.14];
    
    // Verify the list is properly created
    assert!(mixed_list.is_list());
    assert_eq!(mixed_list.as_list().unwrap().len(), 4);
    
    // Extract and verify individual elements
    let list = mixed_list.as_list().unwrap();
    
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
    
    // Test with the map! macro too
    let mixed_map = map!{
        "name" => "John",
        "age" => 30,
        "active" => true,
        "score" => 95.5
    };
    
    assert!(mixed_map.is_map());
    let map = mixed_map.as_map().unwrap();
    assert_eq!(map.len(), 4);
    assert_eq!(map.get("name").unwrap().as_string().unwrap(), "John");
    assert_eq!(map.get("age").unwrap().as_int32().unwrap(), 30);
    assert_eq!(map.get("active").unwrap().as_bool().unwrap(), true);
    assert!((map.get("score").unwrap().as_float64().unwrap() - 95.5).abs() < f64::EPSILON);
    
    // Test storing in reactive store
    let store = ReactiveStore::new();
    store.create("mixed_list".to_string(), mixed_list).unwrap();
    store.set("mixed_map".to_string(), mixed_map).unwrap();
    
    // Retrieve and verify
    let retrieved_list = store.get("mixed_list").unwrap();
    assert_eq!(retrieved_list.as_list().unwrap().len(), 4);
    
    let retrieved_map = store.get("mixed_map").unwrap();
    assert_eq!(retrieved_map.as_map().unwrap().len(), 4);
}

#[tokio::test]
async fn test_empty_collections() {
    // Test empty list
    let empty_list = list![];
    assert!(empty_list.is_list());
    assert_eq!(empty_list.as_list().unwrap().len(), 0);
    
    // Test empty map
    let empty_map = map!{};
    assert!(empty_map.is_map());
    assert_eq!(empty_map.as_map().unwrap().len(), 0);
}

#[tokio::test]
async fn test_nested_collections_with_macros() {
    // Create complex nested structures with the macros
    let complex_list = list![
        "hello",
        999_999_999_999i64,
        list![true, 2.718f32],  // Nested list
        map!{                   // Nested map
            "key" => "value",
            "number" => 42u32
        }
    ];
    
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

#[tokio::test]
async fn test_global_store_with_macros() {
    // Test the global reactive store with the new macros
    let mixed_list = list!["test", 42, false];
    R::create("macro_list".to_string(), mixed_list).unwrap();
    
    let retrieved = R::get("macro_list").unwrap();
    let elements = retrieved.as_list().unwrap();
    
    assert_eq!(elements[0].as_string().unwrap(), "test");
    assert_eq!(elements[1].as_int32().unwrap(), 42);
    assert_eq!(elements[2].as_bool().unwrap(), false);
}