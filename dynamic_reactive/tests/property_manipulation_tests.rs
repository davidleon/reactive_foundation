use dynamic_reactive::{DynamicValue, R, ReactiveStore, list, map, dv};

#[tokio::test]
async fn test_dynamic_property_manipulation() {
    // Create a DynamicValue map that we can manipulate like a dictionary
    let mut dvdict = map!{
        "name" => "John",
        "age" => 30
    };
    
    // Verify initial values
    assert_eq!(dvdict.as_map().unwrap().get("name").unwrap().as_string().unwrap(), "John");
    assert_eq!(dvdict.as_map().unwrap().get("age").unwrap().as_int32().unwrap(), 30);
    
    // Update properties using helper methods
    dvdict.set_prop("name", dv!("Jane")).unwrap();
    dvdict.set_prop("age", dv!(25)).unwrap();
    dvdict.set_prop("active", dv!(true)).unwrap();  // Add new property
    
    // Verify updated values
    assert_eq!(dvdict.as_map().unwrap().get("name").unwrap().as_string().unwrap(), "Jane");
    assert_eq!(dvdict.as_map().unwrap().get("age").unwrap().as_int32().unwrap(), 25);
    assert_eq!(dvdict.as_map().unwrap().get("active").unwrap().as_bool().unwrap(), true);
    
    // Get properties using helper methods
    let name: String = dvdict.get_prop("name").unwrap().convert_to().unwrap();
    let age: i32 = dvdict.get_prop("age").unwrap().convert_to().unwrap();
    let active: bool = dvdict.get_prop("active").unwrap().convert_to().unwrap();
    
    assert_eq!(name, "Jane");
    assert_eq!(age, 25);
    assert_eq!(active, true);
    
    // Test with nested objects
    let mut nested_dict = map!{
        "user" => map!{
            "name" => "Alice",
            "settings" => map!{
                "theme" => "dark",
                "notifications" => true
            }
        }
    };
    
    // Update nested properties
    if let DynamicValue::Map(ref mut outer_map) = nested_dict {
        if let Some(DynamicValue::Map(ref mut user_map)) = outer_map.get_mut("user") {
            user_map.insert("email".to_string(), dv!("alice@example.com"));
            
            if let Some(DynamicValue::Map(ref mut settings_map)) = user_map.get_mut("settings") {
                settings_map.insert("language".to_string(), dv!("en"));
            }
        }
    }
    
    // Verify nested updates
    let outer_map = nested_dict.as_map().unwrap();
    let user_map = outer_map.get("user").unwrap().as_map().unwrap();
    assert_eq!(user_map.get("email").unwrap().as_string().unwrap(), "alice@example.com");
    
    let settings_map = user_map.get("settings").unwrap().as_map().unwrap();
    assert_eq!(settings_map.get("language").unwrap().as_string().unwrap(), "en");
}

#[tokio::test]
async fn test_dv_map_extensions() {
    // Test creating and manipulating maps with the new methods
    let mut user = DynamicValue::empty_map();
    
    // Set multiple properties
    user.set_prop("id", dv!(12345)).unwrap();
    user.set_prop("username", dv!("testuser")).unwrap();
    user.set_prop("score", dv!(95.5)).unwrap();
    user.set_prop("active", dv!(true)).unwrap();
    
    // Verify properties
    assert_eq!(user.get_prop("id").unwrap().as_int32().unwrap(), 12345);
    assert_eq!(user.get_prop("username").unwrap().as_string().unwrap(), "testuser");
    assert!((user.get_prop("score").unwrap().as_float64().unwrap() - 95.5).abs() < f64::EPSILON);
    assert_eq!(user.get_prop("active").unwrap().as_bool().unwrap(), true);
    
    // Test has_prop method
    assert!(user.has_prop("username"));
    assert!(!user.has_prop("nonexistent"));
    
    // Test removing properties
    user.remove_prop("score");
    assert!(!user.has_prop("score"));
    
    // Test with reactive store
    let store = ReactiveStore::new();
    store.create("user_profile".to_string(), user).unwrap();
    
    let retrieved = store.get("user_profile").unwrap();
    assert!(retrieved.has_prop("username"));
    assert_eq!(retrieved.get_prop("username").unwrap().as_string().unwrap(), "testuser");
    assert!(!retrieved.has_prop("score"));
}