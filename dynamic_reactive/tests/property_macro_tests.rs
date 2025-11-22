use dynamic_reactive::{map, dv, prop, set_prop, has_prop, remove_prop, get_nested_prop};

#[tokio::test]
async fn test_property_macros() {
    // Create a map object
    let mut obj = map!{
        "name" => "John",
        "age" => 30,
        "settings" => map!{
            "theme" => "dark",
            "notifications" => true
        }
    };
    
    // Test has_prop! macro
    assert!(has_prop!(obj, "name"));
    assert!(!has_prop!(obj, "email"));
    
    // Test prop! macro for getting properties
    let name = prop!(obj, "name");
    assert!(name.is_some());
    assert_eq!(name.unwrap().as_string().unwrap(), "John");
    
    let age = prop!(obj, "age");
    assert!(age.is_some());
    assert_eq!(age.unwrap().as_int32().unwrap(), 30);
    
    // Test set_prop! macro for setting properties
    let _ = set_prop!(obj, "email", "john@example.com");
    let email = prop!(obj, "email");
    assert!(email.is_some());
    assert_eq!(email.unwrap().as_string().unwrap(), "john@example.com");
    
    // Test set_prop! with different types
    let _ = set_prop!(obj, "score", 95.5);
    let score = prop!(obj, "score");
    assert!(score.is_some());
    assert!((score.unwrap().as_float64().unwrap() - 95.5).abs() < f64::EPSILON);
    
    let _ = set_prop!(obj, "active", true);
    let active = prop!(obj, "active");
    assert!(active.is_some());
    assert_eq!(active.unwrap().as_bool().unwrap(), true);
    
    // Test remove_prop! macro
    remove_prop!(obj, "age");
    assert!(!has_prop!(obj, "age"));
    
    // Test nested property access with get_nested_prop!
    let theme = get_nested_prop!(obj, "settings", "theme");
    assert!(theme.is_some());
    assert_eq!(theme.unwrap().as_string().unwrap(), "dark");
    
    let notifications = get_nested_prop!(obj, "settings", "notifications");
    assert!(notifications.is_some());
    assert_eq!(notifications.unwrap().as_bool().unwrap(), true);
    
    // Test setting nested properties by getting the nested object and modifying it
    if let Some(settings_val) = prop!(obj, "settings") {
        if settings_val.is_map() {
            let mut settings = settings_val.clone();
            let _ = set_prop!(settings, "language", "en");
            
            // Update the settings in the main object
            let _ = obj.set_prop("settings", settings);
        }
    }
    
    // Verify the nested property was updated
    let language = get_nested_prop!(obj, "settings", "language");
    assert!(language.is_some());
    assert_eq!(language.unwrap().as_string().unwrap(), "en");
}

#[tokio::test]
async fn test_macro_equivalence() {
    // Test manual vs macro for getting properties
    let obj = map!{"prop1" => "value1", "prop2" => 42};
    
    let manual_get = obj.get_prop("prop1");
    let macro_get = prop!(obj, "prop1");
    assert_eq!(manual_get, macro_get);
    
    let manual_has = obj.has_prop("prop1");
    let macro_has = has_prop!(obj, "prop1");
    assert_eq!(manual_has, macro_has);
    
    // Test setting properties separately
    let mut obj2 = map!{"prop1" => "value1", "prop2" => 42};
    obj2.set_prop("prop3", dv!("new_value")).unwrap();
    assert!(has_prop!(obj2, "prop3"));
    
    // Test with macro
    let mut obj3 = map!{"prop1" => "value1", "prop2" => 42};
    let _ = set_prop!(obj3, "prop4", "another_value");
    assert!(has_prop!(obj3, "prop4"));
    
    // Test removing properties
    let mut obj4 = map!{"prop1" => "value1", "prop2" => 42};
    let manual_remove = obj4.remove_prop("prop2");
    assert!(manual_remove.is_some());
    
    let mut obj5 = map!{"prop1" => "value1", "prop2" => 42};
    let macro_remove = remove_prop!(obj5, "prop2");
    assert!(macro_remove.is_some());
}

#[tokio::test]
async fn test_nested_property_macro() {
    let obj = map!{
        "user" => map!{
            "profile" => map!{
                "details" => map!{
                    "name" => "Alice"
                }
            }
        }
    };
    
    // Test deeply nested access
    let name = get_nested_prop!(obj, "user", "profile", "details", "name");
    assert!(name.is_some());
    assert_eq!(name.unwrap().as_string().unwrap(), "Alice");
    
    // Test with non-existent path
    let missing = get_nested_prop!(obj, "user", "profile", "missing", "field");
    assert!(missing.is_none());
    
    let missing2 = get_nested_prop!(obj, "missing", "profile", "details", "name");
    assert!(missing2.is_none());
}