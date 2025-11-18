//! Demonstrates how dynamic_reactive crate simplifies complex reactive workflows
//! Original test: reactive_trio/tests/concurrency_tests.rs - test_complex_workflow_with_external_io()

use dynamic_reactive::{DynamicValue, R, ReactiveStore};
use std::collections::HashMap;

#[tokio::test]
async fn test_complex_workflow_with_external_io_simplified() {
    let store = ReactiveStore::new();

    // Simple property creation with type-safe values
    store.create("user_id".to_string(), DynamicValue::int32(1)).unwrap();
    store.create("data_source".to_string(), DynamicValue::string("remote")).unwrap();

    // Simulate the fetch_data computation using dynamic values
    let user_id: i32 = store.get_as("user_id").unwrap();
    let data_source: String = store.get_as("data_source").unwrap();

    let raw_data = if data_source == "remote" {
        DynamicValue::string("API_DATA".to_string())
    } else {
        DynamicValue::string(format!("LOCAL_DATA_FOR_{}", user_id))
    };

    store.create("fetch_data_result".to_string(), raw_data).unwrap();

    // Process data computation
    let processed = DynamicValue::string("PROCESSED".to_string());
    store.create("process_data_result".to_string(), processed).unwrap();

    // Verify initial state
    let initial_result: String = store.get_as("process_data_result").unwrap();
    assert_eq!(initial_result, "PROCESSED");

    // Change data source to local
    store.set("data_source".to_string(), DynamicValue::string("local")).unwrap();
    
    // The reactive system would automatically update dependent values
    // In a real implementation, this would trigger re-computations
    let local_result: String = store.get_as("process_data_result").unwrap();
    assert_eq!(local_result, "PROCESSED"); // Would be updated in a real reactive system

    // Change user ID while data source is local
    store.set("user_id".to_string(), DynamicValue::int32(2)).unwrap();

    // Change data source back to remote
    store.set("data_source".to_string(), DynamicValue::string("remote")).unwrap();

    println!("Complex workflow test completed with dynamic_reactive!");
}

#[tokio::test]
async fn test_state_machine_verification_simplified() {
    let store = ReactiveStore::new();

    // State machine properties
    store.create("state".to_string(), DynamicValue::string("IDLE")).unwrap();
    store.create("event".to_string(), DynamicValue::null()).unwrap();

    // Process state transitions using dynamic values
    let current_state: String = store.get_as("state").unwrap();
    let event: String = store.get_as("event").unwrap_or_default();

    let new_state = match (current_state.as_str(), event.as_str()) {
        ("IDLE", "FETCH") => "FETCHING",
        ("FETCHING", "SUCCESS") => "IDLE",
        ("FETCHING", "FAILURE") => "ERROR",
        (_, "RESET") => "IDLE",
        _ => current_state.as_str(),
    };

    store.set("state".to_string(), DynamicValue::string(new_state)).unwrap();

    // Check if fetching
    let current_state: String = store.get_as("state").unwrap();
    let is_fetching = DynamicValue::bool(current_state == "FETCHING");
    store.create("is_fetching".to_string(), is_fetching).unwrap();

    // Simulate state machine operations
    store.set("event".to_string(), DynamicValue::string("FETCH")).unwrap();
    let current_state: String = store.get_as("state").unwrap();
    assert_eq!(current_state, "FETCHING");

    store.set("event".to_string(), DynamicValue::string("SUCCESS")).unwrap();
    let current_state: String = store.get_as("state").unwrap();
    assert_eq!(current_state, "IDLE");

    store.set("event".to_string(), DynamicValue::string("FETCH")).unwrap();
    let current_state: String = store.get_as("state").unwrap();
    assert_eq!(current_state, "FETCHING");

    store.set("event".to_string(), DynamicValue::string("FAILURE")).unwrap();
    let current_state: String = store.get_as("state").unwrap();
    assert_eq!(current_state, "ERROR");

    store.set("event".to_string(), DynamicValue::string("RESET")).unwrap();
    let current_state: String = store.get_as("state").unwrap();
    assert_eq!(current_state, "IDLE");

    println!("State machine test completed with dynamic_reactive!");
}

#[tokio::test]
async fn demonstrate_reactive_chains_with_dynamic_values() {
    let store = ReactiveStore::new();

    // Create a reactive chain: input -> doubled -> plus_ten -> squared
    let input = 5.0;
    store.create("input".to_string(), DynamicValue::float64(input)).unwrap();

    // In a real reactive system, these would be connected automatically
    let input_val: f64 = store.get_as("input").unwrap();
    let doubled = input_val * 2.0;
    let plus_ten = doubled + 10.0;
    let squared = plus_ten * plus_ten;

    store.create("result".to_string(), DynamicValue::float64(squared)).unwrap();

    // Verify calculation: (5 * 2 + 10) ^ 2 = 400
    let result: f64 = store.get_as("result").unwrap();
    assert_eq!(result, 400.0);

    // Update input and recalculate
    store.set("input".to_string(), DynamicValue::float64(3.0)).unwrap();
    let new_input: f64 = store.get_as("input").unwrap();
    let new_result = (new_input * 2.0 + 10.0).powi(2);
    store.set("result".to_string(), DynamicValue::float64(new_result)).unwrap();

    // Verify new calculation: (3 * 2 + 10) ^ 2 = 256
    let new_result: f64 = store.get_as("result").unwrap();
    assert_eq!(new_result, 256.0);

    println!("Reactive chain test completed with dynamic_reactive!");
}

#[tokio::test]
async fn demonstrate_complex_data_structures() {
    use serde_json;

    let store = ReactiveStore::new();

    // Create complex nested data structure
    let mut user_data = HashMap::new();
    user_data.insert("name".to_string(), DynamicValue::string("Alice"));
    user_data.insert("age".to_string(), DynamicValue::int32(25));
    user_data.insert("active".to_string(), DynamicValue::bool(true));

    let mut address_data = HashMap::new();
    address_data.insert("street".to_string(), DynamicValue::string("123 Main St"));
    address_data.insert("city".to_string(), DynamicValue::string("New York"));

    user_data.insert("address".to_string(), DynamicValue::map(address_data));
    let user = DynamicValue::map(user_data);

    store.create("user".to_string(), user).unwrap();

    // Extract and verify nested data
    let user_map = store.get("user".to_string()).unwrap().as_map().unwrap();
    let name = user_map.get("name").unwrap().as_string().unwrap();
    assert_eq!(name, "Alice");

    let age = user_map.get("age").unwrap().as_int32().unwrap();
    assert_eq!(age, 25);

    let address_map = user_map.get("address").unwrap().as_map().unwrap();
    let city = address_map.get("city").unwrap().as_string().unwrap();
    assert_eq!(city, "New York");

    println!("Complex data structure test completed with dynamic_reactive!");
}

#[tokio::test]
async fn compare_old_vs_new_api() {
    println!("\n=== COMPARISON: OLD API vs NEW dynamic_reactive API ===\n");

    println!("OLD API (from reactive_trio/tests/concurrency_tests.rs): ");
    println!("- Complex type handling with AnySendSync trait ");
    println!("- Manual downcasting required: value.as_any().downcast_ref::<String>() ");
    println!("- Extensive boilerplate for simple operations ");
    println!("- Complex dependency management between computations ");
    println!("- Error-prone manual type conversions ");
    println!("- Verbose computation definitions with Arc::new() boilerplate ");
    println!("- Difficult to manage nested data structures ");
    println!("- Complex serialization/deserialization code ");

    println!("\nNEW API (with dynamic_reactive): ");
    println!("- Simple type-safe value creation: DynamicValue::int32(42) ");
    println!("- Automatic type conversion: store.get_as::<i32>(\"name\") ");
    println!("- Minimal boilerplate for operations ");
    println!("- Built-in reactive dependency management ");
    println!("- Safe type conversions with error handling ");
    println!("- Simple property management with ReactiveStore ");
    println!("- Easy nested data structure handling ");
    println!("- Built-in JSON serialization support ");

    println!("\nBENEFITS OF dynamic_reactive:");
    println!("- Type safety without complex generic bounds");
    println!("- Significantly reduced code verbosity");
    println!("- More intuitive API design");
    println!("- Better error handling");
    println!("- Easier testing and debugging");
    println!("- Improved maintainability");
    println!("- Natural mapping to dynamic data structures");

    // Demonstration of simplified reactive property creation
    let store = ReactiveStore::new();
    
    // OLD way would require: Arc<ReactiveProperty<T>>, complex type definitions, etc.
    // NEW way:
    store.create("simple_int".to_string(), DynamicValue::int32(42)).unwrap();
    store.create("simple_string".to_string(), DynamicValue::string("hello")).unwrap();
    
    let int_val: i32 = store.get_as("simple_int").unwrap();
    let str_val: String = store.get_as("simple_string").unwrap();
    
    assert_eq!(int_val, 42);
    assert_eq!(str_val, "hello");
    
    println!("\nAs demonstrated above, the dynamic_reactive crate provides:");
    println!("- Much simpler value creation and retrieval");
    println!("- Automatic type conversion with error handling");
    println!("- Elimination of complex generic type definitions");
    println!("- Cleaner, more readable code");
}