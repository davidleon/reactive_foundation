//! Integration tests for the multi-DSL system
//! These tests validate coordination between Python, JavaScript, and Lua DSLs

use reactive_multi_dsl_container::{ReactiveMultiDSLContainer, MultiDSLConfig};
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::DSLValue;
use std::sync::Arc;

#[tokio::test]
async fn test_full_multi_dsl_integration() {
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create and initialize the multi-DSL container
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone()).unwrap();
    
    // Test executing code in Python
    let python_result = container.execute_in_dsl("python", "2 + 3").await.unwrap();
    println!("Python result: {:?}", python_result);
    // The result will be a string representation since we're using the rustpython-vm
    // which returns representations of the values
    
    // Test executing code in JavaScript
    let js_result = container.execute_in_dsl("javascript", "5 + 3").await.unwrap();
    println!("JavaScript result: {:?}", js_result);
    
    // Test executing code in Lua
    let lua_result = container.execute_in_dsl("lua", "5 + 3").await.unwrap();
    println!("Lua result: {:?}", lua_result);
    
    // Define properties in different DSLs
    let counter_prop = container.define_property_in_dsl(
        "python", 
        "counter", 
        DSLValue::Integer(0)
    ).await.unwrap();
    assert_eq!(counter_prop.name(), "counter");
    
    let multiplier_prop = container.define_property_in_dsl(
        "javascript", 
        "multiplier", 
        DSLValue::Float(2.5)
    ).await.unwrap();
    assert_eq!(multiplier_prop.name(), "multiplier");
    
    let message_prop = container.define_property_in_dsl(
        "lua", 
        "message", 
        DSLValue::String("Hello".to_string())
    ).await.unwrap();
    assert_eq!(message_prop.name(), "message");
    
    // Test getting the properties back
    let retrieved_counter = container.get_property_from_dsl("python", "counter").await.unwrap();
    assert_eq!(retrieved_counter.name(), "counter");
    
    let retrieved_multiplier = container.get_property_from_dsl("javascript", "multiplier").await.unwrap();
    assert_eq!(retrieved_multiplier.name(), "multiplier");
    
    let retrieved_message = container.get_property_from_dsl("lua", "message").await.unwrap();
    assert_eq!(retrieved_message.name(), "message");
    
    // Create computations across DSLs
    let doubled_counter_comp = container.define_computation_in_dsl(
        "javascript",
        "doubled_counter", 
        "2",  // Simple expression for now
        vec![]
    ).await.unwrap();
    assert_eq!(doubled_counter_comp.name(), "doubled_counter");
    
    // Execute the computation
    let comp_result = doubled_counter_comp.execute().await.unwrap();
    println!("Computation result: {:?}", comp_result);
    
    // Verify all DSLs are available
    let available_dsls = container.get_available_dsls();
    assert!(available_dsls.contains(&"python".to_string()));
    assert!(available_dsls.contains(&"javascript".to_string()));
    assert!(available_dsls.contains(&"lua".to_string()));
    assert_eq!(available_dsls.len(), 3);
    
    println!("Full multi-DSL integration test passed!");
}

#[tokio::test]
async fn test_configurable_dsl_loading() {
    // Create a container with only Python and JavaScript enabled
    let config = MultiDSLConfig {
        enable_python: true,
        enable_javascript: true,
        enable_lua: false,
        enabled_runtimes: vec!["python".to_string(), "javascript".to_string()],
    };
    
    let mut container = ReactiveMultiDSLContainer::with_config(config);
    let engine = Arc::new(ReactiveEngine::new());
    
    container.initialize(engine).unwrap();
    
    // Check that only Python and JavaScript are available
    let available_dsls = container.get_available_dsls();
    assert!(available_dsls.contains(&"python".to_string()));
    assert!(available_dsls.contains(&"javascript".to_string()));
    assert!(!available_dsls.contains(&"lua".to_string()));
    assert_eq!(available_dsls.len(), 2);
    
    // Test that Python and JavaScript work
    let python_result = container.execute_in_dsl("python", "42").await.unwrap();
    println!("Python result in limited container: {:?}", python_result);
    
    let js_result = container.execute_in_dsl("javascript", "42").await.unwrap();
    println!("JavaScript result in limited container: {:?}", js_result);
    
    // Test that Lua fails when disabled
    let lua_result = container.execute_in_dsl("lua", "42").await;
    assert!(lua_result.is_err());
    
    println!("Configurable DSL loading test passed!");
}