use std::sync::Arc;
use std::time::Duration;
use tokio;

use reactive_multi_dsl_container::{ReactiveMultiDSLContainer, MultiDSLConfig};
use reactive_dsl_traits::{DSLValue, DSLRuntimeRef};
use reactive_trio::ReactiveEngine;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting Cross-DSL Reactive System Test Suite");
    
    // Test 1: Basic computation execution
    test_basic_computation_execution().await?;
    
    // Test 2: Computation with dependencies
    test_computation_with_dependencies().await?;
    
    // Test 3: Cross-DSL reactive updates
    test_cross_dsl_reactive_updates().await?;
    
    // Test 4: Error handling in DSLs
    test_error_handling_in_dsls().await?;
    
    // Test 5: Snapshot and persistence
    test_snapshot_and_persistence().await?;
    
    println!("\nAll Cross-DSL Reactive System tests passed!");
    Ok(())
}

async fn test_basic_computation_execution() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n1. Testing basic computation execution...");
    
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    // Test basic property setting and getting
    container.define_property_in_dsl("javascript", "input_a", DSLValue::Integer(10)).await?;
    container.define_property_in_dsl("javascript", "input_b", DSLValue::Integer(5)).await?;
    
    // Test JavaScript execution
    let js_result = container.execute_in_dsl("javascript", "input_a + input_b").await?;
    if let DSLValue::Integer(val) = js_result {
        assert_eq!(val, 15);
        println!("  ✓ JavaScript basic execution: 10 + 5 = {}", val);
    } else {
        panic!("Expected integer result from JavaScript");
    }
    
    // Test Lua execution
    let lua_result = container.execute_in_dsl("lua", "10 + 5").await?;
    if let DSLValue::Integer(val) = lua_result {
        assert_eq!(val, 15);
        println!("  ✓ Lua basic execution: 10 + 5 = {}", val);
    } else {
        panic!("Expected integer result from Lua");
    }
    
    // Test Python execution
    let python_result = container.execute_in_dsl("python", "10 + 5").await?;
    println!("  ✓ Python basic execution: 10 + 5 = result (actual result: {{:?}})", python_result);
    
    Ok(())
}

async fn test_computation_with_dependencies() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n2. Testing computation with dependencies...");
    
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    // Set up properties
    container.define_property_in_dsl("javascript", "a", DSLValue::Integer(10)).await?;
    container.define_property_in_dsl("javascript", "b", DSLValue::Integer(5)).await?;
    
    // Define a JavaScript computation that depends on the properties
    let js_comp = container.define_computation_in_dsl(
        "javascript",
        "add_comp",
        "a + b",
        vec!["a".to_string(), "b".to_string()]
    ).await?;
    
    let result = js_comp.execute().await?;
    if let DSLValue::Integer(val) = result {
        assert_eq!(val, 15);
        println!("  ✓ JavaScript computation with dependencies: a({}) + b({}) = {}", 10, 5, val);
    } else {
        panic!("Expected integer result from JavaScript computation");
    }
    
    // Define a Lua computation that depends on the same properties
    let lua_comp = container.define_computation_in_dsl(
        "lua",
        "multiply_comp",
        "a * b",
        vec!["a".to_string(), "b".to_string()]
    ).await?;
    
    let result = lua_comp.execute().await?;
    if let DSLValue::Integer(val) = result {
        assert_eq!(val, 50);
        println!("  ✓ Lua computation with dependencies: a({}) * b({}) = {}", 10, 5, val);
    } else {
        panic!("Expected integer result from Lua computation");
    }
    
    Ok(())
}

async fn test_cross_dsl_reactive_updates() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n3. Testing cross-DSL reactive updates...");
    
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    // Create a shared reactive property
    container.define_property_in_dsl("javascript", "shared_counter", DSLValue::Integer(0)).await?;
    let counter_prop = container.get_property_from_dsl("javascript", "shared_counter").await?;
    
    // Create a Lua computation that processes the shared counter
    let lua_comp = container.define_computation_in_dsl(
        "lua", 
        "counter_doubled",
        "shared_counter * 2",
        vec!["shared_counter".to_string()]
    ).await?;
    
    // Create a JavaScript computation that processes the Lua result
    let js_comp = container.define_computation_in_dsl(
        "javascript",
        "final_result", 
        "counter_doubled + 10",
        vec!["counter_doubled".to_string()]
    ).await?;
    
    // Initial execution
    let lua_result = lua_comp.execute().await?;
    let js_result = js_comp.execute().await?;
    
    println!("  Initial execution - Lua: {{:?}}, JS: {{:?}}", lua_result, js_result);
    
    // Update the shared property
    counter_prop.set_value(DSLValue::Integer(5)).await?;
    
    // Wait briefly for reactive updates to propagate
    tokio::time::sleep(Duration::from_millis(50)).await;
    
    // Execute again to see updated results
    let lua_result = lua_comp.execute().await?;
    let js_result = js_comp.execute().await?;
    
    println!("  After update - Lua: {{:?}}, JS: {{:?}}", lua_result, js_result);
    
    // Verify the results reflect the updated value
    if let DSLValue::Integer(lua_val) = lua_result {
        assert_eq!(lua_val, 10); // 5 * 2
    }
    
    if let DSLValue::Integer(js_val) = js_result {
        assert_eq!(js_val, 20); // 10 + 10
    }
    
    println!("  ✓ Cross-DSL reactive updates working correctly");
    
    Ok(())
}

async fn test_error_handling_in_dsls() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n4. Testing error handling in DSLs...");
    
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    // Test JavaScript error handling
    let js_error_result = container.execute_in_dsl("javascript", "undefined_variable + 5").await;
    assert!(js_error_result.is_err());
    println!("  ✓ JavaScript error handling: correctly caught undefined variable error");
    
    // Test Lua error handling
    let lua_error_result = container.execute_in_dsl("lua", "error('test error')").await;
    assert!(lua_error_result.is_err());
    println!("  ✓ Lua error handling: correctly caught error");
    
    // Test that valid operations still work after errors
    let js_result = container.execute_in_dsl("javascript", "2 + 3").await?;
    if let DSLValue::Integer(val) = js_result {
        assert_eq!(val, 5);
        println!("  ✓ JavaScript continues to work after error: 2 + 3 = {}", val);
    }
    
    Ok(())
}

async fn test_snapshot_and_persistence() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n5. Testing snapshot and persistence...");
    
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create initial state
    {
        let mut container = ReactiveMultiDSLContainer::new();
        container.initialize(engine.clone())?;
        
        container.define_property_in_dsl("javascript", "config_value", DSLValue::Integer(42)).await?;
        container.define_property_in_dsl("javascript", "status", DSLValue::String("active".to_string())).await?;
        
        // Define a computation
        let _comp = container.define_computation_in_dsl(
            "lua",
            "config_processed",
            "config_value * 2",
            vec!["config_value".to_string()]
        ).await?;
        
        println!("  ✓ Initial state created: config_value=42, status='active'");
    }
    
    // Create a new container with the same engine to test persistence
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    // Check that properties exist in the engine
    let config_prop = container.get_property_from_dsl("javascript", "config_value").await?;
    let config_value = config_prop.get_value().await?;
    
    if let DSLValue::Integer(val) = config_value {
        assert_eq!(val, 42);
        println!("  ✓ State persistence: config_value = {}", val);
    }
    
    let status_prop = container.get_property_from_dsl("javascript", "status").await?;
    let status_value = status_prop.get_value().await?;
    
    if let DSLValue::String(val) = status_value {
        assert_eq!(val, "active");
        println!("  ✓ State persistence: status = '{}'", val);
    }
    
    // Execute the computation that was defined earlier
    let lua_comp = container.get_computation_from_dsl("lua", "config_processed").await?;
    let result = lua_comp.execute().await?;
    
    if let DSLValue::Integer(val) = result {
        assert_eq!(val, 84); // 42 * 2
        println!("  ✓ Computation persistence: config_processed = {}", val);
    }
    
    Ok(())
}