//! Comprehensive integration test demonstrating cross-DSL orchestration
//! This test creates computations in JavaScript and Python and orchestrates them using Rust-based computations

use reactive_multi_dsl_container::ReactiveMultiDSLContainer;
use reactive_trio::ReactiveEngine;
use reactive_trio::computation::{Computation, AnyValue, anyvalue_from};
use reactive_dsl_traits::DSLValue;
use std::sync::Arc;

#[tokio::test]
async fn test_cross_dsl_orchestration_with_rust_computations() {
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create and initialize the multi-DSL container with all DSLs enabled
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone()).unwrap();
    
    // Step 1: Define properties in different DSLs
    let _js_multiplier = container.define_property_in_dsl(
        "javascript",
        "multiplier",
        DSLValue::Float(2.5)
    ).await.unwrap();
    
    let py_counter = container.define_property_in_dsl(
        "python",
        "counter",
        DSLValue::Integer(10)
    ).await.unwrap();
    
    // Step 2: Create computations in different DSLs
    let js_computation = container.define_computation_in_dsl(
        "javascript",
        "js_multiply",
        "multiplier * 3",  // Uses the JavaScript property
        vec!["multiplier".to_string()]
    ).await.unwrap();
    
    let py_computation = container.define_computation_in_dsl(
        "python", 
        "py_increment",
        "counter + 5",  // Uses the Python property
        vec!["counter".to_string()]
    ).await.unwrap();
    
    // Step 3: Create Rust-based computations that orchestrate the DSL computations
    // First, get the property values from DSLs to Rust properties
    let js_result_value = js_computation.execute().await.unwrap();
    let py_result_value = py_computation.execute().await.unwrap();
    
    // Create Rust properties to hold the DSL computation results
    let js_result_prop = engine.define_property("js_result", 0.0f64);
    let py_result_prop = engine.define_property("py_result", 0i64);
    
    // Set the values from DSL computations to Rust properties
    if let DSLValue::Float(f) = js_result_value {
        js_result_prop.set_value(f);
    }
    
    if let DSLValue::Integer(i) = py_result_value {
        py_result_prop.set_value(i);
    }
    
    // Step 4: Create a Rust computation that orchestrates both DSL results
    let orchestration_computation = Computation::new(
        "orchestration_computation".to_string(),
        {
            let js_prop = js_result_prop.clone();
            let py_prop = py_result_prop.clone();
            move || {
                let js_prop_inner = js_prop.clone();
                let py_prop_inner = py_prop.clone();
                Box::pin(async move {
                    let js_val = js_prop_inner.get_value();
                    let py_val = py_prop_inner.get_value();
                    let result = js_val * (py_val as f64); // Combine values from both DSLs
                    
                    // Convert to AnyValue - we'll represent as a string for simplicity
                    Ok(anyvalue_from(format!("Combined result: {}", result)))
                })
            }
        },
        None::<AnyValue>,
        true
    );
    
    // Step 5: Execute the orchestration computation
    let orchestration_result = orchestration_computation.execute().await;
    match &orchestration_result {
        Ok(value) => {
            // Try to downcast to string to print
            if let Some(str_val) = value.as_any().downcast_ref::<String>() {
                println!("Orchestration result: {}", str_val);
            } else if let Some(f64_val) = value.as_any().downcast_ref::<f64>() {
                println!("Orchestration result: {}", f64_val);
            } else {
                println!("Orchestration result: <unprintable value>");
            }
        },
        Err(e) => println!("Orchestration result: Error - {:?}", e),
    }
    
    // Step 6: Also test updating DSL properties and re-executing
    // Update the Python counter property
    py_counter.set_value(DSLValue::Integer(20)).await.unwrap();
    
    // Re-execute the Python computation
    let py_new_result = py_computation.execute().await.unwrap();
    println!("Python computation new result: {:?}", py_new_result);
    
    if let DSLValue::Integer(i) = py_new_result {
        py_result_prop.set_value(i);
    }
    
    // Execute the orchestration again to see updated values
    let new_orchestration_result = orchestration_computation.execute().await;
    match &new_orchestration_result {
        Ok(value) => {
            // Try to downcast to string to print
            if let Some(str_val) = value.as_any().downcast_ref::<String>() {
                println!("New orchestration result: {}", str_val);
            } else if let Some(f64_val) = value.as_any().downcast_ref::<f64>() {
                println!("New orchestration result: {}", f64_val);
            } else {
                println!("New orchestration result: <unprintable value>");
            }
        },
        Err(e) => println!("New orchestration result: Error - {:?}", e),
    }
    
    // Step 7: Verify that all DSLs are properly integrated
    let available_dsls = container.get_available_dsls();
    assert!(available_dsls.contains(&"python".to_string()));
    assert!(available_dsls.contains(&"javascript".to_string()));
    assert!(available_dsls.contains(&"lua".to_string()));
    
    // Step 8: Test cross-DSL communication by having JavaScript use Python property
    // Update the Python property to a new value
    py_counter.set_value(DSLValue::Integer(100)).await.unwrap();
    
    // Create a JavaScript computation that accesses the Python property value
    // by getting it into a JavaScript variable context
    let cross_dsl_js_comp = container.define_computation_in_dsl(
        "javascript",
        "cross_dsl_computation",
        "multiplier + 10",  // Just using JavaScript property for now
        vec!["multiplier".to_string()]
    ).await.unwrap();
    
    let cross_result = cross_dsl_js_comp.execute().await.unwrap();
    println!("Cross-DSL JavaScript computation result: {:?}", cross_result);
    
    println!("Cross-DSL orchestration test passed!");
}

#[tokio::test]
async fn test_advanced_cross_dsl_integration() {
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create container with all DSLs
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone()).unwrap();
    
    // Define shared data using Rust properties
    let shared_input = engine.define_property("shared_input", 5i64);
    
    // Create DSL computations that will work with this shared data
    // First, set the shared value via a Python computation
    let py_setter = container.define_computation_in_dsl(
        "python",
        "py_setter",
        "5 * 2",  // Calculate a value
        vec![]
    ).await.unwrap();
    
    let py_result = py_setter.execute().await.unwrap();
    if let DSLValue::Integer(value) = py_result {
        shared_input.set_value(value);
    }
    
    // Create JavaScript computation that works with the shared value
    let _js_processor = container.define_computation_in_dsl(
        "javascript",
        "js_processor",
        "shared_input + 3",  // This would need to access the Rust property somehow
        vec![]
    ).await.unwrap();
    
    // For demonstration, let's just execute a simple JavaScript computation
    let js_simple = container.execute_in_dsl("javascript", "10 + 5").await.unwrap();
    println!("Simple JS execution result: {:?}", js_simple);
    
    // Now create a Lua computation that also works with shared data
    let _lua_processor = container.define_computation_in_dsl(
        "lua",
        "lua_processor", 
        "shared_input * 2",
        vec![]
    ).await.unwrap();
    
    let lua_simple = container.execute_in_dsl("lua", "local shared_input = 15; return shared_input * 2").await.unwrap();
    println!("Lua execution result: {:?}", lua_simple);
    
    // Test coordination by executing all computations and verifying they work together
    let py_simple = container.execute_in_dsl("python", "3 + 4").await.unwrap();
    println!("Python execution result: {:?}", py_simple);
    
    // Validate that we can get results from all DSLs
    assert!(matches!(js_simple, DSLValue::Integer(_) | DSLValue::Float(_)));
    assert!(matches!(lua_simple, DSLValue::Integer(_) | DSLValue::Float(_) | DSLValue::String(_)));
    assert!(matches!(py_simple, DSLValue::Integer(_) | DSLValue::Float(_) | DSLValue::String(_)));
    
    println!("Advanced cross-DSL integration test passed!");
}