//! Example demonstrating the multi-DSL interoperation system
//! This example shows how to compile and execute DSL code from strings
//! and orchestrate computations using the Rust-based reactive engine

use std::sync::Arc;
use std::collections::HashMap;
use reactive_multi_dsl_container::{ReactiveMultiDSLContainer, CrossDSLOperation};
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::DSLValue;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Multi-DSL Interoperation Example");
    println!("===============================");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create and initialize the multi-DSL container
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    println!("Available DSLs: {:?}", container.get_available_dsls());
    
    // Get the orchestration system
    let orchestration = container.get_orchestration().unwrap();
    
    // Example 1: Execute DSL code from string with dependencies
    println!("\n1. Executing DSL code from string with dependencies:");
    
    // Define some properties in the reactive engine first
    let _counter_prop = engine.define_property("counter", 10i64);
    let _multiplier_prop = engine.define_property("multiplier", 2.5f64);
    
    // Execute Python code that uses these properties as dependencies
    let python_result = orchestration.execute_dsl_code_with_dependencies(
        "python",
        "result = counter * multiplier\nresult",
        &vec!["counter".to_string(), "multiplier".to_string()]
    ).await?;
    
    println!("   - Python execution result: {:?}", python_result);
    
    // Example 2: Sequential execution across multiple DSLs
    println!("\n2. Sequential execution across multiple DSLs:");
    
    let operations = vec![
        ("python", "initial = 5", Some("step1_result")),
        ("javascript", "step1_result * 2", Some("step2_result")),
        ("lua", "step2_result + 10", Some("final_result")),
    ];
    
    let seq_result = orchestration.execute_with_data_exchange(operations).await?;
    println!("   - Sequential execution result: {:?}", seq_result);
    
    // Example 3: Cross-DSL computation with shared state
    println!("\n3. Cross-DSL computation with shared state:");
    
    let mut dsl_code_map = HashMap::new();
    dsl_code_map.insert("python".to_string(), "x = 20\nx".to_string());
    dsl_code_map.insert("javascript".to_string(), "x + 5".to_string());
    
    let cross_comp = orchestration.create_cross_dsl_computation(
        "shared_state_comp",
        dsl_code_map,
        vec!["x".to_string()]
    ).await?;
    
    let cross_result = cross_comp.execute().await?;
    println!("   - Cross-DSL computation result: {:?}", cross_result);
    
    // Example 4: Complex cross-DSL operations with explicit synchronization
    println!("\n4. Complex cross-DSL operations with synchronization:");
    
    let complex_operations = vec![
        CrossDSLOperation::ExecuteCode {
            dsl_name: "python".to_string(),
            code: "value = 42".to_string(),
            result_property: Some("python_result".to_string()),
        },
        CrossDSLOperation::SyncProperty {
            source_dsl: "python".to_string(),
            source_prop: "python_result".to_string(),
            target_dsl: "javascript".to_string(),
            target_prop: "js_input".to_string(),
        },
        CrossDSLOperation::ExecuteCode {
            dsl_name: "javascript".to_string(),
            code: "js_input * 2".to_string(),
            result_property: Some("js_result".to_string()),
        },
    ];
    
    let complex_comp = orchestration.create_complex_cross_dsl_computation(
        "complex_orchestration",
        complex_operations,
        vec![]
    ).await?;
    
    let complex_result = complex_comp.execute().await?;
    println!("   - Complex orchestration result: {:?}", complex_result);
    
    // Example 5: Reactive computation that spans multiple DSLs
    println!("\n5. Reactive computation spanning multiple DSLs:");
    
    let dsl_executions = vec![
        ("python", "base = 100"),
        ("javascript", "base / 4"),
        ("lua", "result = base_value + 25"),
    ];
    
    let reactive_comp = orchestration.create_reactive_cross_dsl_computation(
        "reactive_span",
        dsl_executions,
        vec!["base_value".to_string()]
    ).await?;
    
    let reactive_result = reactive_comp.execute().await?;
    println!("   - Reactive cross-DSL result: {:?}", reactive_result);
    
    // Example 6: Synchronize values between DSLs
    println!("\n6. Synchronizing values between DSLs:");
    
    // Define a property in Python
    let python_prop = container.define_property_in_dsl("python", "sync_test", DSLValue::Integer(99)).await?;
    println!("   - Defined 'sync_test' in Python with value: {:?}", python_prop.get_value().await?);
    
    // Synchronize to JavaScript
    let sync_result = orchestration.sync_value_across_dsls(
        "python",
        "sync_test",
        "javascript",
        Some("js_sync_test")
    ).await?;
    println!("   - Synchronized to JavaScript: {:?}", sync_result);
    
    // Verify the value in JavaScript
    let js_prop = container.get_property_from_dsl("javascript", "js_sync_test").await?;
    println!("   - JavaScript property value: {:?}", js_prop.get_value().await?);
    
    println!("\nMulti-DSL orchestration example completed successfully!");
    
    // Clean up
    container.shutdown().await?;
    
    Ok(())
}
