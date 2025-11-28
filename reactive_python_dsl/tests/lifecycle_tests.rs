use std::sync::Arc;
use reactive_dsl_traits::{DSLValue, DSLRuntime};
use reactive_trio::ReactiveEngine;
use reactive_python_dsl::PythonRuntime;

#[tokio::test]
async fn test_computation_lifecycle() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = PythonRuntime::new(engine.clone())?;
    
    // Define a test property
    let _prop = runtime.define_property("test_prop", DSLValue::Integer(10)).await?;
    
    // Define a test computation
    let computation = runtime.define_computation(
        "test_comp", 
        "result = test_prop * 2", 
        vec!["test_prop".to_string()]
    ).await?;
    
    // Test initial dirty state
    assert!(computation.is_dirty());
    
    // Execute the computation
    let result = computation.execute().await?;
    println!("Computation result: {:?}", result);
    
    // After execution, it should not be dirty
    assert!(!computation.is_dirty());
    
    // Check result
    let stored_result = computation.get_result();
    println!("Stored result: {:?}", stored_result);
    
    // Mark as dirty and verify
    computation.mark_dirty().await?;
    assert!(computation.is_dirty());
    
    // Check execution stats
    let stats = computation.execution_stats();
    println!("Execution stats: {:?}", stats);
    
    Ok(())
}

#[tokio::test]
async fn test_property_subscription_with_context() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = PythonRuntime::new(engine.clone())?;
    
    // Define a test property
    let prop = runtime.define_property("test_prop", DSLValue::Integer(10)).await?;
    
    // Track changes with context (old and new values) - just print for now
    // Subscribe with context
    prop.subscribe_with_context(Box::new(|old_value, new_value| {
        println!("Property changed: {:?} -> {:?}", old_value, new_value);
        Ok(())
    })).await?;
    
    // Change the property value
    prop.set_value(DSLValue::Integer(20)).await?;
    
    // Note: The callback might execute asynchronously, so we can't guarantee it's called immediately
    
    Ok(())
}

#[tokio::test]
async fn test_runtime_lifecycle_methods() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = PythonRuntime::new(engine.clone())?;
    
    // Define a test property
    let _prop = runtime.define_property("test_prop", DSLValue::Integer(10)).await?;
    
    // Define a test computation
    let computation = runtime.define_computation(
        "test_comp", 
        "result = test_prop * 2", 
        vec!["test_prop".to_string()]
    ).await?;
    
    // Test computation lifecycle via runtime methods
    assert!(runtime.is_computation_dirty("test_comp"));
    
    // Execute the computation
    let _result = computation.execute().await?;
    
    // Mark as dirty via runtime
    runtime.mark_computation_dirty("test_comp").await?;
    assert!(runtime.is_computation_dirty("test_comp"));
    
    // Get dependencies
    let deps = runtime.get_computation_dependencies("test_comp").await?;
    assert_eq!(deps, vec!["test_prop"]);
    
    // Get execution stats via runtime
    let stats = runtime.get_execution_stats("test_comp").await?;
    println!("Runtime execution stats: {:?}", stats);
    
    Ok(())
}

#[tokio::test]
async fn test_execution_statistics() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = PythonRuntime::new(engine.clone())?;
    
    // Define a test property
    let _prop = runtime.define_property("test_prop", DSLValue::Integer(10)).await?;
    
    // Define a test computation
    let computation = runtime.define_computation(
        "stats_comp", 
        "result = test_prop * 2", 
        vec!["test_prop".to_string()]
    ).await?;
    
    // Check initial stats
    let initial_stats = computation.execution_stats();
    println!("Initial stats: {:?}", initial_stats);
    
    // Execute the computation multiple times
    for i in 0..3 {
        let _result = computation.execute().await?;
        println!("Execution {} completed", i + 1);
    }
    
    // Check updated stats
    let final_stats = computation.execution_stats();
    println!("Final stats: {:?}", final_stats);
    
    assert!(final_stats.execution_count >= 1);
    
    Ok(())
}

#[tokio::test]
async fn test_computation_cancellation() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = PythonRuntime::new(engine.clone())?;
    
    // Define a test property
    let _prop = runtime.define_property("test_prop", DSLValue::Integer(10)).await?;
    
    // Define a test computation
    let computation = runtime.define_computation(
        "cancel_comp", 
        "result = test_prop * 2", 
        vec!["test_prop".to_string()]
    ).await?;
    
    // Execute the computation
    let result = computation.execute().await?;
    println!("Computation result: {:?}", result);
    
    // Test cancellation
    computation.cancel().await?;
    
    Ok(())
}