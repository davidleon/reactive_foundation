use std::sync::Arc;
use reactive_dsl_traits::{DSLValue, DSLRuntime};
use reactive_trio::ReactiveEngine;
use reactive_python_dsl::PythonRuntime;

#[tokio::test]
async fn test_computation_fallback_value() -> Result<(), Box<dyn std::error::Error>> {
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
    
    // Test setting and getting fallback value
    computation.set_fallback_value(Some(DSLValue::String("fallback_result".to_string())));
    
    let fallback = computation.get_fallback_value();
    assert_eq!(fallback, Some(DSLValue::String("fallback_result".to_string())));
    
    println!("Fallback value test passed!");
    Ok(())
}

#[tokio::test]
async fn test_error_propagation_control() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = PythonRuntime::new(engine.clone())?;
    
    // Define a test computation
    let computation = runtime.define_computation(
        "test_comp", 
        "result = 42", 
        vec![]
    ).await?;
    
    // Test error propagation control
    assert_eq!(computation.should_propagate_error(), true); // Default is true
    
    // Set error propagation to false
    computation.set_error_propagation(false);
    assert_eq!(computation.should_propagate_error(), false);
    
    // Set it back to true
    computation.set_error_propagation(true);
    assert_eq!(computation.should_propagate_error(), true);
    
    println!("Error propagation control test passed!");
    Ok(())
}

#[tokio::test]
async fn test_fallback_execution() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = PythonRuntime::new(engine.clone())?;
    
    // Define a test computation
    let computation = runtime.define_computation(
        "test_comp", 
        "result = 42", 
        vec![]
    ).await?;
    
    // Set a fallback value
    computation.set_fallback_value(Some(DSLValue::Integer(999)));
    
    // Test that execute_with_fallback is available and works
    let result = computation.execute_with_fallback().await?;
    // Note: This would execute the real computation if successful, but if it failed,
    // it would return the fallback value instead
    
    println!("Fallback execution test completed with result: {:?}", result);
    Ok(())
}