//! Test to confirm reactive behavior in DSLs works properly
//! This tests that when a property value changes, the subscription callback is triggered

use reactive_python_dsl::{PythonRuntime, PythonBridge, PythonDSLContainer};
use reactive_javascript_dsl::{JavaScriptRuntime, JavaScriptBridge};
use reactive_lua_dsl::{LuaRuntime, LuaBridge};
use reactive_dsl_traits::{DSLRuntime, DSLReactiveProperty, DSLContainer, DSLValue};
use reactive_trio::ReactiveEngine;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}, mpsc};
use tokio;

#[tokio::test]
async fn test_dsl_property_subscription_actually_works() {
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create atomic boolean to track if callback was called
    let callback_triggered = Arc::new(AtomicBool::new(false));
    let callback_triggered_clone = callback_triggered.clone();
    
    // Create JavaScript runtime
    let js_runtime = JavaScriptRuntime::new(engine.clone()).unwrap();
    
    // Define a property
    let initial_value = DSLValue::Integer(100);
    let property = js_runtime.define_property("test_prop", initial_value).await.unwrap();
    
    // Subscribe to property changes
    let result = property.subscribe(Box::new(move |value| {
        callback_triggered_clone.store(true, Ordering::SeqCst);
        println!("Property changed to: {:?}", value);
        Ok(())
    })).await;
    
    // Verify subscription succeeded
    assert!(result.is_ok());
    
    // Check that callback was not triggered yet
    assert!(!callback_triggered.load(Ordering::SeqCst));
    
    // Now update the property - this should trigger the callback
    property.set_value(DSLValue::Integer(200)).await.unwrap();
    
    // Check that callback was triggered  
    // Note: In a real async reactive system, this might need some time to propagate
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert!(callback_triggered.load(Ordering::SeqCst));
    
    println!("DSL property subscription reactive behavior test passed!");
}

#[tokio::test]
async fn test_cross_dsl_reactive_property_interaction() {
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create multiple runtime instances
    let python_runtime = PythonRuntime::new(engine.clone()).unwrap();
    let js_runtime = JavaScriptRuntime::new(engine.clone()).unwrap();
    
    // Track if the callback was triggered
    let callback_triggered = Arc::new(AtomicBool::new(false));
    let callback_triggered_clone = callback_triggered.clone();
    
    // Create property in JavaScript runtime
    let js_property = js_runtime.define_property("shared_prop", DSLValue::Float(10.0)).await.unwrap();
    
    // Subscribe to changes from JavaScript property
    js_property.subscribe(Box::new(move |value| {
        callback_triggered_clone.store(true, Ordering::SeqCst);
        println!("JavaScript property changed via Python update: {:?}", value);
        Ok(())
    })).await.unwrap();
    
    // Check that callback was not triggered yet
    assert!(!callback_triggered.load(Ordering::SeqCst));
    
    // Now access and update the same property from Python runtime
    // The Python runtime should access the same underlying reactive property
    let python_property = python_runtime.get_property("shared_prop").await.unwrap();
    python_property.set_value(DSLValue::Float(25.5)).await.unwrap();
    
    // Wait a bit for the reactive update to propagate
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    
    // Check that the JavaScript property subscription was triggered by Python update
    assert!(callback_triggered.load(Ordering::SeqCst));
    
    println!("Cross-DSL reactive property interaction test passed!");
}

#[tokio::test]
async fn test_dsl_computation_dependency_reactive_behavior() {
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create runtime
    let js_runtime = JavaScriptRuntime::new(engine.clone()).unwrap();
    
    // Track computation executions
    let execution_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let execution_count_clone = execution_count.clone();
    
    // Define a property that will be used as dependency
    let input_prop = js_runtime.define_property("input_value", DSLValue::Integer(5)).await.unwrap();
    
    // Subscribe to changes in the input property
    input_prop.subscribe(Box::new(move |_| {
        execution_count_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    })).await.unwrap();
    
    // Check initial state
    assert_eq!(execution_count.load(std::sync::atomic::Ordering::SeqCst), 0);
    
    // Update the property multiple times - should trigger subscription each time
    input_prop.set_value(DSLValue::Integer(10)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    
    input_prop.set_value(DSLValue::Integer(15)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    
    input_prop.set_value(DSLValue::Integer(20)).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    
    // Verify the subscription was triggered multiple times
    assert_eq!(execution_count.load(std::sync::atomic::Ordering::SeqCst), 3);
    
    println!("DSL computation dependency reactive behavior test passed!");
}