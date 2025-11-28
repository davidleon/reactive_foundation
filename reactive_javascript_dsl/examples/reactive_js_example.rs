use reactive_javascript_dsl::{JavaScriptRuntime, JavaScriptBridge};
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::*;
use std::sync::Arc;
use tokio;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create JavaScript runtime
    let js_runtime = Arc::new(JavaScriptRuntime::new(engine.clone())?);
    
    // Create JavaScript bridge
    let _bridge = JavaScriptBridge::new(js_runtime.clone(), engine.clone());
    
    // Example 1: Define reactive properties
    let prop_a = js_runtime.define_reactive_property("prop_a", DSLValue::Float(10.0)).await?;
    let _prop_b = js_runtime.define_reactive_property("prop_b", DSLValue::Float(20.0)).await?;
    
    println!("Defined reactive properties: prop_a = 10.0, prop_b = 20.0");
    
    // Example 2: Define a reactive computation that depends on prop_a and prop_b
    let _computation = js_runtime.define_computation(
        "sum_computation", 
        "prop_a + prop_b", 
        vec!["prop_a".to_string(), "prop_b".to_string()]
    ).await?;
    
    println!("Defined reactive computation: sum_computation = prop_a + prop_b");
    
    // Example 3: Execute the computation (it will execute automatically when dependencies change)
    // Let's change prop_a, which should trigger the computation
    prop_a.set_value(DSLValue::Float(30.0)).await?;
    println!("Changed prop_a to 30.0, computation should have been triggered automatically");
    
    // Example 4: Define a conditional reactive computation
    let _conditional_comp = js_runtime.define_conditional_computation(
        "conditional_comp",
        "flag_prop",
        "prop_a * 2",
        vec!["flag_prop".to_string(), "prop_a".to_string()]
    ).await?;
    
    // Define the flag property
    let _flag_prop = js_runtime.define_reactive_property("flag_prop", DSLValue::Boolean(true)).await?;
    
    println!("Defined conditional computation: conditional_comp");
    
    // Example 5: Batch update to prevent excessive triggering
    js_runtime.batch_update(|| {
        println!("Performing batch update...");
    }).await;
    
    // Example 6: Throttle and debounce computations
    let _throttled_comp = js_runtime.define_throttled_computation(
        "throttled_comp",
        "prop_a * 3",
        vec!["prop_a".to_string()],
        std::time::Duration::from_millis(100)
    ).await?;
    
    let _debounced_comp = js_runtime.define_debounced_computation(
        "debounced_comp",
        "prop_b * 4",
        vec!["prop_b".to_string()],
        std::time::Duration::from_millis(50)
    ).await?;
    
    println!("Defined throttled and debounced computations");
    
    // Example 7: Fire-and-forget execution
    js_runtime.execute_reactive_computation("sum_computation").await?;
    println!("Executed sum_computation in fire-and-forget mode");
    
    // Example 8: Reactive function wrapper
    let reactive_func = js_runtime.reactive(|| {
        Ok(DSLValue::String("Reactive function result".to_string()))
    });
    
    let result = reactive_func.execute().await?;
    println!("Reactive function result: {:?}", result);
    
    // Example 9: Subscribe to property changes
    let callback = Box::new(|_old_value: DSLValue, new_value: DSLValue| {
        println!("Property changed to: {:?}", new_value);
        Ok(())
    });
    
    js_runtime.subscribe_to_property("prop_a", callback).await?;
    
    // Change the property to trigger the subscription
    prop_a.set_value(DSLValue::Float(50.0)).await?;
    
    println!("JavaScript Reactive DSL example completed successfully!");
    
    Ok(())
}