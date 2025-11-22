//! Example demonstrating how to use the multi-DSL system in practice
//! This example shows how to create a reactive system with properties and computations
//! that can be defined and manipulated across Python, JavaScript, and Lua DSLs
//! It also demonstrates the configuration system for controlling which DSLs are enabled

use std::sync::Arc;
use reactive_multi_dsl_container::{ReactiveMultiDSLContainer, MultiDSLConfig};
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::DSLValue;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Reactive Multi-DSL System Demo");
    println!("==============================");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Example 1: Full container with all DSLs enabled (default configuration)
    println!("\n=== Example 1: Full container with all DSLs ===");
    
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    println!("Available DSLs: {:?}", container.get_available_dsls());
    
    // Define properties in different DSLs
    println!("\n1. Defining properties in different DSLs:");
    
    // Define a counter property in Python
    let counter_prop = container.define_property_in_dsl(
        "python", 
        "counter", 
        DSLValue::Integer(0)
    ).await?;
    println!("   - Defined 'counter' property in Python: {:?}", counter_prop.name());
    
    // Define a multiplier property in JavaScript
    let multiplier_prop = container.define_property_in_dsl(
        "javascript", 
        "multiplier", 
        DSLValue::Float(2.5)
    ).await?;
    println!("   - Defined 'multiplier' property in JavaScript: {:?}", multiplier_prop.name());
    
    // Define a message property in Lua
    let message_prop = container.define_property_in_dsl(
        "lua", 
        "message", 
        DSLValue::String("Hello from Lua".to_string())
    ).await?;
    println!("   - Defined 'message' property in Lua: {:?}", message_prop.name());
    
    // Create computations that span across DSLs
    println!("\n2. Creating computations across DSLs:");
    
    // Create a computation in JavaScript that uses the Python counter
    let doubled_counter_comp = container.define_computation_in_dsl(
        "javascript",
        "doubled_counter",
        "counter * 2",  // This would access the Python-defined counter
        vec!["counter".to_string()]
    ).await?;
    println!("   - Created 'doubled_counter' computation in JavaScript: {:?}", doubled_counter_comp.name());
    
    // Create a computation in Lua that uses the JavaScript result
    let processed_comp = container.define_computation_in_dsl(
        "lua",
        "processed_value",
        "doubled_counter * multiplier",  // This would access both JavaScript and Python values
        vec!["doubled_counter".to_string(), "multiplier".to_string()]
    ).await?;
    println!("   - Created 'processed_value' computation in Lua: {:?}", processed_comp.name());
    
    // Execute computations and observe results
    println!("\n3. Executing computations:");
    
    // Execute the JavaScript computation
    let js_result = doubled_counter_comp.execute().await?;
    println!("   - JavaScript 'doubled_counter' result: {:?}", js_result);
    
    // Execute the Lua computation
    let lua_result = processed_comp.execute().await?;
    println!("   - Lua 'processed_value' result: {:?}", lua_result);
    
    // Example 2: Container with configuration limiting enabled DSLs
    println!("\n=== Example 2: Container with limited DSLs enabled ===");
    
    let config = MultiDSLConfig {
        enable_python: true,
        enable_javascript: true,
        enable_lua: false,  // Lua is disabled
        enabled_runtimes: vec!["python".to_string(), "javascript".to_string()],
    };
    
    let mut limited_container = ReactiveMultiDSLContainer::with_config(config);
    limited_container.initialize(engine.clone())?;
    
    println!("Available DSLs in limited container: {:?}", limited_container.get_available_dsls());
    
    // Test that Python and JavaScript work in the limited container
    let python_result = limited_container.execute_in_dsl("python", "x = 5\nx").await?;
    println!("   - Python result in limited container: {:?}", python_result);
    
    let js_result = limited_container.execute_in_dsl("javascript", "5 + 3").await?;
    println!("   - JavaScript result in limited container: {:?}", js_result);
    
    // Test that Lua fails when disabled
    match limited_container.execute_in_dsl("lua", "5 + 3").await {
        Ok(_) => println!("   - ERROR: Lua should have been disabled!"),
        Err(e) => println!("   - Lua correctly disabled: {}", e),
    }
    
    // Demonstrate property value access across DSLs
    println!("\n4. Accessing property values across DSLs:");
    
    let counter_value = counter_prop.get_value().await?;
    println!("   - Value of 'counter' (defined in Python): {:?}", counter_value);
    
    let multiplier_value = multiplier_prop.get_value().await?;
    println!("   - Value of 'multiplier' (defined in JavaScript): {:?}", multiplier_value);
    
    let message_value = message_prop.get_value().await?;
    println!("   - Value of 'message' (defined in Lua): {:?}", message_value);
    
    // Update properties and see changes propagate
    println!("\n5. Updating properties and observing changes:");
    
    // Update the counter property
    counter_prop.set_value(DSLValue::Integer(10)).await?;
    println!("   - Updated 'counter' to 10");
    
    // Execute computations again to see updated results
    let updated_js_result = doubled_counter_comp.execute().await?;
    println!("   - Updated JavaScript 'doubled_counter' result: {:?}", updated_js_result);
    
    let updated_lua_result = processed_comp.execute().await?;
    println!("   - Updated Lua 'processed_value' result: {:?}", updated_lua_result);
    
    // Execute some code directly in each DSL
    println!("\n6. Executing code directly in each DSL:");
    
    let python_result = container.execute_in_dsl("python", "result = counter + 5\nresult").await?;
    println!("   - Python code result: {:?}", python_result);
    
    let js_result = container.execute_in_dsl("javascript", "multiplier + 1").await?;
    println!("   - JavaScript code result: {:?}", js_result);
    
    let lua_result = container.execute_in_dsl("lua", "message .. ' - Updated!'").await?;
    println!("   - Lua code result: {:?}", lua_result);
    
    println!("\nMulti-DSL system demo completed successfully!");
    
    // Clean up
    container.shutdown().await?;
    limited_container.shutdown().await?;
    
    Ok(())
}
