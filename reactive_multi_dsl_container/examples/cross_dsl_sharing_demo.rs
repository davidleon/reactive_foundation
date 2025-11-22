//! Example demonstrating how to share variables across different DSL runtimes
//! using the ReactiveMultiDSLContainer and orchestration system

use std::sync::Arc;
use reactive_multi_dsl_container::ReactiveMultiDSLContainer;
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::DSLValue;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Cross-DSL Variable Sharing Demo");
    println!("===============================");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create and initialize the multi-DSL container
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    println!("Available DSLs: {:?}", container.get_available_dsls());
    
    // Example 1: Define a property in one DSL and access it from another
    println!("\n1. Sharing variables between DSLs:");
    
    // Define a variable in Python
    let python_result = container.define_property_in_dsl(
        "python", 
        "shared_counter", 
        DSLValue::Integer(42)
    ).await?;
    println!("   - Defined 'shared_counter' in Python: {:?}", python_result.name());
    
    // Access the same variable from JavaScript (this will work if properly implemented)
    match container.get_property_from_dsl("javascript", "shared_counter").await {
        Ok(js_prop) => {
            let js_value = js_prop.get_value().await?;
            println!("   - Retrieved 'shared_counter' from JavaScript: {:?}", js_value);
        },
        Err(e) => {
            println!("   - JavaScript couldn't access 'shared_counter': {}", e);
            println!("   - This is expected because the JavaScript runtime doesn't currently share variables directly");
        }
    }
    
    // Example 2: Execute code in one DSL and use result in another
    println!("\n2. Executing and sharing computation results:");
    
    // Execute Python code that produces a result
    let python_code = "value = 10\nresult = value * 2";
    let python_exec_result = container.execute_in_dsl("python", python_code).await?;
    println!("   - Python execution result: {:?}", python_exec_result);
    
    // Example 3: Use the orchestration system to properly share values
    println!("\n3. Using orchestration for proper cross-DSL communication:");
    
    // Define a property in the central reactive engine
    let engine_counter = engine.define_property("engine_counter", 100i64);
    println!("   - Defined 'engine_counter' in central engine: {}", engine_counter.get_value());
    
    // In a full implementation, we would sync this to different DSLs
    // For now, let's manually define the same value in different DSLs
    container.define_property_in_dsl("python", "engine_counter", DSLValue::Integer(100)).await?;
    container.define_property_in_dsl("javascript", "engine_counter", DSLValue::Integer(100)).await?;
    container.define_property_in_dsl("lua", "engine_counter", DSLValue::Integer(100)).await?;
    
    // Execute code that uses the shared variable
    let python_code = "engine_counter + 10";
    let js_code = "engine_counter + 20";
    let lua_code = "engine_counter + 30";
    
    let python_result = container.execute_in_dsl("python", python_code).await?;
    let js_result = container.execute_in_dsl("javascript", js_code).await?;
    let lua_result = container.execute_in_dsl("lua", lua_code).await?;
    
    println!("   - Python result (engine_counter + 10): {:?}", python_result);
    println!("   - JavaScript result (engine_counter + 20): {:?}", js_result);
    println!("   - Lua result (engine_counter + 30): {:?}", lua_result);
    
    // Example 4: Demonstrate property synchronization (conceptual)
    println!("\n4. Cross-DSL synchronization (conceptual):\n   - In a full implementation, changing a property in one DSL would automatically\n     update the same-named property in other DSLs through the reactive engine\n   - The orchestration system would handle the synchronization");
    
    // Update the central property and see if DSLs reflect the change
    engine_counter.set_value(200);
    println!("   - Updated 'engine_counter' in central engine to: {}", engine_counter.get_value());
    
    // Example 5: Show how the orchestration system works conceptually
    println!("\n5. Orchestration system demonstration:");
    if let Some(orchestration) = container.get_orchestration() {
        println!("   - Orchestration system is available and ready");
        
        // Execute code with dependencies across DSLs
        match orchestration.execute_dsl_code_with_dependencies(
            "python",
            "result = engine_counter * 2",
            &vec!["engine_counter".to_string()]
        ).await {
            Ok(result) => println!("   - Cross-DSL execution result: {:?}", result),
            Err(e) => println!("   - Cross-DSL execution failed: {}", e),
        }
    } else {
        println!("   - Orchestration system is not available");
    }
    
    println!("\nCross-DSL variable sharing demo completed!");
    println!("The system provides infrastructure for sharing variables between DSLs through:");
    println!("1. A central reactive engine");
    println!("2. Synchronized properties across DSL runtimes");
    println!("3. An orchestration system to coordinate operations");
    
    Ok(())
}
