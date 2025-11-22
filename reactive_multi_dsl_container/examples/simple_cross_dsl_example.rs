use std::sync::Arc;
use std::time::Duration;
use tokio;

use reactive_multi_dsl_container::ReactiveMultiDSLContainer;
use reactive_dsl_traits::DSLValue;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting Cross-DSL Reactive System Example");
    
    // Create reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create multi-DSL container with all DSLs enabled
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    // Define a reactive property that can be shared across all DSLs
    println!("\n1. Creating shared reactive property...");
    container.define_property_in_dsl("javascript", "temperature", DSLValue::Float(20.0)).await?;
    println!("  Temperature initially set to 20.0°C");
    
    // Update the temperature
    let temp_prop = container.get_property_from_dsl("javascript", "temperature").await?;
    temp_prop.set_value(DSLValue::Float(25.0)).await?;
    println!("  Temperature updated to 25.0°C");
    
    // Create a Lua computation that processes temperature
    println!("\n2. Creating Lua computation...");
    let lua_code = r#"
        -- Get temperature from shared property
        local temp = temperature
        -- Simple processing: add humidity factor
        local processed_temp = temp + 5
        print("Lua: Processed temperature = " .. processed_temp)
        return processed_temp
    "#;
    
    let lua_comp = container.define_computation_in_dsl(
        "lua",
        "temp_processor",
        lua_code,
        vec!["temperature".to_string()]
    ).await?;
    println!("  Lua computation 'temp_processor' defined");
    
    // Create a JavaScript computation that uses the Lua result
    println!("\n3. Creating JavaScript computation...");
    let js_code = r#"
        (function() {
            var luaResult = temp_processor;  // Get result from Lua computation
            var jsResult = luaResult * 2;    // JavaScript processing
            console.log("JS: Lua result = " + luaResult + ", JS result = " + jsResult);
            return jsResult;
        })()
    "#;
    
    let js_comp = container.define_computation_in_dsl(
        "javascript",
        "final_calculator",
        js_code,
        vec!["temp_processor".to_string()]  // Depends on Lua computation result
    ).await?;
    println!("  JavaScript computation 'final_calculator' defined");
    
    // Execute computations
    println!("\n4. Executing computations...");
    let lua_result = lua_comp.execute().await?;
    println!("  Lua computation result: {:?}", lua_result);
    
    let js_result = js_comp.execute().await?;
    println!("  JavaScript computation result: {:?}", js_result);
    
    // Update temperature and re-execute to demonstrate reactivity
    println!("\n5. Updating temperature and re-executing...");
    temp_prop.set_value(DSLValue::Float(30.0)).await?;
    println!("  Temperature updated to 30.0°C");
    
    // Wait briefly for any reactive updates
    tokio::time::sleep(Duration::from_millis(50)).await;
    
    let lua_result = lua_comp.execute().await?;
    println!("  Updated Lua result: {:?}", lua_result);
    
    let js_result = js_comp.execute().await?;
    println!("  Updated JavaScript result: {:?}", js_result);
    
    // Create a Python computation that integrates with the others
    println!("\n6. Adding Python computation for final processing...");
    let python_code = r#"
# Get values from other DSLs
lua_temp = temp_processor  # From Lua
js_result = final_calculator  # From JavaScript

# Python-specific processing
import math
final_value = math.sqrt(js_result) if js_result > 0 else 0

print(f"Python: lua_temp={lua_temp}, js_result={js_result}, final_value={final_value}")
result = final_value
"#;
    
    let python_comp = container.define_computation_in_dsl(
        "python",
        "final_analyzer",
        python_code,
        vec!["temp_processor".to_string(), "final_calculator".to_string()]
    ).await?;
    println!("  Python computation 'final_analyzer' defined");
    
    let python_result = python_comp.execute().await?;
    println!("  Python computation result: {:?}", python_result);
    
    println!("\nCross-DSL Reactive System Example completed successfully!");
    println!("\nKey features demonstrated:");
    println!("  - Properties shared across JavaScript, Lua, and Python DSLs");
    println!("  - Computations that depend on results from different DSLs");
    println!("  - Reactive updates propagating through the system");
    println!("  - Full integration using the Multi-DSL Container");
    
    println!("\nThis demonstrates the powerful combination of:");
    println!("  - Lua for fast numerical processing");
    println!("  - JavaScript for flexible expression evaluation");
    println!("  - Python for complex data analysis and scripting");
    println!("  - All coordinated through the reactive engine");
    
    Ok(())
}

use reactive_trio::ReactiveEngine;