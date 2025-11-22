use std::sync::Arc;
use std::time::Duration;
use tokio;

use reactive_dsl_traits::{MultiDSLContainer, DSLContainer, DSLRuntimeRef};
use reactive_javascript_dsl::JavaScriptRuntime;
use reactive_lua_dsl::LuaRuntime;
use reactive_python_dsl::PythonRuntime;
use reactive_trio::ReactiveEngine;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting Cross-DSL Reactive System Example");
    
    // Create reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Initialize the multi-DSL container
    let mut container = MultiDSLContainer::new();
    container.initialize(engine.clone() as Arc<dyn std::any::Any + Send + Sync>)?;
    
    // Create runtimes for each DSL
    let js_runtime = Arc::new(JavaScriptRuntime::new(engine.clone())?) as DSLRuntimeRef;
    let lua_runtime = Arc::new(LuaRuntime::new(engine.clone())?) as DSLRuntimeRef;
    let python_runtime = Arc::new(PythonRuntime::new(engine.clone())?) as DSLRuntimeRef;
    
    // Add runtimes to container with appropriate bridges
    use reactive_javascript_dsl::JavaScriptBridge;
    use reactive_lua_dsl::LuaBridge;
    use reactive_python_dsl::PythonBridge;
    
    container.add_named_runtime("javascript", js_runtime.clone(), Arc::new(JavaScriptBridge::new(js_runtime.clone(), engine.clone())))?;
    container.add_named_runtime("lua", lua_runtime.clone(), Arc::new(LuaBridge::new(lua_runtime.clone(), engine.clone())))?;
    container.add_named_runtime("python", python_runtime.clone(), Arc::new(PythonBridge::new(python_runtime.clone(), engine.clone())))?;
    
    // Define a reactive property in JavaScript that can be observed by all DSLs
    println!("\n1. Creating reactive properties...");
    let js_result = js_runtime.define_property("temperature", reactive_dsl_traits::DSLValue::Float(20.0)).await?;
    js_result.set_value(reactive_dsl_traits::DSLValue::Float(25.0)).await?;
    println!("  Temperature set to 25.0°C in JavaScript");
    
    // Define a property in Rust engine that will be used by all DSLs
    let humidity_prop = engine.define_property("humidity", 60i32);
    println!("  Humidity set to 60% in Rust engine");
    
    // Create a computation in Lua that processes temperature and humidity
    println!("\n2. Creating cross-DSL computations...");
    let lua_code = r#"
        -- Lua computation that calculates heat_index based on temperature and humidity
        local temp = temperature  -- Gets value from JavaScript
        local humidity = humidity  -- Gets value from Rust engine
        
        -- Simplified heat index calculation
        local heat_index = temp + (0.1 * humidity)
        print("Lua: Calculated heat_index = " .. heat_index .. " (temp=" .. temp .. ", humidity=" .. humidity .. ")")
        
        -- Return the value to be used by other DSLs
        heat_index
    "#;
    
    let lua_comp = lua_runtime.define_computation(
        "heat_index_calc",
        lua_code,
        vec!["temperature".to_string(), "humidity".to_string()]
    ).await?;
    println!("  Lua computation defined: heat_index_calc");
    
    // Create a computation in JavaScript that uses the heat index
    let js_code = r#"
        (function() {
            // Get values from other DSLs and Rust engine
            var heatIndex = heat_index_calc;  // Result from Lua computation
            var temp = temperature;
            
            // JavaScript computation to determine comfort level
            var comfortLevel = "comfortable";
            if (heatIndex > 30) {
                comfortLevel = "hot";
            } else if (heatIndex < 20) {
                comfortLevel = "cold";
            }
            
            console.log("JS: Comfort level is " + comfortLevel + " (heat index: " + heat_index + ")");
            return comfortLevel;
        })()
    "#;
    
    let js_comp = js_runtime.define_computation(
        "comfort_level",
        js_code,
        vec!["heat_index_calc".to_string(), "temperature".to_string()]
    ).await?;
    println!("  JavaScript computation defined: comfort_level");
    
    // Create a Python computation that uses the comfort level and triggers actions
    let python_code = r#"
import json

def determine_action():
    # Get values from other DSLs
    comfort_level = comfort_level  # From JavaScript
    temperature = temperature      # From JavaScript
    humidity = humidity            # From Rust
    
    print(f"Python: Received - comfort={comfort_level}, temp={temperature}, humidity={humidity}")
    
    # Determine action based on all values
    if comfort_level == "hot":
        action = "turn_on_fan"
    elif comfort_level == "cold":
        action = "turn_on_heater"
    else:
        action = "maintain_status_quo"
    
    print(f"Python: Determining action: {action}")
    return action

result = determine_action()
"#;
    
    let python_comp = python_runtime.define_computation(
        "action_determiner",
        python_code,
        vec!["comfort_level".to_string(), "temperature".to_string(), "humidity".to_string()]
    ).await?;
    println!("  Python computation defined: action_determiner");
    
    // Execute computations and observe results
    println!("\n3. Executing computations...");
    
    // Execute Lua computation first to calculate heat index
    let heat_index_result = lua_comp.execute().await?;
    println!("  Lua computation result: {:?}", heat_index_result);
    
    // Execute JavaScript computation to determine comfort level
    let comfort_result = js_comp.execute().await?;
    println!("  JavaScript computation result: {:?}", comfort_result);
    
    // Execute Python computation to determine action
    let action_result = python_comp.execute().await?;
    println!("  Python computation result: {:?}", action_result);
    
    // Update temperature and run computations again to demonstrate reactivity
    println!("\n4. Updating temperature and re-running computations...");
    js_result.set_value(reactive_dsl_traits::DSLValue::Float(35.0)).await?;
    println!("  Temperature updated to 35.0°C");
    
    // Update humidity in Rust engine
    humidity_prop.set_value(80);
    println!("  Humidity updated to 80%");
    
    // Wait briefly for reactive updates to propagate
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Execute computations again to see updated results
    let heat_index_result = lua_comp.execute().await?;
    println!("  Updated heat index: {:?}", heat_index_result);
    
    let comfort_result = js_comp.execute().await?;
    println!("  Updated comfort level: {:?}", comfort_result);
    
    let action_result = python_comp.execute().await?;
    println!("  Updated action: {:?}", action_result);
    
    // Demonstrate complex reactive chain
    println!("\n5. Setting up reactive chain...");
    
    // Subscribe to changes in the final action to demonstrate full reactivity
    let action_callback = Box::new(|value: reactive_dsl_traits::DSLValue| {
        println!("  Reactive chain triggered! New action: {:?}", value);
        Ok(())
    });
    
    python_comp.subscribe(action_callback).await?;
    
    // Update temperature again to trigger the full chain
    println!("\n6. Triggering full reactive chain...");
    js_result.set_value(reactive_dsl_traits::DSLValue::Float(15.0)).await?;
    println!("  Temperature set to 15.0°C (cold)");
    
    // Wait for all reactive updates to complete
    tokio::time::sleep(Duration::from_millis(200)).await;
    
    println!("\nCross-DSL Reactive System Example completed successfully!");
    println!("\nKey features demonstrated:");
    println!("  - Properties shared across JavaScript, Lua, and Python DSLs");
    println!("  - Computations that depend on values from different DSLs");
    println!("  - Reactive updates propagating through the entire system");
    println!("  - Complex workflows combining the strengths of multiple languages");
    println!("  - Centralized reactive engine coordinating all DSLs");
    
    // Shutdown container
    container.shutdown().await?;
    
    Ok(())
}
