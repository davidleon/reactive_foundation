use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::{DSLValue, DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Testing Reactive Dictionary Functionality ===");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Create the reactive JavaScript extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // First, let's define a simple user object
    let user_obj = serde_json::json!({
        "name": "John",
        "age": 30,
        "address": {
            "city": "New York",
            "zip": "10001"
        }
    });
    
    // Define the user property in the runtime
    runtime_ref.define_property("user", DSLValue::String(user_obj.to_string())).await?;
    println!("Defined user property with value: {}", user_obj);
    
    // Test JavaScript code with reactive dictionary access
    let js_code = r#"
        // Test getting the user object
        let user = R.user;
        
        // Test accessing nested properties via RAPI
        let name_via_api = RAPI.get_property("user.name");
        
        // Test setting nested properties via RAPI
        RAPI.set_property("user.name", "Jane");
        let updated_name = RAPI.get_property("user.name");
        
        // Return test results
        ({
            user: user,
            name_via_api: name_via_api,
            updated_name: updated_name
        });
    "#;
    
    println!("Executing JavaScript code:");
    println!("{}", js_code);
    println!("\n--- Execution Results ---");
    
    match reactive_js_ext.execute_with_reactive_objects(js_code) {
        Ok(result) => {
            println!("JavaScript execution successful: {:?}", result);
            
            // Check the values from Rust side
            println!("\n--- Rust-side Verification ---");
            match runtime_ref.get_property("user").await {
                Ok(prop_ref) => {
                    match prop_ref.get_value().await {
                        Ok(dsl_val) => {
                            println!("R.user from Rust: {:?}", dsl_val);
                        },
                        Err(e) => println!("Error getting R.user value from Rust: {}", e),
                    }
                },
                Err(e) => println!("Error getting R.user from Rust: {}", e),
            }
        },
        Err(e) => {
            eprintln!("JavaScript execution failed: {}", e);
        }
    }
    
    Ok(())
}