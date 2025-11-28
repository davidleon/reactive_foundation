use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::{DSLValue, DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Debugging Reactive Dictionary Functionality ===");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Create the reactive JavaScript extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // Set a simple user object in the runtime
    let user_obj = serde_json::json!({
        "name": "John",
        "age": 30
    });
    
    runtime_ref.define_property("user", DSLValue::String(user_obj.to_string())).await?;
    
    // Test JavaScript code with reactive dictionary access
    let js_code = r#"
        // Get the current value
        let initial_user = R.user;
        
        // First test: Get nested property via RAPI
        let name_before = RAPI.get_property("user.name");
        
        // Second test: Set nested property via RAPI
        RAPI.set_property("user.name", "Jane");
        
        // Third test: Get updated nested property via RAPI
        let name_after = RAPI.get_property("user.name");
        
        // Also try to get the updated user object
        let updated_user = R.user;
        
        // Return test results
        ({
            initial_user: initial_user,
            name_before: name_before,
            name_after: name_after,
            updated_user: updated_user
        });
    "#;
    
    println!("Executing JavaScript code...");
    match reactive_js_ext.execute_with_reactive_objects(js_code) {
        Ok(result) => {
            println!("JavaScript execution successful: {:?}", result);
            
            // Check the values from Rust side
            println!("\n--- Rust-side Verification ---");
            match runtime_ref.get_property("user").await {
                Ok(prop_ref) => {
                    match prop_ref.get_value().await {
                        Ok(dsl_val) => {
                            println!("R.user from Rust after JS operations: {:?}", dsl_val);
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
