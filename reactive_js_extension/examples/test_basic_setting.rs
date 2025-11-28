use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::{DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Testing Basic JavaScript Property Setting ===");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Create the reactive JavaScript extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // Test JavaScript code with basic property setting
    let js_code = r#"
        // Set a simple property
        R.simple = "test_value";
        
        // Try to read it back
        let read_value = R.simple;
        
        // Set an object
        R.obj = JSON.stringify({key: "value"});
        
        // Read the object back
        let read_obj = R.obj;
        
        // Return test results
        ({
            read_value: read_value,
            read_obj: read_obj
        });
    "#;
    
    println!("Executing JavaScript code with basic property tests...");
    match reactive_js_ext.execute_with_reactive_objects(js_code) {
        Ok(result) => {
            println!("JavaScript execution successful: {:?}", result);
            
            // Check the properties from Rust side
            println!("\n--- Rust-side Verification ---");
            match runtime_ref.get_property("simple").await {
                Ok(prop_ref) => {
                    match prop_ref.get_value().await {
                        Ok(dsl_val) => {
                            println!("R.simple from Rust: {:?}", dsl_val);
                        },
                        Err(e) => println!("Error getting R.simple value from Rust: {}", e),
                    }
                },
                Err(e) => println!("Error getting R.simple from Rust: {}", e),
            }
            
            match runtime_ref.get_property("obj").await {
                Ok(prop_ref) => {
                    match prop_ref.get_value().await {
                        Ok(dsl_val) => {
                            println!("R.obj from Rust: {:?}", dsl_val);
                        },
                        Err(e) => println!("Error getting R.obj value from Rust: {}", e),
                    }
                },
                Err(e) => println!("Error getting R.obj from Rust: {}", e),
            }
        },
        Err(e) => {
            eprintln!("JavaScript execution failed: {}", e);
        }
    }
    
    Ok(())
}