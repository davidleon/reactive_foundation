use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::{DSLRuntimeRef, DSLValue};
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Testing RAPI.ReactiveDict with Reactive Storage ===");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Set an initial user property
    runtime_ref.define_property("user_obj", DSLValue::String(r#"{"name": "Initial", "age": 20}"#.to_string())).await?;
    
    // Create the reactive JavaScript extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // Test JavaScript code with RAPI.ReactiveDict and reactive storage
    let js_code = r#"
        // Get an existing reactive object and wrap it as ReactiveDict
        let user_data = RAPI.get_property(\"user_obj\");
        
        // Create a new ReactiveDict with initial values
        let new_user = RAPI.ReactiveDict({name: \"John\", age: 30, city: \"New York\"});
        
        // Store the new user object in the reactive engine
        RAPI.set_property(\"new_user\", new_user);
        
        // Access the stored object back as a ReactiveDict
        let retrieved_user = RAPI.get_property(\"new_user\");
        
        // Test accessing properties
        let retrieved_name = retrieved_user.name;
        let retrieved_age = retrieved_user.age;
        
        // Update properties
        retrieved_user.name = \"Jane\";
        retrieved_user.age = 25;
        
        // Read updated values
        let updated_name = retrieved_user.name;
        let updated_age = retrieved_user.age;
        
        // Also test direct API access
        let direct_updated_name = RAPI.get_property(\"new_user.name\");
        RAPI.set_property(\"new_user.city\", \"Boston\");
        let updated_city = RAPI.get_property(\"new_user.city\");
        
        // Return test results
        ({
            retrieved_name: retrieved_name,
            retrieved_age: retrieved_age,
            updated_name: updated_name,
            updated_age: updated_age,
            direct_updated_name: direct_updated_name,
            updated_city: updated_city
        });
    "#;
    
    println!("Executing JavaScript code with RAPI.ReactiveDict reactive storage tests...");
    match reactive_js_ext.execute_with_reactive_objects(js_code) {
        Ok(result) => {
            println!("JavaScript execution successful: {:?}", result);
            
            // Check the final object from Rust side
            println!("\n--- Rust-side Verification ---");
            match runtime_ref.get_property("new_user").await {
                Ok(prop_ref) => {
                    match prop_ref.get_value().await {
                        Ok(dsl_val) => {
                            println!("Final R.new_user from Rust: {:?}", dsl_val);
                        },
                        Err(e) => println!("Error getting R.new_user value from Rust: {}", e),
                    }
                },
                Err(e) => println!("Error getting R.new_user from Rust: {}", e),
            }
        },
        Err(e) => {
            eprintln!("JavaScript execution failed: {}", e);
        }
    }
    
    Ok(())
}