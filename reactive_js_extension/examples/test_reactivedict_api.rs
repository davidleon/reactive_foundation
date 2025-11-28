use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::{DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Testing RAPI.ReactiveDict Functionality ===");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Create the reactive JavaScript extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // Test JavaScript code with RAPI.ReactiveDict
    let js_code = r#"
        // Test creating a ReactiveDict using RAPI
        let user_dict = RAPI.ReactiveDict({name: "John", age: 30, city: "New York"});
        
        // Test setting the ReactiveDict as a property
        R.user_data = user_dict;
        
        // Test accessing nested properties
        let name = R.user_data.name;
        let age = R.user_data.age;
        
        // Test modifying properties via ReactiveDict
        R.user_data.name = "Jane";
        R.user_data.age = 25;
        
        // Read back the modified values
        let updated_name = R.user_data.name;
        let updated_age = R.user_data.age;
        
        // Also test using RAPI methods with nested access
        let direct_name = RAPI.get_property("user_data.name");
        RAPI.set_property("user_data.city", "Boston");
        let updated_city = RAPI.get_property("user_data.city");
        
        // Return test results
        ({
            name: name,
            age: age,
            updated_name: updated_name,
            updated_age: updated_age,
            direct_name: direct_name,
            updated_city: updated_city
        });
    "#;
    
    println!("Executing JavaScript code with RAPI.ReactiveDict tests...");
    match reactive_js_ext.execute_with_reactive_objects(js_code) {
        Ok(result) => {
            println!("JavaScript execution successful: {:?}", result);
            
            // Check the final object from Rust side
            println!("\n--- Rust-side Verification ---");
            match runtime_ref.get_property("user_data").await {
                Ok(prop_ref) => {
                    match prop_ref.get_value().await {
                        Ok(dsl_val) => {
                            println!("Final R.user_data from Rust: {:?}", dsl_val);
                        },
                        Err(e) => println!("Error getting R.user_data value from Rust: {}", e),
                    }
                },
                Err(e) => println!("Error getting R.user_data from Rust: {}", e),
            }
        },
        Err(e) => {
            eprintln!("JavaScript execution failed: {}", e);
        }
    }
    
    Ok(())
}
