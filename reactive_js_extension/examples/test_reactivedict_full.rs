use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::{DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Testing RAPI.ReactiveDict Core Functionality ===");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Create the reactive JavaScript extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // Test JavaScript code with RAPI.ReactiveDict basic functionality
    let js_code = r#"
        // Create a new ReactiveDict with initial values
        let user = RAPI.ReactiveDict({name: "John", age: 30, address: {city: "New York", zip: "10001"}});
        
        // Test accessing nested properties via the ReactiveDict object
        let name = user.name;
        let age = user.age;
        let city = user.address.city;
        
        // Test modifying properties
        user.name = "Jane";
        user.age = 25;
        user.address.city = "Boston";
        
        // Read back the modified values
        let updated_name = user.name;
        let updated_age = user.age;
        let updated_city = user.address.city;
        
        // Store the ReactiveDict object in the reactive system using JSON
        R.user_json = JSON.stringify({name: "Jane", age: 25, address: {city: "Boston", zip: "10001"}});
        
        // Now test accessing via path-based access (the core reactive dict functionality)
        let path_name = RAPI.get_property("user_json.name");
        let path_city = RAPI.get_property("user_json.address.city");
        
        // Update via path-based access
        RAPI.set_property("user_json.name", "Bob");
        RAPI.set_property("user_json.address.city", "Seattle");
        
        // Read back via path
        let path_updated_name = RAPI.get_property("user_json.name");
        let path_updated_city = RAPI.get_property("user_json.address.city");
        
        // Return test results
        ({
            name: name,
            age: age,
            city: city,
            updated_name: updated_name,
            updated_age: updated_age,
            updated_city: updated_city,
            path_name: path_name,
            path_city: path_city,
            path_updated_name: path_updated_name,
            path_updated_city: path_updated_city
        });
    "#;
    
    println!("Executing JavaScript code with RAPI.ReactiveDict functionality tests...");
    match reactive_js_ext.execute_with_reactive_objects(js_code) {
        Ok(result) => {
            println!("JavaScript execution successful: {:?}", result);
            
            // Check the final object from Rust side
            println!("\n--- Rust-side Verification ---");
            match runtime_ref.get_property("user_json").await {
                Ok(prop_ref) => {
                    match prop_ref.get_value().await {
                        Ok(dsl_val) => {
                            println!("Final R.user_json from Rust: {:?}", dsl_val);
                        },
                        Err(e) => println!("Error getting R.user_json value from Rust: {}", e),
                    }
                },
                Err(e) => println!("Error getting R.user_json from Rust: {}", e),
            }
        },
        Err(e) => {
            eprintln!("JavaScript execution failed: {}", e);
        }
    }
    
    Ok(())
}
