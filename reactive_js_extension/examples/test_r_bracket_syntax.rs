use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::DSLRuntimeRef;
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Testing R['path'] Syntax for Reactive Dictionary ===");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Create the reactive JavaScript extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // Test JavaScript code with both RAPI and R["path"] syntax
    let js_code = r#"
        // First set a complex object
        R.user = JSON.stringify({
            name: "John",
            age: 30,
            address: {
                city: "New York",
                zip: "10001"
            }
        });
        
        // Test reading via different methods
        let user = R.user;
        let name_rapi = RAPI.get_property("user.name");
        let age_rapi = RAPI.get_property("user.age");
        let city_rapi = RAPI.get_property("user.address.city");
        
        // Test setting via RAPI
        RAPI.set_property("user.name", "Jane");
        let updated_name_rapi = RAPI.get_property("user.name");
        
        // Test setting via bracket notation
        R["user.age"] = 25;
        let updated_age_bracket = R["user.age"];
        
        // Test setting nested via bracket notation
        R["user.address.city"] = "Boston";
        let updated_city_bracket = R["user.address.city"];
        
        // Return test results
        ({
            user: user,
            name_rapi: name_rapi,
            age_rapi: age_rapi,
            city_rapi: city_rapi,
            updated_name_rapi: updated_name_rapi,
            updated_age_bracket: updated_age_bracket,
            updated_city_bracket: updated_city_bracket
        });
    "#;
    
    println!("Executing JavaScript code with reactive dictionary tests...");
    match reactive_js_ext.execute_with_reactive_objects(js_code) {
        Ok(result) => {
            println!("JavaScript execution successful: {:?}", result);
            
            // Check the final object from Rust side
            println!("\n--- Rust-side Verification ---");
            match runtime_ref.get_property("user").await {
                Ok(prop_ref) => {
                    match prop_ref.get_value().await {
                        Ok(dsl_val) => {
                            println!("Final R.user from Rust: {:?}", dsl_val);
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
