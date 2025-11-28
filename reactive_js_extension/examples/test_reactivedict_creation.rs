use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::{DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Testing RAPI.ReactiveDict Creation ===");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Create the reactive JavaScript extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // Test JavaScript code to check if RAPI.ReactiveDict exists
    let js_code = r#"
        // Check if RAPI.ReactiveDict function exists
        let hasReactiveDict = typeof RAPI.ReactiveDict === 'function';
        
        // Create a simple ReactiveDict
        let test_dict = RAPI.ReactiveDict({a: 1, b: 2});
        
        // Check if it has the expected properties
        let dict_a = test_dict.a;
        let dict_b = test_dict.b;
        
        // Return test results
        ({
            hasReactiveDict: hasReactiveDict,
            dict_a: dict_a,
            dict_b: dict_b,
            test_dict_type: typeof test_dict
        });
    "#;
    
    println!("Executing JavaScript code to test RAPI.ReactiveDict creation...");
    match reactive_js_ext.execute_with_reactive_objects(js_code) {
        Ok(result) => {
            println!("JavaScript execution successful: {:?}", result);
        },
        Err(e) => {
            eprintln!("JavaScript execution failed: {}", e);
        }
    }
    
    Ok(())
}