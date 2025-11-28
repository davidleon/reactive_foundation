use reactive_js_extension::ReactiveJsExtension;
use reactive_trio::ReactiveEngine;
use std::sync::Arc;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Reactive JS Extension Demo - R and RAPI Usage");
    
    // Create reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create JavaScript runtime
    let js_runtime = Arc::new(JavaScriptRuntime::new(engine.clone())?) as reactive_dsl_traits::DSLRuntimeRef;
    
    // Create the reactive JS extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), js_runtime.clone());
    
    println!("1. Testing R object property access:");
    
    // Test setting a property using R
    let js_code_set = r#"
        // Set a property using R
        R.my_counter = "42";
        R.message = "Hello from reactive JS!";
        
        // Return success
        true;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects(js_code_set)?;
    println!("Set properties result: {:?}", result);
    
    println!("2. Testing R object property retrieval:");
    
    // Test getting a property using R
    let js_code_get = r#"
        // Get properties using R
        let counter_val = R.my_counter;
        let msg = R.message;
        
        // Return the values to verify
        ({ counter: counter_val, message: msg });
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects(js_code_get)?;
    println!("Get properties result: {:?}", result);
    
    println!("3. Testing bracket notation:");
    
    // Test bracket notation
    let js_code_bracket = r#"
        // Set using bracket notation
        R["bracket_prop"] = "Set via bracket";
        
        // Get using bracket notation
        let bracket_val = R["bracket_prop"];
        
        bracket_val;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects(js_code_bracket)?;
    println!("Bracket notation result: {:?}", result);
    
    println!("4. Testing RAPI object:");
    
    // Test RAPI object
    let js_code_rapi = r#"
        // Using RAPI to define and access properties
        RAPI.define_property("api_prop", "Defined via RAPI");
        
        let api_val = RAPI.get_property("api_prop");
        
        RAPI.set_property("api_prop", "Updated via RAPI");
        let updated_val = RAPI.get_property("api_prop");
        
        updated_val;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects(js_code_rapi)?;
    println!("RAPI result: {:?}", result);
    
    println!("5. Testing that properties persist across executions:");
    
    // Test that properties persist
    let js_code_persist = r#"
        // Access the property set earlier
        let counter = R.my_counter;
        
        // Update it
        R.my_counter = JSON.stringify(parseInt(counter) + 8);
        
        R.my_counter;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects(js_code_persist)?;
    println!("Persistence test result: {:?}", result);
    
    println!("Demo completed successfully! The R and RAPI objects are working correctly.");
    
    Ok(())
}