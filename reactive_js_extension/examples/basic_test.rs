use reactive_js_extension::ReactiveJsExtension;
use reactive_trio::ReactiveEngine;
use std::sync::Arc;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Reactive JS Extension Basic Test");
    
    // Create reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create JavaScript runtime
    let js_runtime = Arc::new(JavaScriptRuntime::new(engine.clone())?) as reactive_dsl_traits::DSLRuntimeRef;
    
    // Create the reactive JS extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), js_runtime.clone());
    
    println!("Testing basic JavaScript execution with reactive objects:");
    
    // Simple test without console
    let js_code = r#"
        typeof R !== 'undefined' && typeof RAPI !== 'undefined'
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects(js_code)?;
    println!("Basic test result: {:?}", result);
    
    // Test property setting
    let js_code2 = r#"
        R.test_prop = "Hello World";
        R.test_prop;
    "#;
    
    let result2 = reactive_js_ext.execute_with_reactive_objects(js_code2)?;
    println!("Property test result: {:?}", result2);
    
    println!("Basic tests completed successfully!");
    
    Ok(())
}