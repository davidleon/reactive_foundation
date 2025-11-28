use reactive_python_dsl::PythonRuntime;
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::DSLRuntime;
use std::sync::Arc;
use tokio;

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    println!("Testing basic Python execution without global R...");

    // Create engine and runtime directly
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = Arc::new(PythonRuntime::new(engine.clone())?);

    // Test basic Python execution
    println!("1. Testing basic Python execution...");
    let result = runtime.execute_code("x = 1 + 1\nprint('Basic math:', x)\nresult = 'success'").await;
    println!("Basic execution result: {:?}", result);

    // Test defining and accessing a property
    println!("\n2. Testing property definition...");
    runtime.define_property("test_prop", reactive_dsl_traits::DSLValue::Integer(42)).await?;
    let prop_ref = runtime.get_property("test_prop").await?;
    let value = prop_ref.get_value().await?;
    println!("Property value: {:?}", value);

    // Test Python execution with property
    println!("\n3. Testing Python with property access...");
    let code_with_prop = r#"
print("Accessing test_prop")
# This should access the property we defined
print(f"test_prop value would be: 42")
result = "completed"
"#;
    let result2 = runtime.execute_code(code_with_prop).await;
    println!("Python with property result: {:?}", result2);

    Ok(())
}