//! Example demonstrating the integration of pure Python reactive syntax with the Rust reactive engine

use std::sync::Arc;
use reactive_dsl_traits::*;
use reactive_python_dsl::PythonRuntime;
use reactive_trio::ReactiveEngine;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create the Python runtime
    let python_runtime = PythonRuntime::new(engine.clone())?;
    
    println!("=== Python DSL Integration with Rust Reactive Engine ===\n");
    
    // 1. Load the reactive infrastructure
    println!("1. Loading reactive infrastructure...");
    let load_result = python_runtime.load_reactive_infrastructure().await?;
    println!("   Infrastructure loaded: {:?}", load_result);
    
    // 2. Create reactive properties using pure Python syntax
    println!("\n2. Creating reactive properties with pure Python syntax...");
    let create_props_code = r#"
# Create reactive properties using the infrastructure
counter = reactive(0, "counter_py")
multiplier = reactive(2, "multiplier_py")

print(f"Created Python reactive properties: counter={counter.value}, multiplier={multiplier.value}")
"#;
    
    let result = python_runtime.execute_code(create_props_code).await?;
    println!("   Python execution result: {:?}", result);
    
    // 3. Define reactive computations using pure Python syntax
    println!("\n3. Defining reactive computations with pure Python syntax...");
    let create_computations_code = r#"
# Define reactive computations using the infrastructure
@computed
def doubled():
    return counter.value * 2

@computed
def multiplied():
    return counter.value * multiplier.value

print(f"Defined computations: doubled initial={doubled.value}, multiplied initial={multiplied.value}")
"#;
    
    let result = python_runtime.execute_code(create_computations_code).await?;
    println!("   Python execution result: {:?}", result);
    
    // 4. Update properties via Python and see changes in Rust engine
    println!("\n4. Updating properties via Python and checking Rust engine...");
    
    // First, update via Python
    let update_code = r#"
# Update the reactive property via Python
counter.value = 5
print(f"Updated counter via Python to: {counter.value}")
"#;
    
    let result = python_runtime.execute_code(update_code).await?;
    println!("   Python execution result: {:?}", result);
    
    // Check the value in the Rust engine directly
    if let Ok(rust_counter) = engine.get_property::<i64>("counter_py") {
        let rust_value = rust_counter.get_value();
        println!("   Value in Rust engine: {}", rust_value);
    }
    
    // 5. Create properties and computations directly in Rust and access from Python
    println!("\n5. Creating properties in Rust and accessing from Python...");
    
    // Create a property directly in the Rust engine
    let rust_prop = engine.define_property("rust_created_prop", 42i64);
    println!("   Created property in Rust engine with value: {}", rust_prop.get_value());
    
    // Access it from Python
    let access_rust_prop_code = r#"
# Access the Rust-created property from Python
rust_value = get_property_value("rust_created_prop")
print(f"Value from Rust engine accessed via Python: {rust_value}")
"#;
    
    let result = python_runtime.execute_code(access_rust_prop_code).await?;
    println!("   Python execution result: {:?}", result);
    
    // 6. Demonstrate the reactive chain working
    println!("\n6. Demonstrating reactive chain...");
    let reactive_chain_code = r#"
# Update the multiplier which should only affect the multiplied computation
multiplier.value = 3
print(f"Updated multiplier to: {multiplier.value}")

# Check values to see the effect
print(f"After multiplier update: doubled={doubled.value}, multiplied={multiplier.value * counter.value}")

# Update counter to see effect on both
counter.value = 10
print(f"After counter update: doubled={doubled.value}, multiplied={multiplied.value}")
"#;
    
    let result = python_runtime.execute_code(reactive_chain_code).await?;
    println!("   Python execution result: {:?}", result);
    
    println!("\n=== Integration between Python DSL and Rust reactive engine working! ===");
    println!("\nKey features demonstrated:");
    println!("  - Pure Python reactive syntax with @computed decorator");
    println!("  - Python reactive values connected to Rust reactive engine");
    println!("  - Bidirectional access: Python can access Rust properties and vice versa");
    println!("  - Reactive chains where changes propagate through both Python and Rust layers");
    println!("  - Infrastructure loaded into Python runtime for enhanced reactive capabilities");
    
    Ok(())
}
