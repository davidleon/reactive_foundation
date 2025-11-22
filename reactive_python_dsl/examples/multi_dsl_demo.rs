use reactive_python_dsl::{PythonDSLContainer};
use reactive_python_dsl::traits::DSLContainer;
use reactive_trio::ReactiveEngine;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create a new reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a Python DSL container
    let mut container = PythonDSLContainer::new();
    
    // Initialize the container with the reactive engine
    container.initialize(engine as Arc<dyn std::any::Any + Send + Sync>)?;
    
    println!("Python DSL Container initialized!");
    
    // Execute Python code
    println!("\n--- Executing Python code ---");
    match container.execute_in_runtime("python", "x = 5\ny = 3\nresult = x + y\nresult").await {
        Ok(result) => println!("Python result: {:?}", result),
        Err(e) => println!("Python error: {}", e),
    }
    
    // Execute more Python code
    println!("\n--- Executing more Python code ---");
    match container.execute_in_runtime("python", "def square(n):\n    return n * n\n\nsquare(4)").await {
        Ok(result) => println!("Python square function result: {:?}", result),
        Err(e) => println!("Python error: {}", e),
    }
    
    // Show available runtimes
    println!("\n--- Available Runtimes ---");
    for _runtime in container.get_all_runtimes() {
        println!("Python runtime available");
    }
    
    // Get the Python runtime and show its capabilities
    if let Some(_python_runtime) = container.get_runtime("python") {
        println!("\nPython runtime available");
        // In a real implementation, we would use the runtime for more complex operations
    }
    
    // Get bridge for connecting Python DSL to the reactive system
    if let Some(_python_bridge) = container.get_bridge("python") {
        println!("\nPython bridge available for reactive property mapping");
    }
    
    println!("\nPython DSL container is ready!");
    println!("This enables reactive programming with Python scripting language.");
    
    Ok(())
}