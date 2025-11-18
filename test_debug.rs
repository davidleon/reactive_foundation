use reactive_trio::{ReactiveEngine, ReactiveEngineRStore};

#[tokio::main]
async fn main() {
    let engine = ReactiveEngine::new_arc();
    
    let source = engine.r().source(5.0f64);
    
    // Use the map method for fluent transformations
    let result = source
        .map(|x: f64| x * 2.0)
        .map(|x| x + 10.0)
        .map(|x| x * x);
    
    println!("Waiting for initial computations...");
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    
    // Check initial value: (5 * 2 + 10) ^ 2 = 400
    let initial_value = result.get_value();
    println!("Initial value: {}", initial_value);
    
    // Update source and verify chain updates
    println!("Setting source to 3.0...");
    source.set_value(3.0);
    
    println!("Waiting for updates...");
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    
    let updated_value = result.get_value();
    println!("Updated value: {}", updated_value);
    
    // (3 * 2 + 10) ^ 2 = 256
    println!("Expected: 256.0");
}