use std::sync::Arc;
use std::time::Duration;
use tokio;

use reactive_trio::{ReactiveEngine, computation::anyvalue_from};
use reactive_trio::engine::monitoring::hang_detector::HangDetector;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting Deliberate Circular Hang Detection Test...");
    
    // Create the reactive engine with hang detector
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a simple circular dependency
    create_deliberate_circular_dependency(engine.clone()).await;
    
    println!("Circular dependency created. Waiting for hang detector to detect it...");
    
    // Wait for the hang detector to run its monitoring cycle
    // The hang detector checks every 2.5 seconds (5.0/2.0) and timeout is 5.0 seconds
    // So we wait a bit more than the timeout to ensure detection
    tokio::time::sleep(Duration::from_secs(7)).await;  // Wait 7 seconds
    
    // Now check what the hang detector found
    let comprehensive_analysis = engine._hang_detector.comprehensive_hang_detection();
    println!("\nHang Detector Results:");
    println!("  Detected {} hanging operations", comprehensive_analysis.len());
    
    for (op_name, op_info, circular_hints) in &comprehensive_analysis {
        println!("\n  Detected hang in operation: {}", op_name);
        println!("    Type: {}", op_info.operation_type);
        println!("    Started at: {}", op_info.start_time);
        println!("    Priority: {}", op_info.priority);
        println!("    Execution time: {} seconds", 
                 (engine._hang_detector.monot_time_func)() as u64 - op_info.start_time);
        
        if !circular_hints.is_empty() {
            println!("    Circular dependency hints:");
            for hint in circular_hints {
                println!("      - {}", hint);
            }
        } else {
            println!("    No circular dependency hints detected");
        }
    }
    
    if comprehensive_analysis.is_empty() {
        println!("\n  No hangs detected. This may indicate that our circular dependency");
        println!("  didn't create an actual hang condition, or the timeout hasn't passed yet.");
    }
    
    println!("\nDeliberate circular hang detection test completed!");
    Ok(())
}

async fn create_deliberate_circular_dependency(engine: Arc<ReactiveEngine>) {
    println!("\nCreating deliberate circular dependency...");
    
    // Create two reactive properties that will circularly depend on each other
    let prop_a = engine.define_property("circular_prop_a", 10i32);
    let prop_b = engine.define_property("circular_prop_b", 20i32);
    
    // Create computation A that depends on B - this could create a circular dependency
    let comp_a = {
        let prop_b_ref = prop_b.clone();
        reactive_trio::computation::Computation::new(
            "circular_comp_a".to_string(),
            move || {
                Box::pin(async move {
                    // This creates a dependency from A to B
                    let b_val = prop_b_ref.get_value();
                    // Simulate some work that takes time to potentially trigger timeout
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Ok(anyvalue_from(b_val + 1))
                })
            },
            Some(anyvalue_from(10i32)),
            true
        )
    };
    
    // Create computation B that depends on A - completing the circular dependency
    let comp_b = {
        let prop_a_ref = prop_a.clone();
        reactive_trio::computation::Computation::new(
            "circular_comp_b".to_string(),
            move || {
                Box::pin(async move {
                    // This creates a dependency from B to A
                    let a_val = prop_a_ref.get_value();
                    // Simulate some work that takes time to potentially trigger timeout
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Ok(anyvalue_from(a_val + 1))
                })
            },
            Some(anyvalue_from(20i32)),
            true
        )
    };
    
    // Register both computations
    engine.define_computation(Arc::new(comp_a));
    engine.define_computation(Arc::new(comp_b));
    
    // Trigger execution of the circular dependency chain by accessing the properties
    // This should create the circular dependency and potentially cause a hang
    println!("  Created circular dependency: A -> B -> A");
    println!("  Properties created: circular_prop_a and circular_prop_b");
    println!("  Computations created: circular_comp_a and circular_comp_b");
}