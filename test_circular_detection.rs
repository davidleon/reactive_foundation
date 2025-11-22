use std::sync::Arc;
use std::time::Duration;
use tokio;

use reactive_trio::{ReactiveEngine, computation::anyvalue_from};
use reactive_trio::engine::monitoring::hang_detector::HangDetector;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Testing Circular Dependency Detection with Periodic Hang Detector...");
    
    // Create the reactive engine - this automatically includes the hang detector
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a simple circular dependency scenario
    create_circular_dependency_scenario(engine.clone()).await;
    
    println!("Circular dependency scenario created. Waiting for periodic hang detection...");
    
    // Wait for the hang detector to run its monitoring cycle
    // The hang detector is running as a periodic computation every 2.5 seconds (5.0/2.0) 
    // with a 5.0 second timeout, so we wait about 8 seconds to ensure detection
    for i in 1..=8 {
        println!("Waiting... {} seconds", i);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    
    // Now check what the hang detector found
    let comprehensive_analysis = engine._hang_detector.comprehensive_hang_detection();
    println!("\n=== HANG DETECTOR RESULTS ===");
    println!("Detected {} hanging operations", comprehensive_analysis.len());
    
    for (op_name, op_info, circular_hints) in &comprehensive_analysis {
        println!("\nHanging Operation: {}", op_name);
        println!("  Type: {}", op_info.operation_type);
        println!("  Started at: {}", op_info.start_time);
        println!("  Priority: {}", op_info.priority);
        println!("  Execution time: {} seconds", 
                 (engine._hang_detector.monot_time_func)() as u64 - op_info.start_time);
        
        if !circular_hints.is_empty() {
            println!("  Circular dependency hints:");
            for hint in circular_hints {
                println!("    - {}", hint);
            }
        } else {
            println!("  No circular dependency hints detected");
        }
    }
    
    if comprehensive_analysis.is_empty() {
        println!("\nNo hangs detected by the periodic hang detector.");
    } else {
        println!("\nHang detector successfully identified the circular dependency!");
    }
    
    println!("\nTest completed!");
    Ok(())
}

async fn create_circular_dependency_scenario(engine: Arc<ReactiveEngine>) {
    println!("\nCreating circular dependency scenario...");
    
    // Create two reactive properties that will circularly depend on each other
    let prop_a = engine.define_property("test_prop_a", 10i32);
    let prop_b = engine.define_property("test_prop_b", 20i32);
    
    // Create computation A that will access property B, creating dependency A->B
    let comp_a = {
        let prop_b_ref = prop_b.clone();
        let prop_a_ref = prop_a.clone();
        reactive_trio::computation::Computation::new(
            "circular_comp_a".to_string(),
            move || {
                Box::pin(async move {
                    println!("  comp_a executing, accessing prop_b...");
                    // This creates a dependency from A to B
                    let b_val = prop_b_ref.get_value();
                    println!("  comp_a got b_val: {}", b_val);
                    
                    // Now also access prop_a to make it a reactive computation
                    let a_val = prop_a_ref.get_value();
                    println!("  comp_a got a_val: {}", a_val);
                    
                    // Simulate some work that takes time to potentially trigger timeout
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    
                    // This creates a circular dependency scenario
                    Ok(anyvalue_from(b_val + a_val))
                })
            },
            Some(anyvalue_from(10i32)),
            true
        )
    };
    
    // Create computation B that will access property A, creating dependency B->A
    let comp_b = {
        let prop_a_ref = prop_a.clone();
        let prop_b_ref = prop_b.clone();
        reactive_trio::computation::Computation::new(
            "circular_comp_b".to_string(),
            move || {
                Box::pin(async move {
                    println!("  comp_b executing, accessing prop_a...");
                    // This creates a dependency from B to A
                    let a_val = prop_a_ref.get_value();
                    println!("  comp_b got a_val: {}", a_val);
                    
                    // Also access prop_b to make it reactive
                    let b_val = prop_b_ref.get_value();
                    println!("  comp_b got b_val: {}", b_val);
                    
                    // Simulate some work that takes time to potentially trigger timeout
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    
                    // This creates the circular dependency
                    Ok(anyvalue_from(a_val + b_val))
                })
            },
            Some(anyvalue_from(20i32)),
            true
        )
    };
    
    // Register both computations
    let comp_a_arc = Arc::new(comp_a);
    let comp_b_arc = Arc::new(comp_b);
    
    engine.define_computation(comp_a_arc);
    engine.define_computation(comp_b_arc);
    
    // Trigger execution of the computations to create the circular dependency
    println!("  Triggering computations to create circular dependency...");
    
    // Execute both computations to make them active
    let _handle_a = engine.schedule_computation(Arc::new(
        reactive_trio::computation::Computation::new(
            "trigger_a".to_string(),
            {
                let prop_a_clone = prop_a.clone();
                move || {
                    Box::pin(async move {
                        let _val = prop_a_clone.get_value();
                        Ok(anyvalue_from(0i32))
                    })
                }
            },
            None,
            true
        )
    ));
    
    let _handle_b = engine.schedule_computation(Arc::new(
        reactive_trio::computation::Computation::new(
            "trigger_b".to_string(),
            {
                let prop_b_clone = prop_b.clone();
                move || {
                    Box::pin(async move {
                        let _val = prop_b_clone.get_value();
                        Ok(anyvalue_from(0i32))
                    })
                }
            },
            None,
            true
        )
    ));
    
    println!("  Created circular dependency scenario: comp_a <-> comp_b");
    println!("  Properties: test_prop_a and test_prop_b");
    println!("  Computations: circular_comp_a and circular_comp_b");
}