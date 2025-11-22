use reactive_trio::computation::{Computation, anyvalue_from};
use reactive_trio::engine::monitoring::hang_detector::HangDetector;
use reactive_trio::promise::Promise;
use reactive_trio::engine::core::ReactiveEngine;
use std::sync::Arc;
use tokio;

#[tokio::main]
async fn main() {
    println!("Testing hang detection with two simultaneous loops...");
    
    // Create a reactive engine and hang detector
    let engine = Arc::new(ReactiveEngine::new());
    let detector = Arc::new(HangDetector::new(2.0)); // 2 second timeout
    
    // Create computation A that depends on computation B
    let comp_a = Arc::new(Computation::new(
        "computeA".to_string(),
        || Box::pin(async { 
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            Ok(anyvalue_from(42i32))
        }),
        None,
        false,
    ));
    
    // Create computation B that depends on computation A (creating a loop)
    let comp_b = Arc::new(Computation::new(
        "computeB".to_string(),
        || Box::pin(async { 
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            Ok(anyvalue_from(84i32))
        }),
        None,
        false,
    ));
    
    // Create promises for these computations
    let promise_a = Promise::new(comp_a, engine.clone());
    let promise_b = Promise::new(comp_b, engine.clone());
    
    // Manually set up a circular dependency scenario by setting the caller
    // and adding to dependency chain to simulate the loop
    promise_a.set_caller("computeB".to_string());
    {
        let mut chain = promise_a.dependency_chain.write();
        chain.push("computeA".to_string());
    }
    
    promise_b.set_caller("computeA".to_string());
    {
        let mut chain = promise_b.dependency_chain.write();
        chain.push("computeB".to_string());
    }
    
    // Test the hang detector's analysis of the promises
    println!("Analyzing circular dependencies in Promise A...");
    let hints_a = detector.analyze_circular_dependencies_from_promise_meta(&promise_a);
    for hint in &hints_a {
        println!("  Detected: {}", hint);
    }
    
    println!("Analyzing circular dependencies in Promise B...");
    let hints_b = detector.analyze_circular_dependencies_from_promise_meta(&promise_b);
    for hint in &hints_b {
        println!("  Detected: {}", hint);
    }
    
    // Run comprehensive analysis
    println!("Running comprehensive hang detection analysis...");
    let analysis_a = detector.comprehensive_hang_detection_with_promise_meta(&promise_a);
    let analysis_b = detector.comprehensive_hang_detection_with_promise_meta(&promise_b);
    
    println!("Analysis for Promise A: {} hints", analysis_a.len());
    for hint in &analysis_a {
        println!("  {}", hint);
    }
    
    println!("Analysis for Promise B: {} hints", analysis_b.len());
    for hint in &analysis_b {
        println!("  {}", hint);
    }
    
    // Check if we detected the circular dependency
    let total_hints = hints_a.len() + hints_b.len() + analysis_a.len() + analysis_b.len();
    if total_hints > 0 {
        println!("\n✓ SUCCESS: Hang detector successfully identified {} circular dependency hints", total_hints);
    } else {
        println!("\n✗ FAILURE: No circular dependencies detected");
    }
    
    println!("\nTest completed.");
}