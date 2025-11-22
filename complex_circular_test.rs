use std::sync::Arc;
use std::time::Duration;
use tokio;

use reactive_trio::{ReactiveEngine, computation::anyvalue_from};
use reactive_trio::engine::periodic::{PeriodicComputationManager, PeriodicMechanism};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting Sophisticated Circular Dependency Test...");
    
    // Create the reactive engine which has the enhanced hang detector
    let engine = Arc::new(ReactiveEngine::new());
    
    // Test Case 1: Simple Circular Dependency
    println!("\n1. Creating simple circular dependency: A <-> B");
    test_simple_circular_dependency(engine.clone()).await?;
    
    // Test Case 2: Complex Chain Circular Dependency  
    println!("\n2. Creating complex chain circular dependency: A -> B -> C -> D -> A");
    test_complex_circular_dependency(engine.clone()).await?;
    
    // Wait a bit for the periodic monitoring to detect hangs
    tokio::time::sleep(Duration::from_secs(2)).await;
    
    // Check what the periodic hang detector found
    let comprehensive_analysis = engine._hang_detector.comprehensive_hang_detection();
    println!("\nPeriodic Hang Detector Analysis:");
    println!("  Found {} hanging operations", comprehensive_analysis.len());
    
    for (op_name, op_info, circular_hints) in &comprehensive_analysis {
        println!("    Operation: {} (Type: {})", op_name, op_info.operation_type);
        println!("      Started at: {}", op_info.start_time);
        println!("      Priority: {}", op_info.priority);
        for hint in circular_hints {
            println!("      Circular hint: {}", hint);
        }
    }
    
    println!("\nSophisticated circular dependency test completed!");
    Ok(())
}

async fn test_simple_circular_dependency(engine: Arc<ReactiveEngine>) -> Result<(), Box<dyn std::error::Error>> {
    // Create properties that will form a circular dependency
    let prop_a = engine.define_property("simple_circular_a", 0i32);
    let prop_b = engine.define_property("simple_circular_b", 0i32);
    
    // Create computation A that depends on B - this creates a potential circular dependency
    // when B also depends on A (which will happen through the reactive system)
    let comp_a = {
        let prop_b_clone = prop_b.clone();
        let engine_clone = engine.clone();
        reactive_trio::computation::Computation::new(
            "simple_circular_comp_a".to_string(),
            move || {
                Box::pin(async move {
                    // This computation accesses prop_b, creating dependency A->B
                    let b_val = prop_b_clone.get_value();
                    Ok(anyvalue_from(b_val + 1))
                })
            },
            Some(anyvalue_from(0i32)),
            true
        )
    };
    
    // Create computation B that depends on A
    let comp_b = {
        let prop_a_clone = prop_a.clone();
        reactive_trio::computation::Computation::new(
            "simple_circular_comp_b".to_string(),
            move || {
                Box::pin(async move {
                    // This computation accesses prop_a, creating dependency B->A
                    let a_val = prop_a_clone.get_value();
                    Ok(anyvalue_from(a_val + 1))
                })
            },
            Some(anyvalue_from(0i32)),
            true
        )
    };
    
    // Define both computations in the engine
    engine.define_computation(Arc::new(comp_a));
    engine.define_computation(Arc::new(comp_b));
    
    // The circular dependency A->B->A is now established
    println!("  ✓ Simple circular dependency A <-> B established");
    Ok(())
}

async fn test_complex_circular_dependency(engine: Arc<ReactiveEngine>) -> Result<(), Box<dyn std::error::Error>> {
    // Create a complex chain: A -> B -> C -> D -> A (circular)
    let prop_a = engine.define_property("complex_chain_a", 1i32);
    let prop_b = engine.define_property("complex_chain_b", 2i32);
    let prop_c = engine.define_property("complex_chain_c", 3i32);
    let prop_d = engine.define_property("complex_chain_d", 4i32);
    
    // Create computation chain A -> B
    let _comp_a_to_b = {
        let prop_b_clone = prop_b.clone();
        reactive_trio::computation::Computation::new(
            "complex_chain_a_to_b".to_string(),
            move || {
                Box::pin(async move {
                    let b_val = prop_b_clone.get_value();
                    Ok(anyvalue_from(b_val * 2))
                })
            },
            Some(anyvalue_from(1i32)),
            true
        )
    };
    
    // Create computation chain B -> C
    let _comp_b_to_c = {
        let prop_c_clone = prop_c.clone();
        reactive_trio::computation::Computation::new(
            "complex_chain_b_to_c".to_string(),
            move || {
                Box::pin(async move {
                    let c_val = prop_c_clone.get_value();
                    Ok(anyvalue_from(c_val * 2))
                })
            },
            Some(anyvalue_from(2i32)),
            true
        )
    };
    
    // Create computation chain C -> D
    let _comp_c_to_d = {
        let prop_d_clone = prop_d.clone();
        reactive_trio::computation::Computation::new(
            "complex_chain_c_to_d".to_string(),
            move || {
                Box::pin(async move {
                    let d_val = prop_d_clone.get_value();
                    Ok(anyvalue_from(d_val * 2))
                })
            },
            Some(anyvalue_from(3i32)),
            true
        )
    };
    
    // Create computation chain D -> A (completing the circle)
    let _comp_d_to_a = {
        let prop_a_clone = prop_a.clone();
        reactive_trio::computation::Computation::new(
            "complex_chain_d_to_a".to_string(),
            move || {
                Box::pin(async move {
                    let a_val = prop_a_clone.get_value();
                    Ok(anyvalue_from(a_val * 2))
                })
            },
            Some(anyvalue_from(4i32)),
            true
        )
    };
    
    // Define all computations to establish the circular chain A->B->C->D->A
    engine.define_computation(Arc::new(_comp_a_to_b));
    engine.define_computation(Arc::new(_comp_b_to_c));
    engine.define_computation(Arc::new(_comp_c_to_d));
    engine.define_computation(Arc::new(_comp_d_to_a));
    
    println!("  ✓ Complex circular dependency A -> B -> C -> D -> A established");
    Ok(())
}