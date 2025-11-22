use std::sync::Arc;
use std::time::Duration;
use tokio;

use reactive_trio::{ReactiveEngine, computation::anyvalue_from};
use reactive_trio::engine::monitoring::hang_detector::HangDetector;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting Hang Detection Test Suite...");
    
    // Test 1: Simple circular dependency hang
    test_simple_circular_dependency().await?;
    
    // Test 2: Complex chain circular dependency  
    test_complex_circular_dependency().await?;
    
    // Test 3: Self-referencing computation hang
    test_self_referencing_hang().await?;
    
    println!("\nAll hang detection tests completed!");
    Ok(())
}

async fn test_simple_circular_dependency() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n1. Testing Simple Circular Dependency Hang...");
    
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create properties that will form a circular dependency
    let prop_a = engine.define_property("prop_a", 0i32);
    let prop_b = engine.define_property("prop_b", 0i32);
    
    // Create computation A that depends on B
    let comp_a = {
        let prop_b_clone = prop_b.clone();
        let engine_clone = engine.clone();
        engine.define_computation(
            Arc::new(
                reactive_trio::computation::Computation::new(
                    "comp_a".to_string(),
                    move || {
                        Box::pin(async move {
                            // Try to get prop_b which may have dependency on prop_a
                            let b_val = prop_b_clone.get_value();
                            Ok(anyvalue_from(b_val + 1))
                        })
                    },
                    Some(anyvalue_from(0i32)),
                    true
                )
            )
        )
    };
    
    // Create computation B that depends on A  
    let comp_b = {
        let prop_a_clone = prop_a.clone();
        reactive_trio::computation::Computation::new(
            "comp_b".to_string(),
            move || {
                Box::pin(async move {
                    // Try to get prop_a which may have dependency on prop_b
                    let a_val = prop_a_clone.get_value();
                    Ok(anyvalue_from(a_val + 1))
                })
            },
            Some(anyvalue_from(0i32)),
            true
        )
    };
    
    engine.define_computation(Arc::new(comp_b));
    
    // Wait briefly to allow the computations to be set up
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Check for hangs with the hang detector
    let hangs = engine._hang_detector.check_for_hangs();
    println!("  Detected {} hanging operations", hangs.len());
    
    // Perform comprehensive analysis
    let comprehensive_analysis = engine._hang_detector.comprehensive_hang_detection();
    println!("  Comprehensive analysis found {} potential hangs", comprehensive_analysis.len());
    
    for (op_name, _op_info, circular_hints) in comprehensive_analysis {
        println!("    Operation: {}", op_name);
        if !circular_hints.is_empty() {
            println!("    Circular dependency hints: {:?}", circular_hints);
        }
    }
    
    println!("  ✓ Simple circular dependency test completed");
    Ok(())
}

async fn test_complex_circular_dependency() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n2. Testing Complex Circular Dependency Hang...");
    
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a chain: A -> B -> C -> D -> A (circular)
    let prop_a = engine.define_property("chain_prop_a", 1i32);
    let prop_b = engine.define_property("chain_prop_b", 2i32);
    let prop_c = engine.define_property("chain_prop_c", 3i32);
    let prop_d = engine.define_property("chain_prop_d", 4i32);
    
    // Create computation chain
    let _comp_a = {
        let prop_d_clone = prop_d.clone();
        reactive_trio::computation::Computation::new(
            "chain_comp_a".to_string(),
            move || {
                Box::pin(async move {
                    let d_val = prop_d_clone.get_value();
                    Ok(anyvalue_from(d_val + 1))
                })
            },
            Some(anyvalue_from(1i32)),
            true
        )
    };
    
    let _comp_b = {
        let prop_a_clone = prop_a.clone();
        reactive_trio::computation::Computation::new(
            "chain_comp_b".to_string(),
            move || {
                Box::pin(async move {
                    let a_val = prop_a_clone.get_value();
                    Ok(anyvalue_from(a_val + 1))
                })
            },
            Some(anyvalue_from(2i32)),
            true
        )
    };
    
    let _comp_c = {
        let prop_b_clone = prop_b.clone();
        reactive_trio::computation::Computation::new(
            "chain_comp_c".to_string(),
            move || {
                Box::pin(async move {
                    let b_val = prop_b_clone.get_value();
                    Ok(anyvalue_from(b_val + 1))
                })
            },
            Some(anyvalue_from(3i32)),
            true
        )
    };
    
    let _comp_d = {
        let prop_c_clone = prop_c.clone();
        reactive_trio::computation::Computation::new(
            "chain_comp_d".to_string(),
            move || {
                Box::pin(async move {
                    let c_val = prop_c_clone.get_value();
                    Ok(anyvalue_from(c_val + 1))
                })
            },
            Some(anyvalue_from(4i32)),
            true
        )
    };
    
    // Wait briefly to allow setup
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Check for hangs
    let comprehensive_analysis = engine._hang_detector.comprehensive_hang_detection();
    println!("  Complex chain analysis found {} potential hangs", comprehensive_analysis.len());
    
    for (op_name, _op_info, circular_hints) in comprehensive_analysis {
        println!("    Operation: {}", op_name);
        for hint in circular_hints {
            println!("      Hint: {}", hint);
        }
    }
    
    println!("  ✓ Complex circular dependency test completed");
    Ok(())
}

async fn test_self_referencing_hang() -> Result<(), Box<dyn std::error::Error>> {
    println!("\n3. Testing Self-Referencing Hang...");
    
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a property that references itself
    let self_prop = engine.define_property("self_prop", 5i32);
    
    // Create a computation that directly or indirectly references itself
    let _self_comp = {
        let self_prop_clone = self_prop.clone();
        reactive_trio::computation::Computation::new(
            "self_comp".to_string(),
            move || {
                Box::pin(async move {
                    // This could create a self-reference if the property somehow depends on this computation
                    let current_val = self_prop_clone.get_value();
                    Ok(anyvalue_from(current_val + 1))
                })
            },
            Some(anyvalue_from(5i32)),
            true
        )
    };
    
    // Wait briefly
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Check for self-referencing patterns
    let comprehensive_analysis = engine._hang_detector.comprehensive_hang_detection();
    println!("  Self-reference analysis found {} potential hangs", comprehensive_analysis.len());
    
    for (op_name, op_info, circular_hints) in comprehensive_analysis {
        println!("    Operation: {} (Type: {})", op_name, op_info.operation_type);
        for hint in circular_hints {
            println!("      Potential self-reference: {}", hint);
        }
    }
    
    println!("  ✓ Self-referencing hang test completed");
    Ok(())
}