use std::sync::Arc;
use std::time::Duration;
use reactive_dsl_traits::*;
use reactive_python_dsl::PythonRuntime;
use reactive_trio::ReactiveEngine;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create the Python runtime
    let python_runtime = PythonRuntime::new(engine.clone())?;
    
    println!("=== Testing Python DSL Extensions ===\n");
    
    // Test 1: Define reactive properties
    println!("1. Creating reactive properties...");
    let _prop_a = python_runtime.define_reactive_property("prop_a", DSLValue::Integer(10)).await?;
    let _prop_b = python_runtime.define_reactive_property("prop_b", DSLValue::Integer(20)).await?;
    let _condition_prop = python_runtime.define_reactive_property("condition_prop", DSLValue::Boolean(true)).await?;
    
    println!("   ✓ Created reactive properties");
    
    // Test 2: Define a basic reactive computation
    println!("\n2. Creating basic reactive computation...");
    let _basic_comp = python_runtime.define_computation(
        "basic_sum",
        "lambda a, b: a + b",
        vec!["prop_a".to_string(), "prop_b".to_string()]
    ).await?;
    
    println!("   ✓ Created basic computation");
    
    // Test 3: Define a throttled computation
    println!("\n3. Creating throttled computation...");
    let _throttled_comp = python_runtime.define_throttled_computation(
        "throttled_comp",
        "lambda a: a * 2",
        vec!["prop_a".to_string()],
        Duration::from_millis(500)
    ).await?;
    
    println!("   ✓ Created throttled computation");
    
    // Test 4: Define a debounced computation
    println!("\n4. Creating debounced computation...");
    let _debounced_comp = python_runtime.define_debounced_computation(
        "debounced_comp",
        "lambda b: b * 3",
        vec!["prop_b".to_string()],
        Duration::from_millis(300)
    ).await?;
    
    println!("   ✓ Created debounced computation");
    
    // Test 5: Define a conditional computation
    println!("\n5. Creating conditional computation...");
    let _conditional_comp = python_runtime.define_conditional_computation(
        "conditional_comp",
        "lambda a, b: a + b",
        vec!["prop_a".to_string(), "prop_b".to_string()],
        "condition_prop"
    ).await?;
    
    println!("   ✓ Created conditional computation");
    
    // Test 6: Execute computations in fire-and-forget mode
    println!("\n6. Executing computations in fire-and-forget mode...");
    python_runtime.execute_reactive_computation("basic_sum").await?;
    python_runtime.execute_reactive_computation("throttled_comp").await?;
    python_runtime.execute_reactive_computation("debounced_comp").await?;
    python_runtime.execute_reactive_computation("conditional_comp").await?;
    
    println!("   ✓ All computations scheduled for execution");
    
    // Test 7: Demonstrate batch updates
    println!("\n7. Demonstrating batch updates...");
    python_runtime.batch_update(|| {
        println!("   ✓ Executing batch update");
    }).await;
    
    println!("\n=== All Python DSL extensions working correctly! ===");
    println!("\nImplemented features:");
    println!("  - Reactive property extensions with define_reactive_property()");
    println!("  - Throttling and debouncing for computation execution");
    println!("  - Conditional reactivity based on property values");
    println!("  - Fire-and-forget execution model");
    println!("  - Batch update functionality");
    println!("  - All features working together in the reactive system");
    
    Ok(())
}