use std::sync::Arc;
use std::time::Duration;
use tokio;

use reactive_trio::{ReactiveEngine, computation::anyvalue_from};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Testing Simultaneous Overlapping Loops: a->b->c->d->a and x->c->d->y->x");
    
    // Create the reactive engine - this automatically includes the hang detector
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create the two overlapping circular dependency chains:
    // Chain 1: a -> b -> c -> d -> a
    // Chain 2: x -> c -> d -> y -> x
    // Note: Both chains share the common path c -> d
    
    create_overlapping_circular_dependencies(engine.clone()).await;
    
    println!("Overlapping circular dependencies created. Waiting for periodic hang detection...");
    
    // Wait for the hang detector to run its monitoring cycle
    // The hang detector runs every 2.5 seconds (half of 5 second timeout)
    // Wait 8 seconds to ensure detection has occurred
    for i in 1..=8 {
        println!("Waiting... {} seconds (hang timeout is 5s, sampling every 2.5s)", i);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    
    // The hang detector runs as a periodic computation and logs its findings automatically
    // Check the console output for the detection results
    
    println!("\nTest completed! Check console output above for hang detection results.");
    Ok(())
}

async fn create_overlapping_circular_dependencies(engine: Arc<ReactiveEngine>) {
    println!("\nCreating overlapping circular dependency chains...");
    println!("Chain 1: prop_a -> prop_b -> prop_c -> prop_d -> prop_a");
    println!("Chain 2: prop_x -> prop_c -> prop_d -> prop_y -> prop_x");
    println!("Note: Both chains share the common path prop_c -> prop_d");
    
    // Create the reactive properties for both chains
    let prop_a = engine.define_property("prop_a", 1i32);
    let prop_b = engine.define_property("prop_b", 2i32);
    let prop_c = engine.define_property("prop_c", 3i32);
    let prop_d = engine.define_property("prop_d", 4i32);
    let prop_x = engine.define_property("prop_x", 5i32);
    let prop_y = engine.define_property("prop_y", 6i32);
    
    // Chain 1: a -> b -> c -> d -> a
    // Computation a reads prop_b (creating a->b dependency)
    let comp_a = {
        let prop_b_ref = prop_b.clone();
        let prop_a_ref = prop_a.clone();
        reactive_trio::computation::Computation::new(
            "comp_a".to_string(),
            move || {
                Box::pin(async move {
                    println!("  comp_a executing, accessing prop_b...");
                    let b_val = prop_b_ref.get_value();
                    let a_val = prop_a_ref.get_value();
                    tokio::time::sleep(Duration::from_millis(10)).await; // Simulate work
                    Ok(anyvalue_from(b_val + a_val))
                })
            },
            Some(anyvalue_from(1i32)),
            true
        )
    };
    
    // Computation b reads prop_c (creating b->c dependency)
    let comp_b = {
        let prop_c_ref = prop_c.clone();
        let prop_b_ref = prop_b.clone();
        reactive_trio::computation::Computation::new(
            "comp_b".to_string(),
            move || {
                Box::pin(async move {
                    println!("  comp_b executing, accessing prop_c...");
                    let c_val = prop_c_ref.get_value();
                    let b_val = prop_b_ref.get_value();
                    tokio::time::sleep(Duration::from_millis(10)).await; // Simulate work
                    Ok(anyvalue_from(c_val + b_val))
                })
            },
            Some(anyvalue_from(2i32)),
            true
        )
    };
    
    // Computation c reads prop_d (creating c->d dependency) - shared by both chains
    let comp_c = {
        let prop_d_ref = prop_d.clone();
        let prop_c_ref = prop_c.clone();
        reactive_trio::computation::Computation::new(
            "comp_c".to_string(),
            move || {
                Box::pin(async move {
                    println!("  comp_c executing, accessing prop_d...");
                    let d_val = prop_d_ref.get_value();
                    let c_val = prop_c_ref.get_value();
                    tokio::time::sleep(Duration::from_millis(10)).await; // Simulate work
                    Ok(anyvalue_from(d_val + c_val))
                })
            },
            Some(anyvalue_from(3i32)),
            true
        )
    };
    
    // Computation d reads prop_a (creating d->a dependency, completing chain 1)
    let comp_d = {
        let prop_a_ref = prop_a.clone();
        let prop_d_ref = prop_d.clone();
        reactive_trio::computation::Computation::new(
            "comp_d".to_string(),
            move || {
                Box::pin(async move {
                    println!("  comp_d executing, accessing prop_a...");
                    let a_val = prop_a_ref.get_value();
                    let d_val = prop_d_ref.get_value();
                    tokio::time::sleep(Duration::from_millis(10)).await; // Simulate work
                    Ok(anyvalue_from(a_val + d_val))
                })
            },
            Some(anyvalue_from(4i32)),
            true
        )
    };
    
    // Chain 2: x -> c -> d -> y -> x
    // Computation x reads prop_c (creating x->c dependency)
    let comp_x = {
        let prop_c_ref = prop_c.clone();
        let prop_x_ref = prop_x.clone();
        reactive_trio::computation::Computation::new(
            "comp_x".to_string(),
            move || {
                Box::pin(async move {
                    println!("  comp_x executing, accessing prop_c...");
                    let c_val = prop_c_ref.get_value();
                    let x_val = prop_x_ref.get_value();
                    tokio::time::sleep(Duration::from_millis(10)).await; // Simulate work
                    Ok(anyvalue_from(c_val + x_val))
                })
            },
            Some(anyvalue_from(5i32)),
            true
        )
    };
    
    // Computation y reads prop_x (creating y->x dependency, completing chain 2)
    let comp_y = {
        let prop_x_ref = prop_x.clone();
        let prop_y_ref = prop_y.clone();
        reactive_trio::computation::Computation::new(
            "comp_y".to_string(),
            move || {
                Box::pin(async move {
                    println!("  comp_y executing, accessing prop_x...");
                    let x_val = prop_x_ref.get_value();
                    let y_val = prop_y_ref.get_value();
                    tokio::time::sleep(Duration::from_millis(10)).await; // Simulate work
                    Ok(anyvalue_from(x_val + y_val))
                })
            },
            Some(anyvalue_from(6i32)),
            true
        )
    };
    
    // Register all computations
    engine.define_computation(Arc::new(comp_a));
    engine.define_computation(Arc::new(comp_b));
    engine.define_computation(Arc::new(comp_c));
    engine.define_computation(Arc::new(comp_d));
    engine.define_computation(Arc::new(comp_x));
    engine.define_computation(Arc::new(comp_y));
    
    println!("  Created overlapping circular dependency chains:");
    println!("  Chain 1 (a->b->c->d->a): comp_a, comp_b, comp_c, comp_d");
    println!("  Chain 2 (x->c->d->y->x): comp_x, comp_c, comp_d, comp_y");
    println!("  Shared nodes: prop_c and prop_d are used by both chains");
    
    // Trigger execution to activate the circular dependencies
    println!("  Triggering computations to activate circular dependencies...");
    
    // Execute a computation to start chain 1
    let _handle1 = engine.schedule_computation(Arc::new(
        reactive_trio::computation::Computation::new(
            "trigger_chain1".to_string(),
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
    
    // Execute a computation to start chain 2
    let _handle2 = engine.schedule_computation(Arc::new(
        reactive_trio::computation::Computation::new(
            "trigger_chain2".to_string(),
            {
                let prop_x_clone = prop_x.clone();
                move || {
                    Box::pin(async move {
                        let _val = prop_x_clone.get_value();
                        Ok(anyvalue_from(0i32))
                    })
                }
            },
            None,
            true
        )
    ));
    
    println!("  Both chains are now active and should be monitored by the hang detector.");
}
