use dynamic_reactive::{DynamicValue, ReactiveStore, rget, rset, rhas, r};
use reactive_trio::{ReactiveEngine, ReactiveEngineRStore};

#[tokio::test]
async fn compare_old_vs_new_api_for_complex_workflow() {
    println!("\n=== COMPARISON: Old API vs New API for Complex Reactive Workflows ===\n");
    
    // NEW API with dynamic_reactive crate - Clean, concise, type-safe
    {
        println!("NEW API (dynamic_reactive crate):");
        
        // Create reactive store
        let store = ReactiveStore::new();
        
        // Simple property creation with type safety
        rset!(store, "user_id", DynamicValue::int32(1));
        rset!(store, "data_source", DynamicValue::string("remote".to_string()));
        rset!(store, "is_active", DynamicValue::bool(true));
        
        // Get values with automatic type conversion
        let user_id: i32 = rget!(store, "user_id").unwrap();
        let source: String = rget!(store, "data_source").unwrap();
        let active: bool = rget!(store, "is_active").unwrap();
        
        // Simple conditional logic
        let processed_data = if source == "remote" {
            DynamicValue::string(format!("API_DATA_FOR_USER_{}", user_id))
        } else {
            DynamicValue::string(format!("LOCAL_DATA_FOR_USER_{}", user_id))
        };
        
        rset!(store, "processed_data", processed_data);
        
        // Complex nested data structures are easy
        use std::collections::HashMap;
        let mut user_data = HashMap::new();
        user_data.insert("id".to_string(), DynamicValue::int32(user_id));
        user_data.insert("name".to_string(), DynamicValue::string("Alice".to_string()));
        user_data.insert("active".to_string(), DynamicValue::bool(active));
        
        rset!(store, "user", DynamicValue::map(user_data));
        
        // Check if property exists
        if rhas!(store, "user") {
            println!("  User exists: {:?}", rget!(store, "user").unwrap());
        }
        
        // Update with simple syntax
        rset!(store, "data_source", DynamicValue::string("local".to_string()));
        
        println!("  New API workflow completed successfully!");
    }
    
    // OLD API with reactive_trio - Complex, verbose, error-prone
    {
        println!("\nOLD API (reactive_trio):");
        
        let engine = ReactiveEngine::new_arc();
        
        // Need to create reactive properties with explicit typing
        let user_id_prop = engine.r().user_id(1i32);
        let data_source_prop = engine.r().data_source("remote".to_string());
        let is_active_prop = engine.r().is_active(true);
        
        // Get values - requires explicit downcasting
        let user_id = user_id_prop.get_value();  // This is fine for typed properties
        let source = data_source_prop.get_value();
        let active = is_active_prop.get_value();
        
        // Create computations with complex setup
        let processed_data_prop = {
            let engine_clone = engine.clone();
            let source_clone = data_source_prop.clone();
            let user_id_clone = user_id_prop.clone();
            
            // Need to create computations that depend on other properties
            // This requires setting up dependency chains manually
            let computation = reactive_trio::Computation::new(
                "process_data".to_string(),
                move || {
                    Box::pin(async move {
                        // Complex setup just to read values and do conditional logic
                        let current_source = source_clone.get_value();
                        let current_user_id = user_id_clone.get_value();
                        let result = if current_source == "remote" {
                            format!("API_DATA_FOR_USER_{}", current_user_id)
                        } else {
                            format!("LOCAL_DATA_FOR_USER_{}", current_user_id)
                        };
                        Ok(reactive_trio::computation::anyvalue_from(result))
                    })
                },
                None::<reactive_trio::computation::AnyValue>,
                true
            );
            
            // Need to create a promise and set up the reactive chain
            let promise = reactive_trio::Promise::new(computation.into(), engine_clone);
            // More complex setup required...
            
            // This is getting very complex for a simple operation!
            // The old API requires manual dependency management, type erasure,
            // complex promise chains, and explicit reactive computation setup
            todo!("Old API would require extensive setup for simple reactive operations")
        };
        
        println!("  Old API would require complex setup with manual dependency management,");
        println!("  explicit type erasure, complex promise chains, and reactive computation setup.");
    }
    
    println!("\n=== CONCLUSION ===");
    println!("The dynamic_reactive crate with its macros provides:");
    println!("- Much simpler property access with rget!/rset!/r! macros");
    println!("- Type safety without complex generic bounds");
    println!("- Automatic type conversion with error handling");
    println!("- Easy nested data structure manipulation");
    println!("- No complex dependency chain setup required");
    println!("- Cleaner, more readable code");
    println!("The old API requires extensive boilerplate for simple reactive operations.");
}