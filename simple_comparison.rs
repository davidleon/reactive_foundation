use dynamic_reactive::{DynamicValue, ReactiveStore, rget, rset, rhas, r};

fn main() {
    println!("=== COMPARISON: Old API vs New API for Reactive Workflows ===\n");
    
    // NEW API with dynamic_reactive crate - Clean, concise, type-safe
    {
        println!("NEW API (dynamic_reactive crate):");
        
        // Create reactive store
        let store = ReactiveStore::new();
        
        // Simple property creation with type safety using macros
        rset!(store, "user_id", DynamicValue::int32(1));
        rset!(store, "data_source", DynamicValue::string("remote".to_string()));
        rset!(store, "is_active", DynamicValue::bool(true));
        
        // Get values with automatic type conversion using macros
        let user_id: i32 = rget!(store, "user_id").unwrap();
        let source: String = rget!(store, "data_source").unwrap();
        let active: bool = rget!(store, "is_active").unwrap();
        
        println!("  Retrieved values - user_id: {}, source: {}, active: {}", user_id, source, active);
        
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
        
        // Check if property exists using macro
        if rhas!(store, "user") {
            println!("  User exists in store");
        }
        
        // Update with simple syntax using macro
        rset!(store, "data_source", DynamicValue::string("local".to_string()));
        
        println!("  New API operations completed successfully!");
    }
    
    println!("\n=== WHY THE OLD API WAS TROUBLESOME ===");
    println!("The old reactive_trio API required:");
    println!("- Manual dependency management between reactive properties");
    println!("- Complex generic type definitions and trait bounds");
    println!("- Explicit promise chains and computation setup");
    println!("- Type erasure with manual downcasting");
    println!("- Extensive boilerplate for simple operations");
    println!("- Complex error handling for type conversions");
    println!("- Manual reactive chain setup for property dependencies");
    println!("- Complex memory management with Arc<RwLock<>> patterns");
    
    println!("\nThe new API with macros provides:");
    println!("- Simple rget!/rset!/r!/rhas! macros for property access");
    println!("- Type safety without complex generics");
    println!("- Automatic type conversion with error handling");
    println!("- Easy nested data structure manipulation");
    println!("- No complex dependency chain setup required");
    println!("- Much cleaner and more readable code");
}
