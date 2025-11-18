use dynamic_reactive::{DynamicValue, ReactiveStore, rget, rset, rhas};

fn demonstrate_new_api_advantages() {
    println!("=== Demonstrating New API Advantages ===\n");
    
    // Create reactive store
    let store = ReactiveStore::new();
    
    // Simple property creation with type safety using macros
    rset!(store, "user_id", DynamicValue::int32(1));
    rset!(store, "data_source", DynamicValue::string("remote".to_string()));
    rset!(store, "is_active", DynamicValue::bool(true));
    
    println!("1. Simple property creation with type safety:");
    println!("   rset!(store, \"user_id\", DynamicValue::int32(1));");
    
    // Get values with automatic type conversion using macros
    let user_id: i32 = rget!(store, "user_id").unwrap();
    let source: String = rget!(store, "data_source").unwrap();
    let active: bool = rget!(store, "is_active").unwrap();
    
    println!("\n2. Type-safe retrieval with automatic conversion:");
    println!("   let user_id: i32 = rget!(store, \"user_id\").unwrap();  // Value: {}", user_id);
    
    // Check if property exists using macro
    if rhas!(store, "user_id") {
        println!("\n3. Simple existence checking:");
        println!("   rhas!(store, \"user_id\") returned true");
    }
    
    // Update with simple syntax using macro
    rset!(store, "data_source", DynamicValue::string("local".to_string()));
    println!("\n4. Simple updates:");
    println!("   rset!(store, \"data_source\", DynamicValue::string(\"local\".to_string()));");
    
    // Complex nested data structures are easy
    use std::collections::HashMap;
    let mut user_data = HashMap::new();
    user_data.insert("id".to_string(), DynamicValue::int32(user_id));
    user_data.insert("name".to_string(), DynamicValue::string("Alice".to_string()));
    user_data.insert("active".to_string(), DynamicValue::bool(active));
    
    rset!(store, "user", DynamicValue::map(user_data));
    
    println!("\n5. Easy nested data structures:");
    println!("   Complex HashMap structures handled easily with DynamicValue::map()");
    
    println!("\n=== Why Old API was Troublesome ===");
    println!("- Required manual dependency management between reactive properties");
    println!("- Complex generic type definitions and trait bounds");
    println!("- Explicit promise chains and computation setup");
    println!("- Type erasure with manual downcasting");
    println!("- Extensive boilerplate for simple operations");
    println!("- Complex error handling for type conversions");
    println!("- Manual reactive chain setup for property dependencies");
    println!("- Complex memory management with Arc<RwLock<>> patterns");
    
    println!("\n=== New API Benefits ===");
    println!("- Simple rget!/rset!/rhas! macros for property access");
    println!("- Type safety without complex generics");
    println!("- Automatic type conversion with error handling");
    println!("- Easy nested data structure manipulation");
    println!("- No complex dependency chain setup required");
    println!("- Much cleaner and more readable code");
}

fn main() {
    demonstrate_new_api_advantages();
}