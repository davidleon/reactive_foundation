use std::sync::Arc;
use reactive_lua_dsl::LuaRuntime;
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::{DSLValue, DSLRuntime as DSLRuntimeTrait};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Testing Lua DSL improvements...");
    
    // Create engine and runtime
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaRuntime::new(engine.clone())?;
    
    // Test basic functionality
    println!("1. Testing basic Lua execution...");
    let result = runtime.execute_code("return 2 + 3").await?;
    println!("   Result: {:?}", result);
    
    // Test infrastructure persistence
    println!("2. Testing infrastructure persistence...");
    runtime.load_pure_lua_reactive_infrastructure().await?;
    
    let result = runtime.execute_code(r#"
        -- Use reactive infrastructure
        counter = reactive(5)
        doubled = computed(function() return counter:value() * 2 end)
        return doubled:value()
    "#).await?;
    
    println!("   Reactive infrastructure result: {:?}", result);
    
    // Test parallel execution through Rust engine
    println!("3. Testing parallel execution through Rust engine...");
    let lua_computation = runtime.execute_lua_as_rust_computation(
        "test_parallel_lua".to_string(),
        "return 42".to_string(),
        vec![],  // No dependencies for this test
        true,
    ).await?;
    
    println!("   Created parallel Lua computation: {}", lua_computation.name());
    
    // Test property definition and access
    println!("4. Testing reactive property operations...");
    let initial_value = DSLValue::Integer(100);
    let property = runtime.define_reactive_property("test_prop", initial_value).await?;
    println!("   Defined property: {}", property.name());
    
    let value = property.get_value().await?;
    println!("   Property value: {:?}", value);
    
    println!("All tests completed successfully!");
    Ok(())
}