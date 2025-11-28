use std::sync::Arc;
use reactive_trio::ReactiveEngine;
use reactive_python_dsl::PythonRuntime;
use reactive_lua_dsl::LuaRuntime;
use reactive_javascript_dsl::JavaScriptRuntime;
use cross_dsl_bindings::DSLFunctionRegistry;

#[tokio::test]
async fn test_function_registry_integration() {
    let engine = Arc::new(ReactiveEngine::new());
    
    // Test Python runtime
    let python_runtime = PythonRuntime::new(engine.clone()).unwrap();
    let python_functions = python_runtime.function_registry.list_functions();
    assert!(python_functions.contains(&"uuid4".to_string()));
    assert!(python_functions.contains(&"time_now".to_string()));
    assert!(python_functions.contains(&"random".to_string()));
    println!("Python runtime has {} cross-DSL functions", python_functions.len());
    
    // Test Lua runtime
    let lua_runtime = LuaRuntime::new(engine.clone()).unwrap();
    let lua_functions = lua_runtime.function_registry.list_functions();
    assert!(lua_functions.contains(&"uuid4".to_string()));
    assert!(lua_functions.contains(&"time_now".to_string()));
    assert!(lua_functions.contains(&"random".to_string()));
    println!("Lua runtime has {} cross-DSL functions", lua_functions.len());
    
    // Test JavaScript runtime
    let js_runtime = JavaScriptRuntime::new(engine).unwrap();
    let js_functions = js_runtime.function_registry.list_functions();
    assert!(js_functions.contains(&"uuid4".to_string()));
    assert!(js_functions.contains(&"time_now".to_string()));
    assert!(js_functions.contains(&"random".to_string()));
    println!("JavaScript runtime has {} cross-DSL functions", js_functions.len());
    
    // Verify all runtimes have the same functions
    assert_eq!(python_functions.len(), lua_functions.len());
    assert_eq!(lua_functions.len(), js_functions.len());
    
    println!("All DSL runtimes have the same cross-DSL functions available: OK");
}

#[tokio::test]
async fn test_registry_direct_access() {
    let registry = DSLFunctionRegistry::new();
    
    // Test each function directly
    let uuid4_func = registry.get_function("uuid4").unwrap();
    assert_eq!(uuid4_func.name(), "uuid4");
    
    let time_func = registry.get_function("time_now").unwrap();
    assert_eq!(time_func.name(), "time_now");
    
    let random_func = registry.get_function("random").unwrap();
    assert_eq!(random_func.name(), "random");
    
    println!("Direct access to functions in registry works: OK");
}