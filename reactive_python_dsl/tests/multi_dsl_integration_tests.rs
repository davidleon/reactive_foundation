use reactive_dsl_traits::{MultiDSLContainer, DSLContainer, DSLRuntime, BridgeRef, DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use std::sync::Arc;
use tokio;

// Import runtimes from other crates
use reactive_javascript_dsl::{JavaScriptRuntime, JavaScriptBridge};
use reactive_lua_dsl::{LuaRuntime, LuaBridge};
use reactive_python_dsl::{PythonRuntime, CommonReactiveProperty, PythonBridge};

#[tokio::test]
async fn test_python_dsl_reactive_integration() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = PythonRuntime::new(engine.clone()).unwrap();
    
    // Test property creation and interaction
    let initial_value = reactive_dsl_traits::DSLValue::Integer(42);
    let property = runtime.define_property("test_prop", initial_value).await.unwrap();
    
    assert_eq!(property.name(), "test_prop");
    assert!(property.is_reactive());
    
    let retrieved_value = property.get_value().await.unwrap();
    if let reactive_dsl_traits::DSLValue::Integer(val) = retrieved_value {
        assert_eq!(val, 42);
    } else {
        panic!("Expected Integer value");
    }
    
    // Test setting a new value
    property.set_value(reactive_dsl_traits::DSLValue::Integer(100)).await.unwrap();
    let updated_value = property.get_value().await.unwrap();
    if let reactive_dsl_traits::DSLValue::Integer(val) = updated_value {
        assert_eq!(val, 100);
    } else {
        panic!("Expected Integer value after update");
    }
    
    // Test executing Python code that interacts with reactive properties
    let result = runtime.execute_code("result = 5 * 6").await.unwrap();
    println!("Python execution result: {:?}", result);
    
    println!("Python DSL reactive integration test passed!");
}

#[tokio::test]
async fn test_javascript_dsl_reactive_integration() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();
    
    // Test property creation and interaction
    let initial_value = reactive_dsl_traits::DSLValue::Float(3.14);
    let property = runtime.define_property("js_test_prop", initial_value).await.unwrap();
    
    assert_eq!(property.name(), "js_test_prop");
    assert!(property.is_reactive());
    
    let retrieved_value = property.get_value().await.unwrap();
    if let reactive_dsl_traits::DSLValue::Float(val) = retrieved_value {
        assert!((val - 3.14).abs() < f64::EPSILON);
    } else {
        panic!("Expected Float value");
    }
    
    // Test executing JavaScript code
    let result = runtime.execute_code("var x = 10; var y = 20; x + y;").await.unwrap();
    println!("JavaScript execution result: {:?}", result);
    
    // Test evaluating JavaScript expression
    let eval_result = runtime.evaluate_expression("3.14 * 2").await.unwrap();
    println!("JavaScript evaluation result: {:?}", eval_result);
    
    println!("JavaScript DSL reactive integration test passed!");
}

#[tokio::test]
async fn test_lua_dsl_reactive_integration() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaRuntime::new(engine.clone()).unwrap();
    
    // Test property creation and interaction
    let initial_value = reactive_dsl_traits::DSLValue::String("hello".to_string());
    let property = runtime.define_property("lua_test_prop", initial_value).await.unwrap();
    
    assert_eq!(property.name(), "lua_test_prop");
    assert!(property.is_reactive());
    
    let retrieved_value = property.get_value().await.unwrap();
    if let reactive_dsl_traits::DSLValue::String(val) = retrieved_value {
        assert_eq!(val, "hello");
    } else {
        panic!("Expected String value");
    }
    
    // Test executing Lua code
    let result = runtime.execute_code("local a = 7; local b = 3; return a * b;").await.unwrap();
    println!("Lua execution result: {:?}", result);
    
    // Test evaluating Lua expression
    let eval_result = runtime.evaluate_expression("12 + 8").await.unwrap();
    println!("Lua evaluation result: {:?}", eval_result);
    
    println!("Lua DSL reactive integration test passed!");
}

#[tokio::test]
async fn test_multi_dsl_container_operations() {
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = MultiDSLContainer::new();
    
    // Initialize container with the reactive engine
    container.initialize(Arc::clone(&engine) as Arc<dyn std::any::Any + Send + Sync>).unwrap();
    
    // Add Python runtime
    let python_runtime = Arc::new(PythonRuntime::new(Arc::clone(&engine)).unwrap()) as DSLRuntimeRef;
    container.add_runtime(Arc::clone(&python_runtime)).unwrap();
    
    // Add JavaScript runtime
    let js_runtime = Arc::new(JavaScriptRuntime::new(Arc::clone(&engine)).unwrap()) as DSLRuntimeRef;
    container.add_runtime(Arc::clone(&js_runtime)).unwrap();
    
    // Add Lua runtime
    let lua_runtime = Arc::new(LuaRuntime::new(Arc::clone(&engine)).unwrap()) as DSLRuntimeRef;
    container.add_runtime(Arc::clone(&lua_runtime)).unwrap();
    
    // Add corresponding bridges
    let python_bridge = Arc::new(reactive_python_dsl::PythonBridge::new(python_runtime, Arc::clone(&engine))) as BridgeRef;
    container.add_bridge("runtime_0", python_bridge).unwrap();  // Python runtime gets name "runtime_0"
    
    let js_bridge = Arc::new(JavaScriptBridge::new(js_runtime, Arc::clone(&engine))) as BridgeRef;
    container.add_bridge("runtime_1", js_bridge).unwrap();  // JavaScript runtime gets name "runtime_1"
    
    let lua_bridge = Arc::new(LuaBridge::new(lua_runtime, Arc::clone(&engine))) as BridgeRef;
    container.add_bridge("runtime_2", lua_bridge).unwrap();  // Lua runtime gets name "runtime_2"
    
    // Verify all runtimes are available (they'll have generic names like runtime_0, runtime_1, runtime_2)
    assert!(container.get_runtime("runtime_0").is_some());
    assert!(container.get_runtime("runtime_1").is_some());
    assert!(container.get_runtime("runtime_2").is_some());
    
    // Get all runtimes
    let runtimes = container.get_all_runtimes();
    assert_eq!(runtimes.len(), 3);
    
    // Test bridge availability
    assert!(container.get_bridge("runtime_0").is_some());
    assert!(container.get_bridge("runtime_1").is_some());
    assert!(container.get_bridge("runtime_2").is_some());
    
    println!("Multi-DSL container operations test passed!");
}

#[tokio::test]
async fn test_cross_dsl_property_interaction() {
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a Python runtime
    let python_runtime = PythonRuntime::new(engine.clone()).unwrap();
    
    // Create a property using the runtime
    let initial_value = reactive_dsl_traits::DSLValue::Integer(10);
    let python_prop = python_runtime.define_property("shared_input", initial_value).await.unwrap();
    
    let value = python_prop.get_value().await.unwrap();
    if let reactive_dsl_traits::DSLValue::Integer(val) = value {
        assert_eq!(val, 10);
    } else {
        panic!("Expected Integer value from shared property");
    }
    
    // Update from Python runtime
    python_prop.set_value(reactive_dsl_traits::DSLValue::Integer(25)).await.unwrap();
    
    // Verify that we can get the property value back
    let retrieved_prop = python_runtime.get_property("shared_input").await.unwrap();
    let updated_value = retrieved_prop.get_value().await.unwrap();
    if let reactive_dsl_traits::DSLValue::Integer(val) = updated_value {
        assert_eq!(val, 25);
    } else {
        panic!("Expected Integer value after update");
    }
    
    println!("Cross-DSL property interaction test passed!");
}

#[tokio::test]
async fn test_reactive_computation_execution() {
    let engine = Arc::new(ReactiveEngine::new());
    let python_runtime = PythonRuntime::new(engine.clone()).unwrap();
    
    // Define a computation in Python DSL
    let dependencies = vec!["input_a".to_string(), "input_b".to_string()];
    let computation = python_runtime
        .define_computation("add_comp", "lambda a, b: a + b", dependencies)
        .await
        .unwrap();
    
    assert_eq!(computation.name(), "add_comp");
    assert!(computation.is_reactive());
    assert_eq!(computation.dependencies().len(), 2);
    
    // Execute the computation
    let result = computation.execute().await.unwrap();
    println!("Computation execution result: {:?}", result);
    
    println!("Reactive computation execution test passed!");
}

#[tokio::test]
async fn test_complex_multi_dsl_workflow() {
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = MultiDSLContainer::new();
    
    // Initialize container
    container.initialize(Arc::clone(&engine) as Arc<dyn std::any::Any + Send + Sync>).unwrap();
    
    // Add Python runtime
    let python_runtime = Arc::new(PythonRuntime::new(Arc::clone(&engine)).unwrap()) as DSLRuntimeRef;
    container.add_runtime(Arc::clone(&python_runtime)).unwrap();
    
    // Add JavaScript runtime
    let js_runtime = Arc::new(JavaScriptRuntime::new(Arc::clone(&engine)).unwrap()) as DSLRuntimeRef;
    container.add_runtime(Arc::clone(&js_runtime)).unwrap();
    
    // Add Lua runtime
    let lua_runtime = Arc::new(LuaRuntime::new(Arc::clone(&engine)).unwrap()) as DSLRuntimeRef;
    container.add_runtime(Arc::clone(&lua_runtime)).unwrap();
    
    // Add corresponding bridges
    let python_bridge = Arc::new(PythonBridge::new(python_runtime, Arc::clone(&engine))) as BridgeRef;
    container.add_bridge("runtime_0", python_bridge).unwrap();  // Python runtime gets name "runtime_0"
    
    let js_bridge = Arc::new(JavaScriptBridge::new(js_runtime, Arc::clone(&engine))) as BridgeRef;
    container.add_bridge("runtime_1", js_bridge).unwrap();  // JavaScript runtime gets name "runtime_1"
    
    let lua_bridge = Arc::new(LuaBridge::new(lua_runtime, Arc::clone(&engine))) as BridgeRef;
    container.add_bridge("runtime_2", lua_bridge).unwrap();  // Lua runtime gets name "runtime_2"
    
    // Execute Python code to create a property
    let python_result = container.execute_in_runtime("runtime_0", 
        "test_value = 42\ntest_value"
    ).await.unwrap();
    println!("Python result: {:?}", python_result);
    
    // Execute JavaScript code
    let js_result = container.execute_in_runtime("runtime_1",
        "let jsValue = 3.14; jsValue * 2;"
    ).await.unwrap();
    println!("JavaScript result: {:?}", js_result);
    
    // Execute Lua code
    let lua_result = container.execute_in_runtime("runtime_2",
        "local luaValue = 'hello'; return luaValue .. ' world'"
    ).await.unwrap();
    println!("Lua result: {:?}", lua_result);
    
    // Verify all runtimes are still functional
    assert!(container.get_runtime("runtime_0").is_some());
    assert!(container.get_runtime("runtime_1").is_some());
    assert!(container.get_runtime("runtime_2").is_some());
    
    println!("Complex multi-DSL workflow test passed!");
}

#[tokio::test]
async fn test_dsl_value_conversions() {
    // Test conversion functions directly
    let common_prop = CommonReactiveProperty::new(
        "test_conv".to_string(),
        Arc::new(ReactiveEngine::new())
    );
    
    // Test integer conversion
    let int_value = reactive_dsl_traits::DSLValue::Integer(123);
    let json = common_prop.dsl_value_to_json(int_value).unwrap();
    let back_to_dsl = common_prop.json_to_dsl_value(json).unwrap();
    
    if let reactive_dsl_traits::DSLValue::Integer(val) = back_to_dsl {
        assert_eq!(val, 123);
    } else {
        panic!("Integer conversion failed");
    }
    
    // Test string conversion
    let string_value = reactive_dsl_traits::DSLValue::String("test".to_string());
    let json = common_prop.dsl_value_to_json(string_value).unwrap();
    let back_to_dsl = common_prop.json_to_dsl_value(json).unwrap();
    
    if let reactive_dsl_traits::DSLValue::String(val) = back_to_dsl {
        assert_eq!(val, "test");
    } else {
        panic!("String conversion failed");
    }
    
    // Test float conversion
    let float_value = reactive_dsl_traits::DSLValue::Float(3.14159);
    let json = common_prop.dsl_value_to_json(float_value).unwrap();
    let back_to_dsl = common_prop.json_to_dsl_value(json).unwrap();
    
    if let reactive_dsl_traits::DSLValue::Float(val) = back_to_dsl {
        assert!((val - 3.14159).abs() < f64::EPSILON);
    } else {
        panic!("Float conversion failed");
    }
    
    println!("DSL value conversions test passed!");
}

#[tokio::test]
async fn test_container_shutdown() {
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = MultiDSLContainer::new();
    
    // Initialize container
    container.initialize(Arc::clone(&engine) as Arc<dyn std::any::Any + Send + Sync>).unwrap();
    
    // Add some runtimes to test shutdown
    let python_runtime = Arc::new(PythonRuntime::new(Arc::clone(&engine)).unwrap()) as DSLRuntimeRef;
    container.add_runtime(python_runtime).unwrap();
    
    let js_runtime = Arc::new(JavaScriptRuntime::new(Arc::clone(&engine)).unwrap()) as DSLRuntimeRef;
    container.add_runtime(js_runtime).unwrap();
    
    // Verify runtimes exist before shutdown
    assert!(!container.get_all_runtimes().is_empty());
    
    // Shutdown the container
    container.shutdown().await.unwrap();
    
    // Verify runtimes are cleared after shutdown
    assert!(container.get_all_runtimes().is_empty());
    
    println!("Container shutdown test passed!");
}

#[tokio::test]
async fn test_dsl_error_handling() {
    let engine = Arc::new(ReactiveEngine::new());
    let python_runtime = reactive_python_dsl::PythonRuntime::new(engine.clone()).unwrap();
    
    // Try to access a non-existent property
    match python_runtime.get_property("non_existent_prop").await {
        Ok(_) => panic!("Should have failed to get non-existent property"),
        Err(e) => {
            assert!(e.to_string().contains("not found") || e.to_string().contains("Property"));
            println!("Python error handling test passed: {}", e);
        }
    }
    
    // Test JavaScript error handling
    let js_runtime = JavaScriptRuntime::new(engine.clone()).unwrap();
    match js_runtime.execute_code("var x = ;").await {
        Ok(_) => panic!("Should have failed to execute invalid JavaScript code"),
        Err(e) => {
            println!("JavaScript error handling test passed: {}", e);
        }
    }
    
    // Test Lua error handling
    let lua_runtime = LuaRuntime::new(engine.clone()).unwrap();
    match lua_runtime.execute_code("local x = invalid_function()").await {
        Ok(_) => panic!("Should have failed to execute invalid Lua code"),
        Err(e) => {
            println!("Lua error handling test passed: {}", e);
        }
    }
    
    println!("DSL error handling test passed!");
}
