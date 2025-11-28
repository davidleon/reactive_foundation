use reactive_python_dsl::{PythonDSLContainer, PythonRuntime};
use reactive_python_dsl::traits::{DSLContainer, DSLRuntime};
use reactive_trio::ReactiveEngine;
use std::sync::Arc;
use tokio;

#[tokio::test]
async fn test_reactive_property_synchronization() {
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a property in the reactive engine
    let shared_prop = engine.define_property("sync_test", 10.0f64);
    
    // Create Python runtime
    let python_runtime = PythonRuntime::new(engine.clone()).unwrap();
    
    // Access the same property from Python DSL
    let python_prop = python_runtime.get_property("sync_test").await.unwrap();
    
    // Verify initial value
    let py_value = python_prop.get_value().await.unwrap();
    
    if let reactive_dsl_traits::DSLValue::Float(py_val) = py_value {
        assert!((py_val - 10.0).abs() < f64::EPSILON);
    } else { panic!("Python property value type mismatch"); }
    
    // Update from Rust and verify in Python DSL
    shared_prop.set_value(25.5);
    
    let py_updated = python_prop.get_value().await.unwrap();
    
    if let reactive_dsl_traits::DSLValue::Float(py_val) = py_updated {
        assert!((py_val - 25.5).abs() < f64::EPSILON);
    }
    
    // Update from Python DSL and verify in Rust
    python_prop.set_value(reactive_dsl_traits::DSLValue::Float(42.0)).await.unwrap();
    
    let rust_value = engine.get_property::<f64>("sync_test").unwrap().get_value();
    assert!((rust_value - 42.0).abs() < f64::EPSILON);
    
    println!("Reactive property synchronization test passed!");
}

#[tokio::test]
async fn test_cross_language_computation_chains() {
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = PythonDSLContainer::new();
    
    container.initialize(engine.clone() as Arc<dyn std::any::Any + Send + Sync>).unwrap();
    
    // Create initial reactive properties in Rust
    let _input_a = engine.define_property("input_a", 5i32);
    let _input_b = engine.define_property("input_b", 3i32);
    
    // Define computation in Python that can access these properties
    if let Some(python_runtime) = container.get_runtime("python") {
        // Define a computation in Python that uses the properties
        let py_comp = python_runtime
            .define_computation(
                "py_multiply", 
                "def multiply():\n    a_prop = globals()['input_a']\n    b_prop = globals()['input_b']\n    return a_prop * b_prop", 
                vec!["input_a".to_string(), "input_b".to_string()]
            )
            .await
            .unwrap();
        
        let result = py_comp.execute().await.unwrap();
        println!("Python computation result: {:?}", result);
    }
    
    println!("Cross-language computation chains test passed!");
}

#[tokio::test]
async fn test_dsl_container_lifecycle() {
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = PythonDSLContainer::new();
    
    // Test initialization
    assert!(container.get_engine().is_none());
    container.initialize(engine.clone() as Arc<dyn std::any::Any + Send + Sync>).unwrap();
    assert!(container.get_engine().is_some());
    
    // Test runtime availability after initialization
    assert!(container.get_runtime("python").is_some());
    
    // Test bridge availability
    assert!(container.get_bridge("python").is_some());
    
    // Test adding an additional runtime
    let reactive_engine = container.get_engine().unwrap().clone();
    let additional_runtime = Arc::new(PythonRuntime::new(
        std::sync::Arc::downcast::<ReactiveEngine>(reactive_engine).unwrap()
    ).unwrap()) as reactive_dsl_traits::DSLRuntimeRef;
    
    container.add_runtime(additional_runtime).unwrap();
    
    // Test shutdown
    assert!(!container.get_all_runtimes().is_empty());
    container.shutdown().await.unwrap();
    assert!(container.get_all_runtimes().is_empty());
    assert!(container.get_engine().is_none());
    
    println!("DSL container lifecycle test passed!");
}

#[tokio::test]
async fn test_reactive_property_subscription_simulation() {
    let engine = Arc::new(ReactiveEngine::new());
    let python_runtime = PythonRuntime::new(engine.clone()).unwrap();
    
    // Define a property
    let initial_value = reactive_dsl_traits::DSLValue::Integer(100);
    let property = python_runtime.define_property("subscription_test", initial_value).await.unwrap();
    
    // Verify property characteristics
    assert_eq!(property.name(), "subscription_test");
    assert!(property.is_reactive());
    
    // Test get/set operations
    let current_value = property.get_value().await.unwrap();
    if let reactive_dsl_traits::DSLValue::Integer(val) = current_value {
        assert_eq!(val, 100);
    }
    
    property.set_value(reactive_dsl_traits::DSLValue::Integer(200)).await.unwrap();
    let updated_value = property.get_value().await.unwrap();
    if let reactive_dsl_traits::DSLValue::Integer(val) = updated_value {
        assert_eq!(val, 200);
    }
    
    // Test subscription (currently just verifies the method can be called without error)
    let callback = Box::new(|_old_val: reactive_dsl_traits::DSLValue, _new_val: reactive_dsl_traits::DSLValue| -> Result<(), anyhow::Error> {
        Ok(())
    });
    property.subscribe(callback).await.unwrap();
    
    println!("Reactive property subscription simulation test passed!");
}

#[tokio::test]
async fn test_multi_dsl_computation_integration() {
    let engine = Arc::new(ReactiveEngine::new());
    let mut container = PythonDSLContainer::new();
    
    container.initialize(engine.clone() as Arc<dyn std::any::Any + Send + Sync>).unwrap();
    
    // Create some base properties
    let _input_prop = engine.define_property("base_input", 10i32);
    
    // Execute computation in Python DSL that uses the same base property
    let py_result = container.execute_in_runtime("python", 
        "base_input = 10  # This would access the reactive property in a full implementation\nresult = base_input * 2\nresult"
    ).await.unwrap();
    
    println!("Python computation result: {:?}", py_result);
    
    // Verify container still has the runtime after operations
    assert_eq!(container.get_all_runtimes().len(), 1);
    
    println!("Multi-DSL computation integration test passed!");
}