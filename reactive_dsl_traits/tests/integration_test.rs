use reactive_dsl_traits::{MultiDSLContainer, DSLContainer, DSLValue};
use std::sync::Arc;
use tokio;
use anyhow;

#[tokio::test]
async fn test_multi_dsl_integration() {
    // Create a multi-DSL container using the base traits implementation
    let mut container = MultiDSLContainer::new();
    
    // Initialize the container with a mock engine
    let mock_engine = Arc::new(PlaceholderEngine) as Arc<dyn std::any::Any + Send + Sync>;
    container.initialize(mock_engine).unwrap();
    
    // Add a mock runtime to test the container functionality
    struct MockRuntime;
    
    #[async_trait::async_trait]
    impl reactive_dsl_traits::DSLRuntime for MockRuntime {
        async fn execute_code(&self, _code: &str) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
            Ok(reactive_dsl_traits::DSLValue::String("mock_result".to_string()))
        }
    
        async fn define_property(&self, _name: &str, _initial_value: reactive_dsl_traits::DSLValue) -> Result<reactive_dsl_traits::DSLPropertyRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn get_property(&self, _name: &str) -> Result<reactive_dsl_traits::DSLPropertyRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn define_computation(&self, _name: &str, _code: &str, _dependencies: Vec<String>) -> Result<reactive_dsl_traits::DSLComputationRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn get_computation(&self, _name: &str) -> Result<reactive_dsl_traits::DSLComputationRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn on_property_change(&self, _property_name: &str, _callback: Box<dyn Fn(reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn evaluate_expression(&self, _expression: &str) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
            Ok(reactive_dsl_traits::DSLValue::Integer(123))
        }
    
        async fn get_all_properties(&self) -> Result<std::collections::HashMap<String, reactive_dsl_traits::DSLPropertyRef>, anyhow::Error> {
            Ok(std::collections::HashMap::new())
        }
    
        async fn get_all_computations(&self) -> Result<std::collections::HashMap<String, reactive_dsl_traits::DSLComputationRef>, anyhow::Error> {
            Ok(std::collections::HashMap::new())
        }
    
        async fn mark_computation_dirty(&self, _computation_name: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn is_computation_dirty(&self, _computation_name: &str) -> bool {
            false
        }
    
        async fn get_computation_result(&self, _computation_name: &str) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn get_computation_exception(&self, _computation_name: &str) -> Result<Option<String>, anyhow::Error> {
            Ok(None)
        }
    
        async fn swap_dependencies(&self, _old_property: &str, _new_property: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn bind_input_stream(&self, _property_name: &str, _data_source: Box<dyn reactive_dsl_traits::DataSource>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn rebind_computation(&self, _computation_name: &str, _new_dependencies: &[String]) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn get_property_dependents(&self, _property_name: &str) -> Result<Vec<String>, anyhow::Error> {
            Ok(vec![])
        }
    
        async fn get_computation_dependencies(&self, _computation_name: &str) -> Result<Vec<String>, anyhow::Error> {
            Ok(vec![])
        }
    
        async fn cancel_computation(&self, _computation_name: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn set_hang_timeout(&self, _computation_name: &str, _timeout: std::time::Duration) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn check_hang(&self, _computation_name: &str) -> Result<bool, anyhow::Error> {
            Ok(false)
        }
    
        async fn get_execution_stats(&self, _computation_name: &str) -> Result<reactive_dsl_traits::ExecutionStats, anyhow::Error> {
            Ok(reactive_dsl_traits::ExecutionStats {
                execution_count: 0,
                last_execution_time: None,
                average_execution_time: None,
                last_error: None,
                consecutive_error_count: 0,
            })
        }
    }
    
    struct MockBridge;
    
    impl reactive_dsl_traits::ReactiveBridge for MockBridge {
        fn get_dsl_runtime(&self) -> reactive_dsl_traits::DSLRuntimeRef {
            Arc::new(MockRuntime) as reactive_dsl_traits::DSLRuntimeRef
        }
    
        fn get_reactive_engine(&self) -> Arc<dyn std::any::Any + Send + Sync> {
            Arc::new(PlaceholderEngine) as Arc<dyn std::any::Any + Send + Sync>
        }
    
        fn register_property_mapping(&self, _rust_name: &str, _dsl_name: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn register_computation_mapping(&self, _rust_name: &str, _dsl_name: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn sync_rust_to_dsl(&self, _property_name: &str, _value: reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn sync_dsl_to_rust(&self, _property_name: &str, _value: reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn execute_dsl_computation(&self, _computation_name: &str) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
            Ok(reactive_dsl_traits::DSLValue::String("mock_computation".to_string()))
        }
    
        fn define_dsl_property(&self, _name: &str, _initial_value: reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn define_dsl_computation(&self, _name: &str, _code: &str, _dependencies: Vec<String>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    }
    
    // Add the mock runtime to the container using the trait method
    let mock_runtime = Arc::new(MockRuntime) as reactive_dsl_traits::DSLRuntimeRef;
    container.add_runtime(mock_runtime).unwrap();
    
    // Verify the runtime was added
    let all_runtimes = container.get_all_runtimes();
    assert_eq!(all_runtimes.len(), 1);
    
    // Add a bridge separately 
    let mock_bridge = Arc::new(MockBridge) as reactive_dsl_traits::BridgeRef;
    container.add_bridge("runtime_0", mock_bridge).unwrap();
    
    // Test executing in the runtime (the runtime is named "runtime_0" from add_runtime)
    let result = container.execute_in_runtime("runtime_0", "test code").await.unwrap();
    if let DSLValue::String(s) = result {
        assert_eq!(s, "mock_result");
    } else {
        panic!("Expected string result");
    }
    
    // Test getting the bridge
    assert!(container.get_bridge("runtime_0").is_some());
    
    // Test shutdown
    container.shutdown().await.unwrap();
    assert!(container.get_all_runtimes().is_empty());
    
    println!("Multi-DSL integration test passed!");
}

#[tokio::test]
async fn test_multi_dsl_container_operations() {
    let mut container = MultiDSLContainer::new();
    
    // Initialize the container with a mock engine
    let mock_engine = Arc::new(PlaceholderEngine) as Arc<dyn std::any::Any + Send + Sync>;
    container.initialize(mock_engine).unwrap();
    
    // Test basic operations
    assert!(container.get_all_runtimes().is_empty());
    
    // Add some mock runtimes to test operations
    struct TestRuntime {
        name: String,
    }
    
    #[async_trait::async_trait]
    impl reactive_dsl_traits::DSLRuntime for TestRuntime {
        async fn execute_code(&self, code: &str) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
            Ok(reactive_dsl_traits::DSLValue::String(format!("executed_{}_{}", self.name, code)))
        }
    
        async fn define_property(&self, _name: &str, _initial_value: reactive_dsl_traits::DSLValue) -> Result<reactive_dsl_traits::DSLPropertyRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in test"))
        }
    
        async fn get_property(&self, _name: &str) -> Result<reactive_dsl_traits::DSLPropertyRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in test"))
        }
    
        async fn define_computation(&self, _name: &str, _code: &str, _dependencies: Vec<String>) -> Result<reactive_dsl_traits::DSLComputationRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in test"))
        }
    
        async fn get_computation(&self, _name: &str) -> Result<reactive_dsl_traits::DSLComputationRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in test"))
        }
    
        async fn on_property_change(&self, _property_name: &str, _callback: Box<dyn Fn(reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn evaluate_expression(&self, _expression: &str) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
            Ok(reactive_dsl_traits::DSLValue::Integer(42))
        }
    
        async fn get_all_properties(&self) -> Result<std::collections::HashMap<String, reactive_dsl_traits::DSLPropertyRef>, anyhow::Error> {
            Ok(std::collections::HashMap::new())
        }
    
        async fn get_all_computations(&self) -> Result<std::collections::HashMap<String, reactive_dsl_traits::DSLComputationRef>, anyhow::Error> {
            Ok(std::collections::HashMap::new())
        }
    
        async fn mark_computation_dirty(&self, _computation_name: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn is_computation_dirty(&self, _computation_name: &str) -> bool {
            false
        }
    
        async fn get_computation_result(&self, _computation_name: &str) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in test"))
        }
    
        async fn get_computation_exception(&self, _computation_name: &str) -> Result<Option<String>, anyhow::Error> {
            Ok(None)
        }
    
        async fn swap_dependencies(&self, _old_property: &str, _new_property: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn bind_input_stream(&self, _property_name: &str, _data_source: Box<dyn reactive_dsl_traits::DataSource>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn rebind_computation(&self, _computation_name: &str, _new_dependencies: &[String]) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn get_property_dependents(&self, _property_name: &str) -> Result<Vec<String>, anyhow::Error> {
            Ok(vec![])
        }
    
        async fn get_computation_dependencies(&self, _computation_name: &str) -> Result<Vec<String>, anyhow::Error> {
            Ok(vec![])
        }
    
        async fn cancel_computation(&self, _computation_name: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn set_hang_timeout(&self, _computation_name: &str, _timeout: std::time::Duration) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn check_hang(&self, _computation_name: &str) -> Result<bool, anyhow::Error> {
            Ok(false)
        }
    
        async fn get_execution_stats(&self, _computation_name: &str) -> Result<reactive_dsl_traits::ExecutionStats, anyhow::Error> {
            Ok(reactive_dsl_traits::ExecutionStats {
                execution_count: 0,
                last_execution_time: None,
                average_execution_time: None,
                last_error: None,
                consecutive_error_count: 0,
            })
        }
    }
    
    struct TestBridge;
    
    impl reactive_dsl_traits::ReactiveBridge for TestBridge {
        fn get_dsl_runtime(&self) -> reactive_dsl_traits::DSLRuntimeRef {
            Arc::new(TestRuntime { name: "test".to_string() }) as reactive_dsl_traits::DSLRuntimeRef
        }
    
        fn get_reactive_engine(&self) -> Arc<dyn std::any::Any + Send + Sync> {
            Arc::new(PlaceholderEngine) as Arc<dyn std::any::Any + Send + Sync>
        }
    
        fn register_property_mapping(&self, _rust_name: &str, _dsl_name: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn register_computation_mapping(&self, _rust_name: &str, _dsl_name: &str) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn sync_rust_to_dsl(&self, _property_name: &str, _value: reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn sync_dsl_to_rust(&self, _property_name: &str, _value: reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn execute_dsl_computation(&self, _computation_name: &str) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
            Ok(reactive_dsl_traits::DSLValue::String("test_computation".to_string()))
        }
    
        fn define_dsl_property(&self, _name: &str, _initial_value: reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        fn define_dsl_computation(&self, _name: &str, _code: &str, _dependencies: Vec<String>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    }
    
    // Add multiple runtimes using the trait method
    let test_runtime1 = Arc::new(TestRuntime { name: "runtime1".to_string() }) as reactive_dsl_traits::DSLRuntimeRef;
    container.add_runtime(test_runtime1).unwrap();
    
    let test_runtime2 = Arc::new(TestRuntime { name: "runtime2".to_string() }) as reactive_dsl_traits::DSLRuntimeRef;
    container.add_runtime(test_runtime2).unwrap();
    
    let all_runtimes = container.get_all_runtimes();
    assert_eq!(all_runtimes.len(), 2);
    
    // Add bridges for the runtimes
    let test_bridge1 = Arc::new(TestBridge) as reactive_dsl_traits::BridgeRef;
    container.add_bridge("runtime_0", test_bridge1).unwrap();  // First runtime gets name "runtime_0"
    
    let test_bridge2 = Arc::new(TestBridge) as reactive_dsl_traits::BridgeRef;
    container.add_bridge("runtime_1", test_bridge2).unwrap();  // Second runtime gets name "runtime_1"
    
    // Execute in different runtimes
    let result1 = container.execute_in_runtime("runtime_0", "code1").await.unwrap();
    if let DSLValue::String(s) = result1 {
        assert!(s.contains("runtime1"));
        assert!(s.contains("code1"));
    } else {
        panic!("Expected string result with runtime1 and code1");
    }
    
    let result2 = container.execute_in_runtime("runtime_1", "code2").await.unwrap();
    if let DSLValue::String(s) = result2 {
        assert!(s.contains("runtime2"));
        assert!(s.contains("code2"));
    } else {
        panic!("Expected string result with runtime2 and code2");
    }
    
    // Test bridge retrieval
    assert!(container.get_bridge("runtime_0").is_some());
    assert!(container.get_bridge("runtime_1").is_some());
    
    println!("Multi-DSL container operations test passed!");
}

// A placeholder engine for testing
struct PlaceholderEngine;

impl PlaceholderEngine {
    #[allow(dead_code)]
    fn new() -> Self {
        PlaceholderEngine
    }
}