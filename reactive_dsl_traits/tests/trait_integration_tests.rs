use reactive_dsl_traits::*;
use std::collections::HashMap;
use std::sync::Arc;
use async_trait::async_trait;

// A mock implementation to test the trait system
struct MockReactiveProperty {
    name: String,
    value: std::sync::Mutex<DSLValue>,
}

impl MockReactiveProperty {
    fn new(name: String, initial_value: DSLValue) -> Self {
        Self {
            name,
            value: std::sync::Mutex::new(initial_value),
        }
    }
}

#[async_trait]
impl DSLReactiveProperty for MockReactiveProperty {
    async fn get_value(&self) -> Result<DSLValue, anyhow::Error> {
        Ok(self.value.lock().unwrap().clone())
    }

    async fn set_value(&self, value: DSLValue) -> Result<(), anyhow::Error> {
        *self.value.lock().unwrap() = value;
        Ok(())
    }

    async fn subscribe(&self, _callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        // Mock subscription
        Ok(())
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn is_reactive(&self) -> bool {
        true
    }
    
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// Mock container for testing trait usage
struct MockDSLContainer {
    runtimes: std::collections::HashMap<String, DSLRuntimeRef>,
    bridges: std::collections::HashMap<String, BridgeRef>,
}

impl MockDSLContainer {
    fn new() -> Self {
        Self {
            runtimes: std::collections::HashMap::new(),
            bridges: std::collections::HashMap::new(),
        }
    }
    
    fn add_runtime(&mut self, name: &str, runtime: DSLRuntimeRef) {
        self.runtimes.insert(name.to_string(), runtime);
    }
    
    fn get_runtime(&self, name: &str) -> Option<DSLRuntimeRef> {
        self.runtimes.get(name).cloned()
    }
    
    #[allow(dead_code)]
    fn add_bridge(&mut self, name: &str, bridge: BridgeRef) {
        self.bridges.insert(name.to_string(), bridge);
    }
    
    #[allow(dead_code)]
    fn get_bridge(&self, name: &str) -> Option<BridgeRef> {
        self.bridges.get(name).cloned()
    }
}

impl DSLContainer for MockDSLContainer {
    fn initialize(&mut self, _engine: Arc<dyn std::any::Any + Send + Sync>) -> Result<(), anyhow::Error> {
        Ok(())
    }

    fn add_runtime(&mut self, runtime: DSLRuntimeRef) -> Result<(), anyhow::Error> {
        self.runtimes.insert(format!("runtime_{}", self.runtimes.len()), runtime);
        Ok(())
    }

    fn get_runtime(&self, runtime_type: &str) -> Option<DSLRuntimeRef> {
        self.runtimes.get(runtime_type).cloned()
    }

    async fn execute_in_runtime(&self, runtime_type: &str, _code: &str) -> Result<DSLValue, anyhow::Error> {
        if self.runtimes.contains_key(runtime_type) {
            Ok(DSLValue::String(format!("executed_in_{}", runtime_type)))
        } else {
            Err(anyhow::anyhow!("Runtime {} not found", runtime_type))
        }
    }

    fn get_all_runtimes(&self) -> Vec<DSLRuntimeRef> {
        self.runtimes.values().cloned().collect()
    }

    async fn shutdown(&mut self) -> Result<(), anyhow::Error> {
        self.runtimes.clear();
        self.bridges.clear();
        Ok(())
    }

    #[allow(dead_code)]
    fn get_bridge(&self, runtime_type: &str) -> Option<BridgeRef> {
        self.bridges.get(runtime_type).cloned()
    }

    #[allow(dead_code)]
    fn add_bridge(&mut self, runtime_type: &str, bridge: BridgeRef) -> Result<(), anyhow::Error> {
        self.bridges.insert(runtime_type.to_string(), bridge);
        Ok(())
    }
}

#[tokio::test]
async fn test_trait_composition() {
    // Test direct usage of the trait objects
    let mock_prop = Arc::new(MockReactiveProperty::new(
        "test".to_string(),
        DSLValue::Integer(42)
    )) as DSLPropertyRef;
    
    assert_eq!(mock_prop.name(), "test");
    assert!(mock_prop.is_reactive());
    
    let value = mock_prop.get_value().await.unwrap();
    if let DSLValue::Integer(v) = value {
        assert_eq!(v, 42);
    } else {
        panic!("Expected integer value");
    }
    
    mock_prop.set_value(DSLValue::Integer(100)).await.unwrap();
    let new_value = mock_prop.get_value().await.unwrap();
    if let DSLValue::Integer(v) = new_value {
        assert_eq!(v, 100);
    } else {
        panic!("Expected integer value after update");
    }
    
    println!("Trait composition test passed!");
}

#[tokio::test]
async fn test_dsl_value_operations() {
    // Test all DSLValue operations
    let values = vec![
        DSLValue::Null,
        DSLValue::Boolean(true),
        DSLValue::Integer(42),
        DSLValue::Float(3.14),
        DSLValue::String("hello".to_string()),
        DSLValue::List(vec![DSLValue::Integer(1), DSLValue::Integer(2), DSLValue::Integer(3)]),
        DSLValue::Map({
            let mut map = HashMap::new();
            map.insert("key1".to_string(), DSLValue::String("value1".to_string()));
            map.insert("key2".to_string(), DSLValue::Integer(123));
            map
        }),
    ];
    
    for value in values {
        match &value {
            DSLValue::Null => assert!(value.as_bool().is_none()),
            DSLValue::Boolean(b) => assert_eq!(value.as_bool(), Some(*b)),
            DSLValue::Integer(i) => assert_eq!(value.as_integer(), Some(*i)),
            DSLValue::Float(f) => assert_eq!(value.as_float(), Some(*f)),
            DSLValue::String(s) => assert_eq!(value.as_string(), Some(s.clone())),
            DSLValue::List(_) => assert!(value.as_list().is_some()),
            DSLValue::Map(_) => assert!(value.as_map().is_some()),
        }
    }
    
    println!("DSL value operations test passed!");
}

#[tokio::test]
async fn test_mock_container_operations() {
    let mut container = MockDSLContainer::new();
    
    // Test adding and retrieving runtimes
    let _mock_prop = Arc::new(MockReactiveProperty::new(
        "test".to_string(),
        DSLValue::Integer(42)
    )) as DSLPropertyRef;
    
    // Create a minimal mock runtime implementation
    struct MockRuntime;
    
    #[async_trait]
    impl DSLRuntime for MockRuntime {
        async fn execute_code(&self, _code: &str) -> Result<DSLValue, anyhow::Error> {
            Ok(DSLValue::String("mock_result".to_string()))
        }
    
        async fn define_property(&self, _name: &str, _initial_value: DSLValue) -> Result<DSLPropertyRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn get_property(&self, _name: &str) -> Result<DSLPropertyRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn define_computation(&self, _name: &str, _code: &str, _dependencies: Vec<String>) -> Result<DSLComputationRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn get_computation(&self, _name: &str) -> Result<DSLComputationRef, anyhow::Error> {
            Err(anyhow::anyhow!("Not implemented in mock"))
        }
    
        async fn on_property_change(&self, _property_name: &str, _callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
            Ok(())
        }
    
        async fn evaluate_expression(&self, _expression: &str) -> Result<DSLValue, anyhow::Error> {
            Ok(DSLValue::Integer(123))
        }
    
        async fn get_all_properties(&self) -> Result<HashMap<String, DSLPropertyRef>, anyhow::Error> {
            Ok(HashMap::new())
        }
    
        async fn get_all_computations(&self) -> Result<HashMap<String, DSLComputationRef>, anyhow::Error> {
            Ok(HashMap::new())
        }
    }
    
    let runtime = Arc::new(MockRuntime) as DSLRuntimeRef;
    container.add_runtime("mock_runtime", runtime);
    
    assert!(container.get_runtime("mock_runtime").is_some());
    assert_eq!(container.get_all_runtimes().len(), 1);
    
    let result = container.execute_in_runtime("mock_runtime", "test").await.unwrap();
    if let DSLValue::String(s) = result {
        assert_eq!(s, "executed_in_mock_runtime");
    } else {
        panic!("Expected string result");
    }
    
    println!("Mock container operations test passed!");
}