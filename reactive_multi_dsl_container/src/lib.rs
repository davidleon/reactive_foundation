//! Multi-DSL Container crate that coordinates all DSL implementations
//! This crate brings together Python, JavaScript, and Lua DSL runtimes
//! to allow seamless interaction between different scripting languages
//! within the reactive system.

use std::collections::HashMap;
use std::sync::Arc;

use reactive_dsl_traits::*;
use reactive_trio::ReactiveEngine;

// Add the orchestration module
pub mod orchestration;
pub use orchestration::{CrossDSLOrchestration, CrossDSLComputation, CrossDSLOperation};

// Implement Clone for ReactiveMultiDSLContainer
impl Clone for ReactiveMultiDSLContainer {
    fn clone(&self) -> Self {
        Self {
            runtimes: self.runtimes.clone(),
            bridges: self.bridges.clone(),
            engine: self.engine.clone(),
            config: self.config.clone(),
            orchestration: None, // Don't clone orchestration to avoid circular references
        }
    }
}

/// Configuration options for the Multi-DSL Container
#[derive(Debug, Clone)]
pub struct MultiDSLConfig {
    /// Which DSL runtimes to initialize
    pub enabled_runtimes: Vec<String>,
    /// Additional configuration options can be added here
    pub enable_python: bool,
    pub enable_javascript: bool,
    pub enable_lua: bool,
}

impl Default for MultiDSLConfig {
    fn default() -> Self {
        Self {
            enabled_runtimes: vec!["python".to_string(), "javascript".to_string(), "lua".to_string()],
            enable_python: true,
            enable_javascript: true,
            enable_lua: true,
        }
    }
}

/// The main container that manages Python, JavaScript, and Lua DSL runtimes
pub struct ReactiveMultiDSLContainer {
    runtimes: HashMap<String, DSLRuntimeRef>,
    bridges: HashMap<String, BridgeRef>,
    engine: Option<Arc<ReactiveEngine>>,
    config: MultiDSLConfig,
    orchestration: Option<Arc<CrossDSLOrchestration>>,
}

impl ReactiveMultiDSLContainer {
    pub fn new() -> Self {
        Self {
            runtimes: HashMap::new(),
            bridges: HashMap::new(),
            engine: None,
            config: MultiDSLConfig::default(),
            orchestration: None,
        }
    }
    
    /// Create a new container with custom configuration
    pub fn with_config(config: MultiDSLConfig) -> Self {
        Self {
            runtimes: HashMap::new(),
            bridges: HashMap::new(),
            engine: None,
            config,
            orchestration: None,
        }
    }
    
    /// Initialize the container with a reactive engine
    pub fn initialize(&mut self, engine: Arc<ReactiveEngine>) -> Result<(), anyhow::Error> {
        self.engine = Some(engine.clone());
        
        // Initialize only the enabled DSL runtimes based on configuration
        if self.config.enable_python {
            self.initialize_python_runtime(engine.clone())?;
        }
        
        if self.config.enable_javascript {
            self.initialize_javascript_runtime(engine.clone())?;
        }
        
        if self.config.enable_lua {
            self.initialize_lua_runtime(engine.clone())?;
        }
        
        // Initialize orchestration after runtimes are set up
        self.init_orchestration()?;
        
        Ok(())
    }
    
    /// Initialize orchestration after runtimes are set up
    pub fn init_orchestration(&mut self) -> Result<(), anyhow::Error> {
        if let Some(engine) = &self.engine {
            let container_ref = Arc::new(self.clone());
            let orchestration = Arc::new(CrossDSLOrchestration::new(engine.clone(), container_ref));
            self.orchestration = Some(orchestration);
            Ok(())
        } else {
            Err(anyhow::anyhow!("Engine not initialized"))
        }
    }
    
    /// Initialize the Python runtime and add it to the container
    fn initialize_python_runtime(&mut self, engine: Arc<ReactiveEngine>) -> Result<(), anyhow::Error> {
        let python_runtime = Arc::new(
            reactive_python_dsl::PythonRuntime::new(engine.clone())?
        ) as DSLRuntimeRef;
        
        self.runtimes.insert("python".to_string(), python_runtime.clone());
        
        let python_bridge = Arc::new(
            reactive_python_dsl::PythonBridge::new(python_runtime.clone(), engine.clone())
        ) as BridgeRef;
        
        self.bridges.insert("python".to_string(), python_bridge);
        
        Ok(())
    }
    
    /// Initialize the JavaScript runtime and add it to the container
    fn initialize_javascript_runtime(&mut self, engine: Arc<ReactiveEngine>) -> Result<(), anyhow::Error> {
        let javascript_runtime = Arc::new(
            reactive_javascript_dsl::JavaScriptRuntime::new(engine.clone())?
        ) as DSLRuntimeRef;
        
        self.runtimes.insert("javascript".to_string(), javascript_runtime.clone());
        
        let javascript_bridge = Arc::new(
            reactive_javascript_dsl::JavaScriptBridge::new(javascript_runtime.clone(), engine.clone())
        ) as BridgeRef;
        
        self.bridges.insert("javascript".to_string(), javascript_bridge);
        
        Ok(())
    }
    
    /// Initialize the Lua runtime and add it to the container
    fn initialize_lua_runtime(&mut self, engine: Arc<ReactiveEngine>) -> Result<(), anyhow::Error> {
        let lua_runtime = Arc::new(
            reactive_lua_dsl::LuaReactiveRuntime::new(engine.clone())
        ) as DSLRuntimeRef;
        
        self.runtimes.insert("lua".to_string(), lua_runtime.clone());
        
        let lua_bridge = Arc::new(
            reactive_lua_dsl::LuaBridge::new(lua_runtime.clone(), engine.clone())
        ) as BridgeRef;
        
        self.bridges.insert("lua".to_string(), lua_bridge);
        
        Ok(())
    }
    
    /// Execute code in a specific DSL runtime
    pub async fn execute_in_dsl(&self, dsl_name: &str, code: &str) -> Result<DSLValue, anyhow::Error> {
        if !self.is_runtime_enabled(dsl_name) {
            return Err(anyhow::anyhow!("DSL runtime '{}' is not enabled", dsl_name));
        }
        
        if let Some(runtime) = self.runtimes.get(dsl_name) {
            // First, ensure all reactive properties are synchronized to this runtime
            self.sync_properties_to_runtime(dsl_name).await?;
            
            runtime.execute_code(code).await
        } else {
            Err(anyhow::anyhow!("DSL runtime '{}' not found", dsl_name))
        }
    }
    
    /// Synchronize all reactive properties to a specific runtime
    async fn sync_properties_to_runtime(&self, target_dsl: &str) -> Result<(), anyhow::Error> {
        if let Some(_target_runtime) = self.runtimes.get(target_dsl) {
            // Get all properties from the reactive engine and define them in the target runtime
            // This is a simplified approach - in a more advanced implementation, you'd track 
            // which properties are available in each runtime
            
            // For now, we'll just return Ok since the individual runtimes now handle property access
            Ok(())
        } else {
            Err(anyhow::anyhow!("Target DSL runtime '{}' not found", target_dsl))
        }
    }
    
    /// Check if a runtime is enabled based on configuration
    fn is_runtime_enabled(&self, dsl_name: &str) -> bool {
        self.config.enabled_runtimes.contains(&dsl_name.to_string())
    }
    
    /// Get a property from a specific DSL runtime
    pub async fn get_property_from_dsl(&self, dsl_name: &str, property_name: &str) -> Result<DSLPropertyRef, anyhow::Error> {
        if !self.is_runtime_enabled(dsl_name) {
            return Err(anyhow::anyhow!("DSL runtime '{}' is not enabled", dsl_name));
        }
        
        if let Some(runtime) = self.runtimes.get(dsl_name) {
            runtime.get_property(property_name).await
        } else {
            Err(anyhow::anyhow!("DSL runtime '{}' not found", dsl_name))
        }
    }
    
    /// Define a property in a specific DSL runtime
    pub async fn define_property_in_dsl(&self, dsl_name: &str, property_name: &str, initial_value: DSLValue) -> Result<DSLPropertyRef, anyhow::Error> {
        if !self.is_runtime_enabled(dsl_name) {
            return Err(anyhow::anyhow!("DSL runtime '{}' is not enabled", dsl_name));
        }
        
        if let Some(runtime) = self.runtimes.get(dsl_name) {
            // First handle making the property available in the central reactive engine
            if let Some(engine) = &self.engine {
                match &initial_value {
                    DSLValue::Integer(i) => { let _ = engine.define_property(property_name, *i); },
                    DSLValue::Float(f) => { let _ = engine.define_property(property_name, *f); },
                    DSLValue::String(s) => { let _ = engine.define_property(property_name, s.clone()); },
                    _ => {} // Handle other types as needed
                }
            }
            
            // Then define the property in the DSL runtime
            let property_ref = runtime.define_property(property_name, initial_value).await?;
            
            Ok(property_ref)
        } else {
            Err(anyhow::anyhow!("DSL runtime '{}' not found", dsl_name))
        }
    }
    
    /// Get a computation from a specific DSL runtime
    pub async fn get_computation_from_dsl(&self, dsl_name: &str, computation_name: &str) -> Result<DSLComputationRef, anyhow::Error> {
        if !self.is_runtime_enabled(dsl_name) {
            return Err(anyhow::anyhow!("DSL runtime '{}' is not enabled", dsl_name));
        }
        
        if let Some(runtime) = self.runtimes.get(dsl_name) {
            runtime.get_computation(computation_name).await
        } else {
            Err(anyhow::anyhow!("DSL runtime '{}' not found", dsl_name))
        }
    }
    
    /// Define a computation in a specific DSL runtime
    pub async fn define_computation_in_dsl(&self, dsl_name: &str, name: &str, code: &str, dependencies: Vec<String>) -> Result<DSLComputationRef, anyhow::Error> {
        if !self.is_runtime_enabled(dsl_name) {
            return Err(anyhow::anyhow!("DSL runtime '{}' is not enabled", dsl_name));
        }
        
        if let Some(runtime) = self.runtimes.get(dsl_name) {
            runtime.define_computation(name, code, dependencies).await
        } else {
            Err(anyhow::anyhow!("DSL runtime '{}' not found", dsl_name))
        }
    }
    
    /// Synchronize a value from one DSL to another
    pub fn sync_value_between_dsls(&self, source_dsl: &str, property_name: &str, target_dsl: &str) -> Result<(), anyhow::Error> {
        if !self.is_runtime_enabled(source_dsl) {
            return Err(anyhow::anyhow!("Source DSL runtime '{}' is not enabled", source_dsl));
        }
        
        if !self.is_runtime_enabled(target_dsl) {
            return Err(anyhow::anyhow!("Target DSL runtime '{}' is not enabled", target_dsl));
        }
        
        println!("Synchronizing value {} from {} to {}", property_name, source_dsl, target_dsl);
        // In a real implementation, this would coordinate the synchronization
        // between different DSL runtimes
        Ok(())
    }
    
    /// Get all available DSL runtime names
    pub fn get_available_dsls(&self) -> Vec<String> {
        self.runtimes.keys().cloned().collect()
    }
    
    /// Get the reactive engine used by this container
    pub fn get_engine(&self) -> Option<Arc<ReactiveEngine>> {
        self.engine.clone()
    }
    
    /// Get the current configuration of the container
    pub fn get_config(&self) -> &MultiDSLConfig {
        &self.config
    }
    
    /// Get a reference to the orchestration system
    pub fn get_orchestration(&self) -> Option<Arc<CrossDSLOrchestration>> {
        self.orchestration.clone()
    }
    
    /// Execute DSL code from string with dependencies
    pub async fn execute_dsl_code_with_dependencies(&self, dsl_name: &str, code: &str, dependencies: &[String]) -> Result<DSLValue, anyhow::Error> {
        if let Some(orchestration) = &self.orchestration {
            orchestration.execute_dsl_code_with_dependencies(dsl_name, code, dependencies).await
        } else {
            Err(anyhow::anyhow!("Orchestration not initialized"))
        }
    }
    
    /// Shutdown the container and all runtimes
    pub async fn shutdown(&mut self) -> Result<(), anyhow::Error> {
        self.runtimes.clear();
        self.bridges.clear();
        self.engine = None;
        self.orchestration = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_multi_dsl_container_initialization() {
        let mut container = ReactiveMultiDSLContainer::new();
        let engine = Arc::new(ReactiveEngine::new());
        
        // Initialize the container
        container.initialize(engine).unwrap();
        
        // Check that all DSLs are available
        let available_dsls = container.get_available_dsls();
        assert!(available_dsls.contains(&"python".to_string()));
        assert!(available_dsls.contains(&"javascript".to_string()));
        assert!(available_dsls.contains(&"lua".to_string()));
        assert_eq!(available_dsls.len(), 3);
        
        // Check configuration
        let config = container.get_config();
        assert!(config.enable_python);
        assert!(config.enable_javascript);
        assert!(config.enable_lua);
        
        println!("Multi-DSL container initialization test passed!");
    }
    
    #[tokio::test]
    async fn test_multi_dsl_container_with_config() {
        // Create a container with only Python and JavaScript enabled
        let config = MultiDSLConfig {
            enable_python: true,
            enable_javascript: true,
            enable_lua: false,  // Lua is disabled
            enabled_runtimes: vec!["python".to_string(), "javascript".to_string()],
        };
        
        let mut container = ReactiveMultiDSLContainer::with_config(config);
        let engine = Arc::new(ReactiveEngine::new());
        
        container.initialize(engine).unwrap();
        
        // Check that only Python and JavaScript are available
        let available_dsls = container.get_available_dsls();
        assert!(available_dsls.contains(&"python".to_string()));
        assert!(available_dsls.contains(&"javascript".to_string()));
        assert!(!available_dsls.contains(&"lua".to_string()));
        assert_eq!(available_dsls.len(), 2);
        
        // Test that Python and JavaScript work
        let python_result = container.execute_in_dsl("python", "x = 5\nx").await.unwrap();
        assert!(matches!(python_result, DSLValue::Integer(_) | DSLValue::Float(_) | DSLValue::String(_)));
        
        let js_result = container.execute_in_dsl("javascript", "5 + 3").await.unwrap();
        assert!(matches!(js_result, DSLValue::Integer(_) | DSLValue::Float(_)));
        
        // Test that Lua fails when disabled
        let lua_result = container.execute_in_dsl("lua", "5 + 3").await;
        assert!(lua_result.is_err());
        
        println!("Multi-DSL container with config test passed!");
    }
    
    #[tokio::test]
    async fn test_multi_dsl_container_operations() {
        let mut container = ReactiveMultiDSLContainer::new();
        let engine = Arc::new(ReactiveEngine::new());
        
        container.initialize(engine).unwrap();
        
        // Test executing in Python
        let python_result = container.execute_in_dsl("python", "x = 5\nx").await.unwrap();
        assert!(matches!(python_result, DSLValue::Integer(_) | DSLValue::Float(_) | DSLValue::String(_)));
        
        // Test executing in JavaScript
        let js_result = container.execute_in_dsl("javascript", "5 + 3").await.unwrap();
        assert!(matches!(js_result, DSLValue::Integer(_) | DSLValue::Float(_)));
        
        // Test executing in Lua
        let lua_result = container.execute_in_dsl("lua", "5 + 3").await.unwrap();
        assert!(matches!(lua_result, DSLValue::Integer(_) | DSLValue::Float(_)));
        
        // Test property operations
        let test_value = DSLValue::Integer(42);
        let python_prop = container.define_property_in_dsl("python", "test_prop", test_value).await.unwrap();
        assert_eq!(python_prop.name(), "test_prop");
        
        let js_prop = container.define_property_in_dsl("javascript", "js_test_prop", DSLValue::Float(3.14)).await.unwrap();
        assert_eq!(js_prop.name(), "js_test_prop");
        
        let lua_prop = container.define_property_in_dsl("lua", "lua_test_prop", DSLValue::String("hello".to_string())).await.unwrap();
        assert_eq!(lua_prop.name(), "lua_test_prop");
        
        // Test synchronization between DSLs
        container.sync_value_between_dsls("python", "test_prop", "javascript").unwrap();
        
        println!("Multi-DSL container operations test passed!");
    }
}