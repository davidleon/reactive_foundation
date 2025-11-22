//! Core trait definitions for reactive DSL implementations
//! This crate provides abstract interfaces that allow different DSL implementations
//! (Python, JavaScript, etc.) to interact with the reactive system

#![allow(async_fn_in_trait)]

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

// ==================== Core Value Types ====================

/// Represents a value that can be passed between Rust and DSL environments
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DSLValue {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    String(String),
    List(Vec<DSLValue>),
    Map(HashMap<String, DSLValue>),
    // Add more types as needed for complex data structures
}

impl DSLValue {
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            DSLValue::Boolean(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_integer(&self) -> Option<i64> {
        match self {
            DSLValue::Integer(i) => Some(*i),
            _ => None,
        }
    }

    pub fn as_float(&self) -> Option<f64> {
        match self {
            DSLValue::Float(f) => Some(*f),
            _ => None,
        }
    }

    pub fn as_string(&self) -> Option<String> {
        match self {
            DSLValue::String(s) => Some(s.clone()),
            _ => None,
        }
    }

    pub fn as_list(&self) -> Option<Vec<DSLValue>> {
        match self {
            DSLValue::List(l) => Some(l.clone()),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<HashMap<String, DSLValue>> {
        match self {
            DSLValue::Map(m) => Some(m.clone()),
            _ => None,
        }
    }
}

// ==================== Reactive Property Trait ====================

/// Trait representing a reactive property that can be accessed from DSL
#[async_trait]
pub trait DSLReactiveProperty: Send + Sync {
    /// Get the current value of the property
    async fn get_value(&self) -> Result<DSLValue, anyhow::Error>;
    
    /// Set the value of the property
    async fn set_value(&self, value: DSLValue) -> Result<(), anyhow::Error>;
    
    /// Subscribe to value changes with a callback
    async fn subscribe(&self, callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error>;
    
    /// Get the property name
    fn name(&self) -> &str;
    
    /// Check if the property is reactive
    fn is_reactive(&self) -> bool;
    
    /// Get a reference to the property as Any for downcasting
    fn as_any(&self) -> &dyn std::any::Any;
}

/// Shared reference to a DSLReactiveProperty
pub type DSLPropertyRef = Arc<dyn DSLReactiveProperty>;

// ==================== Reactive Computation Trait ====================

/// Trait representing a reactive computation that can be defined in DSL
#[async_trait]
pub trait DSLReactiveComputation: Send + Sync {
    /// Execute the computation
    async fn execute(&self) -> Result<DSLValue, anyhow::Error>;
    
    /// Get the computation name
    fn name(&self) -> &str;
    
    /// Get the dependencies of this computation
    fn dependencies(&self) -> Vec<String>;
    
    /// Check if the computation is reactive
    fn is_reactive(&self) -> bool;
    
    /// Subscribe to computation results
    async fn subscribe(&self, callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error>;
}

/// Shared reference to a DSLReactiveComputation
pub type DSLComputationRef = Arc<dyn DSLReactiveComputation>;

// ==================== DSL Runtime Trait ====================

/// Core trait for a DSL runtime that can execute DSL code and interact with reactive system
#[async_trait]
pub trait DSLRuntime: Send + Sync {
    /// Execute DSL code and return the result
    async fn execute_code(&self, code: &str) -> Result<DSLValue, anyhow::Error>;
    
    /// Define a reactive property in the DSL environment
    async fn define_property(&self, name: &str, initial_value: DSLValue) -> Result<DSLPropertyRef, anyhow::Error>;
    
    /// Get a reactive property by name
    async fn get_property(&self, name: &str) -> Result<DSLPropertyRef, anyhow::Error>;
    
    /// Define a reactive computation in the DSL environment
    async fn define_computation(&self, name: &str, code: &str, dependencies: Vec<String>) -> Result<DSLComputationRef, anyhow::Error>;
    
    /// Get a reactive computation by name
    async fn get_computation(&self, name: &str) -> Result<DSLComputationRef, anyhow::Error>;
    
    /// Register a callback to be called when a property changes
    async fn on_property_change(&self, property_name: &str, callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error>;
    
    /// Evaluate an expression in the DSL context
    async fn evaluate_expression(&self, expression: &str) -> Result<DSLValue, anyhow::Error>;
    
    /// Get all registered properties
    async fn get_all_properties(&self) -> Result<HashMap<String, DSLPropertyRef>, anyhow::Error>;
    
    /// Get all registered computations
    async fn get_all_computations(&self) -> Result<HashMap<String, DSLComputationRef>, anyhow::Error>;
}

/// Shared reference to a DSLRuntime
pub type DSLRuntimeRef = Arc<dyn DSLRuntime>;

// ==================== Bridge Trait ====================

/// Trait for bridging between Rust reactive system and DSL
pub trait ReactiveBridge: Send + Sync {
    /// Get the DSL runtime
    fn get_dsl_runtime(&self) -> DSLRuntimeRef;
    
    /// Get the Rust reactive engine
    fn get_reactive_engine(&self) -> Arc<dyn std::any::Any + Send + Sync>;
    
    /// Register a property mapping between Rust and DSL
    fn register_property_mapping(&self, rust_name: &str, dsl_name: &str) -> Result<(), anyhow::Error>;
    
    /// Register a computation mapping between Rust and DSL
    fn register_computation_mapping(&self, rust_name: &str, dsl_name: &str) -> Result<(), anyhow::Error>;
    
    /// Synchronize a value from Rust to DSL
    fn sync_rust_to_dsl(&self, property_name: &str, value: DSLValue) -> Result<(), anyhow::Error>;
    
    /// Synchronize a value from DSL to Rust
    fn sync_dsl_to_rust(&self, property_name: &str, value: DSLValue) -> Result<(), anyhow::Error>;
    
    /// Execute a DSL computation and get result in Rust
    fn execute_dsl_computation(&self, computation_name: &str) -> Result<DSLValue, anyhow::Error>;
    
    /// Define a property in the DSL from Rust
    fn define_dsl_property(&self, name: &str, initial_value: DSLValue) -> Result<(), anyhow::Error>;
    
    /// Define a computation in the DSL from Rust
    fn define_dsl_computation(&self, name: &str, code: &str, dependencies: Vec<String>) -> Result<(), anyhow::Error>;
}

/// Shared reference to a ReactiveBridge
pub type BridgeRef = Arc<dyn ReactiveBridge>;

// ==================== Container Trait ====================

/// Trait for a container that holds DSL implementations and manages their lifecycle
pub trait DSLContainer: Send + Sync {
    /// Initialize the container with a reactive engine
    fn initialize(&mut self, engine: Arc<dyn std::any::Any + Send + Sync>) -> Result<(), anyhow::Error>;
    
    /// Add a DSL runtime to the container
    fn add_runtime(&mut self, runtime: DSLRuntimeRef) -> Result<(), anyhow::Error>;
    
    /// Get a DSL runtime by type or name
    fn get_runtime(&self, runtime_type: &str) -> Option<DSLRuntimeRef>;
    
    /// Execute code in a specific DSL runtime
    async fn execute_in_runtime(&self, runtime_type: &str, code: &str) -> Result<DSLValue, anyhow::Error>;
    
    /// Get all available runtimes
    fn get_all_runtimes(&self) -> Vec<DSLRuntimeRef>;
    
    /// Shutdown the container and all runtimes
    async fn shutdown(&mut self) -> Result<(), anyhow::Error>;
    
    /// Get the bridge for a specific runtime
    fn get_bridge(&self, runtime_type: &str) -> Option<BridgeRef>;
    
    /// Add a bridge to connect a runtime with the reactive engine
    fn add_bridge(&mut self, runtime_type: &str, bridge: BridgeRef) -> Result<(), anyhow::Error>;
}

// ==================== Multi-DSL Container ====================

/// Container that manages multiple DSL runtimes (Python, JavaScript, Lua, etc.)
/// This implementation is in the base traits crate so it can work with any DSL
pub struct MultiDSLContainer {
    pub runtimes: HashMap<String, DSLRuntimeRef>,
    pub bridges: HashMap<String, BridgeRef>,
    pub engine: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl MultiDSLContainer {
    pub fn new() -> Self {
        Self {
            runtimes: HashMap::new(),
            bridges: HashMap::new(),
            engine: None,
        }
    }
    
    /// Add a runtime with a specific name
    pub fn add_named_runtime(&mut self, name: &str, runtime: DSLRuntimeRef, bridge: BridgeRef) -> Result<(), anyhow::Error> {
        self.runtimes.insert(name.to_string(), runtime);
        self.bridges.insert(name.to_string(), bridge);
        Ok(())
    }
}

impl DSLContainer for MultiDSLContainer {
    fn initialize(&mut self, engine: Arc<dyn std::any::Any + Send + Sync>) -> Result<(), anyhow::Error> {
        self.engine = Some(engine);
        Ok(())
    }

    fn add_runtime(&mut self, runtime: DSLRuntimeRef) -> Result<(), anyhow::Error> {
        // Add with a generic name
        self.runtimes.insert(format!("runtime_{}", self.runtimes.len()), runtime);
        Ok(())
    }

    fn get_runtime(&self, runtime_type: &str) -> Option<DSLRuntimeRef> {
        self.runtimes.get(runtime_type).cloned()
    }

    async fn execute_in_runtime(&self, runtime_type: &str, code: &str) -> Result<DSLValue, anyhow::Error> {
        if let Some(runtime) = self.get_runtime(runtime_type) {
            runtime.execute_code(code).await
        } else {
            Err(anyhow::anyhow!("Runtime {} not found", runtime_type))
        }
    }

    fn get_all_runtimes(&self) -> Vec<DSLRuntimeRef> {
        self.runtimes.values().cloned().collect()
    }

    async fn shutdown(&mut self) -> Result<(), anyhow::Error> {
        // Clean up resources
        self.runtimes.clear();
        self.bridges.clear();
        self.engine = None;
        Ok(())
    }

    fn get_bridge(&self, runtime_type: &str) -> Option<BridgeRef> {
        self.bridges.get(runtime_type).cloned()
    }

    fn add_bridge(&mut self, runtime_type: &str, bridge: BridgeRef) -> Result<(), anyhow::Error> {
        self.bridges.insert(runtime_type.to_string(), bridge);
        Ok(())
    }
}

/// Shared reference to a DSLContainer
pub type ContainerRef = Arc<RwLock<dyn DSLContainer>>;

// ==================== Helper Implementations ====================

impl From<bool> for DSLValue {
    fn from(value: bool) -> Self {
        DSLValue::Boolean(value)
    }
}

impl From<i64> for DSLValue {
    fn from(value: i64) -> Self {
        DSLValue::Integer(value)
    }
}

impl From<f64> for DSLValue {
    fn from(value: f64) -> Self {
        DSLValue::Float(value)
    }
}

impl From<String> for DSLValue {
    fn from(value: String) -> Self {
        DSLValue::String(value)
    }
}

impl From<&str> for DSLValue {
    fn from(value: &str) -> Self {
        DSLValue::String(value.to_string())
    }
}

impl<T: Into<DSLValue>> From<Vec<T>> for DSLValue {
    fn from(value: Vec<T>) -> Self {
        DSLValue::List(value.into_iter().map(|v| v.into()).collect())
    }
}

impl<T: Into<DSLValue>> From<HashMap<String, T>> for DSLValue {
    fn from(value: HashMap<String, T>) -> Self {
        DSLValue::Map(value.into_iter().map(|(k, v)| (k, v.into())).collect())
    }
}