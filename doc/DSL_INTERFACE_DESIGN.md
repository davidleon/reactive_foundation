# DSL Interface Design Document

## Overview
This document outlines the architecture for a pluggable Domain Specific Language (DSL) interface that allows different scripting languages (Python, JavaScript, etc.) to interact with the reactive_trio framework.

## Architecture Components

### 1. Core Trait Definitions (reactive_dsl_traits crate)

#### ReactiveDslRuntime Trait
```rust
pub trait ReactiveDslRuntime: Send + Sync {
    /// Execute DSL code
    fn execute(&mut self, code: &str) -> Result<DslExecutionResult, DslError>;
    
    /// Get a property from the DSL environment
    fn get_property(&self, name: &str) -> Option<Arc<dyn DslProperty>>;
    
    /// Set a property in the DSL environment
    fn set_property(&mut self, name: &str, value: DslValue) -> Result<(), DslError>;
    
    /// Call a function/computation in the DSL
    fn call_computation(&mut self, name: &str, args: Vec<DslValue>) -> Result<DslValue, DslError>;
    
    /// Register a Rust function to be callable from DSL
    fn register_rust_function(
        &mut self, 
        name: &str, 
        func: Box<dyn Fn(Vec<DslValue>) -> Result<DslValue, DslError>>
    ) -> Result<(), DslError>;
}
```

#### DslProperty Trait
```rust
pub trait DslProperty: Send + Sync {
    /// Get property value
    fn get_value(&self) -> DslValue;
    
    /// Set property value
    fn set_value(&self, value: DslValue) -> Result<(), DslError>;
    
    /// Get property name
    fn name(&self) -> &str;
    
    /// Check if property is reactive (changes trigger updates)
    fn is_reactive(&self) -> bool;
    
    /// Subscribe to property changes
    fn subscribe(&self, callback: Box<dyn Fn(DslValue) + Send>) -> SubscriptionId;
}
```

#### DslValue Enum
```rust
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum DslValue {
    Null,
    Boolean(bool),
    Number(f64),
    String(String),
    List(Vec<DslValue>),
    Object(std::collections::HashMap<String, DslValue>),
}
```

#### DslBridge Trait
```rust
pub trait DslBridge: Send + Sync {
    /// Bridge a Rust reactive property to DSL
    fn bridge_rust_property<T: Clone + Send + Sync + serde::Serialize + serde::de::DeserializeOwned + 'static>(
        &self,
        rust_property: Arc<reactive_trio::ReactiveProperty<T>>,
        dsl_name: &str,
    ) -> Result<(), DslError>;
    
    /// Get a Rust property through DSL name
    fn get_rust_property<T: Clone + Send + Sync + serde::Serialize + serde::de::DeserializeOwned + 'static>(
        &self,
        dsl_name: &str,
    ) -> Option<Arc<reactive_trio::ReactiveProperty<T>>>;
    
    /// Bridge a Rust computation to DSL
    fn bridge_rust_computation(
        &self,
        rust_computation: Arc<reactive_trio::Computation>,
        dsl_name: &str,
    ) -> Result<(), DslError>;
}
```

### 2. Container Implementation (reactive_dsl_container crate)

The container provides a unified interface that works with any DSL implementation:

```rust
pub struct DslContainer {
    runtime: Box<dyn ReactiveDslRuntime>,
    engine: Arc<reactive_trio::ReactiveEngine>,
    bridge: Box<dyn DslBridge>,
    property_registry: Arc<RwLock<PropertyRegistry>>,
    state: ContainerState,
}
```

### 3. DSL Implementations

Each DSL implementation (Python, JavaScript, etc.) implements the core traits:

```
reactive_python_dsl/          # Python DSL implementation
├── Cargo.toml
├── src/
│   ├── lib.rs
│   ├── runtime.rs            # PythonDslRuntime implements ReactiveDslRuntime
│   ├── property.rs           # PythonDslProperty implements DslProperty
│   └── bridge.rs             # PythonDslBridge implements DslBridge

reactive_javascript_dsl/      # JavaScript DSL implementation
├── Cargo.toml
└── src/
    ├── lib.rs
    ├── runtime.rs            # JavaScriptDslRuntime implements ReactiveDslRuntime
    └── ...
```

## Access Patterns

### 1. Crate Dependency Approach
Each container implementation depends on the trait crate:
```toml
[dependencies]
reactive_dsl_traits = { path = "../reactive_dsl_traits" }
```

### 2. Factory Pattern
```rust
pub fn create_dsl_container(
    dsl_type: DslType,
    engine: Arc<reactive_trio::ReactiveEngine>,
) -> Box<dyn ReactiveDslRuntime> {
    match dsl_type {
        DslType::Python => Box::new(PythonDslRuntime::new()),
        DslType::JavaScript => Box::new(JavaScriptDslRuntime::new()),
        DslType::Lua => Box::new(LuaDslRuntime::new()),
    }
}
```

### 3. Generic Container
```rust
pub struct GenericDslContainer<T: ReactiveDslRuntime> {
    runtime: T,
    engine: Arc<reactive_trio::ReactiveEngine>,
}
```

### 4. Trait Object Approach
```rust
pub struct UniversalDslContainer {
    runtime: Box<dyn ReactiveDslRuntime>,
    engine: Arc<reactive_trio::ReactiveEngine>,
    bridge: Box<dyn DslBridge>,
}
```

## Benefits

1. **True Abstraction**: Core interfaces don't depend on specific DSL implementations
2. **Extensibility**: Easy to add new DSL implementations
3. **Type Safety**: Compile-time verification of interface compliance
4. **Performance**: Zero-cost abstractions when using generics
5. **Flexibility**: Can use trait objects for dynamic dispatch when needed
6. **Testability**: Each component can be tested in isolation
7. **Maintainability**: Clear separation of concerns

## File Structure

```
doc/
└── DSL_INTERFACE_DESIGN.md    # This document

reactive_dsl_traits/           # Trait definitions (common interfaces)
├── Cargo.toml
├── src/
│   ├── lib.rs
│   ├── runtime.rs            # ReactiveDslRuntime trait
│   ├── property.rs           # DslProperty trait
│   ├── value.rs              # DslValue enum
│   └── bridge.rs             # DslBridge trait

reactive_dsl_container/        # Container implementation
├── Cargo.toml
├── src/
│   ├── lib.rs
│   └── container.rs          # Generic container implementation

reactive_python_dsl/          # Python DSL implementation
├── Cargo.toml
├── src/
│   ├── lib.rs
│   ├── runtime.rs            # PythonDslRuntime implements ReactiveDslRuntime
│   ├── property.rs           # PythonDslProperty implements DslProperty
│   └── bridge.rs             # PythonDslBridge implements DslBridge
```

This architecture ensures that all container implementations use the same common interface, enabling polymorphic usage and extensibility while maintaining type safety and performance.