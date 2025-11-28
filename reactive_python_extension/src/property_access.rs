
use reactive_dsl_traits::{DSLRuntimeRef, DSLValue};



/// Get a reactive property from the engine by name
#[allow(dead_code)]
pub async fn get_property(runtime: DSLRuntimeRef, name: &str) -> Result<DSLValue, anyhow::Error> {
    match runtime.get_property(name).await {
        Ok(prop_ref) => prop_ref.get_value().await,
        Err(_) => Err(anyhow::anyhow!("Property {} not found", name)),
    }
}

/// Set a reactive property in the engine by name
#[allow(dead_code)]
pub async fn set_property(runtime: DSLRuntimeRef, name: &str, value: DSLValue) -> Result<(), anyhow::Error> {
    match runtime.get_property(name).await {
        Ok(prop_ref) => prop_ref.set_value(value).await,
        Err(_) => runtime.define_property(name, value).await.map(|_| ()),
    }
}

/// Get a nested reactive property by path (e.g., "user.profile.name")
#[allow(dead_code)]
pub async fn get_property_path(runtime: DSLRuntimeRef, path: &str) -> Result<DSLValue, anyhow::Error> {
    // For now, treat the path as a single property name
    // In a more complex implementation, this would handle nested access
    get_property(runtime, path).await
}

/// Set a nested reactive property by path (e.g., "user.profile.name")
#[allow(dead_code)]
pub async fn set_property_path(runtime: DSLRuntimeRef, path: &str, value: DSLValue) -> Result<(), anyhow::Error> {
    // For now, treat the path as a single property name
    // In a more complex implementation, this would handle nested access
    set_property(runtime, path, value).await
}

// Helper functions for Python integration with actual reactive engine access

/// Create a reactive accessor that connects directly to the reactive engine
pub struct ReactivePropertyAccessor {
    #[allow(dead_code)]
    runtime: DSLRuntimeRef,
}

impl ReactivePropertyAccessor {
    #[allow(dead_code)]
    pub fn new(runtime: DSLRuntimeRef) -> Self {
        Self { runtime }
    }
    
    /// Get a property value from Python, connecting to the reactive engine
    #[allow(dead_code)]
    pub async fn py_get_property(&self, name: &str) -> Result<DSLValue, anyhow::Error> {
        get_property(self.runtime.clone(), name).await
    }
    
    /// Set a property value from Python, connecting to the reactive engine
    #[allow(dead_code)]
    pub async fn py_set_property(&self, name: &str, value: DSLValue) -> Result<(), anyhow::Error> {
        set_property(self.runtime.clone(), name, value).await
    }
    
    /// Get a property path value from Python, connecting to the reactive engine
    #[allow(dead_code)]
    pub async fn py_get_property_path(&self, path: &str) -> Result<DSLValue, anyhow::Error> {
        get_property_path(self.runtime.clone(), path).await
    }
    
    /// Set a property path value from Python, connecting to the reactive engine
    #[allow(dead_code)]
    pub async fn py_set_property_path(&self, path: &str, value: DSLValue) -> Result<(), anyhow::Error> {
        set_property_path(self.runtime.clone(), path, value).await
    }
}

// Python-compatible wrapper functions for use with RustPython
#[allow(dead_code)]
pub fn create_reactive_property_functions(runtime: DSLRuntimeRef) -> ReactivePropertyAccessor {
    ReactivePropertyAccessor::new(runtime)
}

// Asynchronous runtime connector for Python - This will be a simplified version for now
#[allow(dead_code)]
pub struct AsyncRuntimeConnector {
    #[allow(dead_code)]
    runtime: DSLRuntimeRef,
}

impl AsyncRuntimeConnector {
    #[allow(dead_code)]
    pub fn new(runtime: DSLRuntimeRef) -> Self {
        Self { runtime }
    }
    
    #[allow(dead_code)]
    pub fn get_property_sync(&self, name: &str) -> String {
        // This is a synchronous wrapper for async operations
        // In a real implementation, we'd need to handle this differently
        // For now, return a simple placeholder since we can't do async in this context
        format!("property_{}", name)
    }
    
    #[allow(dead_code)]
    pub fn set_property_sync(&self, _name: &str, _value: &str) -> bool {
        // This is a synchronous wrapper for async operations
        // In a real implementation, we'd need to handle this differently
        // For now, just return true to indicate success
        true
    }
}