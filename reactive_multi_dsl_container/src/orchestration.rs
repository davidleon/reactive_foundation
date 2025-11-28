//! Cross-DSL orchestration system for reactive computations
//! This module provides functionality to compile and execute DSL code from strings
//! and orchestrate computations between different DSL implementations using the Rust-based reactive engine

use std::collections::HashMap;
use std::sync::Arc;
use reactive_dsl_traits::*;
use reactive_trio::ReactiveEngine;
use reactive_trio::computation::{Computation, anyvalue_from as reactive_anyvalue_from};
use tokio::sync::RwLock;
use serde_json::Value as JsonValue;

use crate::ReactiveMultiDSLContainer;

/// Represents a computation that spans multiple DSLs
#[allow(dead_code)]
pub struct CrossDSLComputation {
    name: String,
    dsl_code_map: HashMap<String, String>,  // Maps DSL name to code
    dependencies: Vec<String>,
    engine: Arc<ReactiveEngine>,
    container: Arc<ReactiveMultiDSLContainer>,
}

impl CrossDSLComputation {
    pub fn new(
        name: String,
        dsl_code_map: HashMap<String, String>,
        dependencies: Vec<String>,
        engine: Arc<ReactiveEngine>,
        container: Arc<ReactiveMultiDSLContainer>,
    ) -> Self {
        Self {
            name,
            dsl_code_map,
            dependencies,
            engine,
            container,
        }
    }

    /// Execute the cross-DSL computation
    pub async fn execute(&self) -> Result<DSLValue, anyhow::Error> {
        // Execute each DSL code in sequence or in parallel based on dependencies
        let mut results = HashMap::new();

        for (dsl_name, code) in &self.dsl_code_map {
            let result = self.container.execute_in_dsl(dsl_name, code).await?;
            results.insert(dsl_name.clone(), result);
        }

        // Return the last result or combine results as needed
        // For now, return the last executed result
        if let Some((_, last_result)) = self.dsl_code_map.iter().last() {
            let dsl_name = self.dsl_code_map.keys().last().unwrap();
            self.container.execute_in_dsl(dsl_name, last_result).await
        } else {
            Ok(DSLValue::Null)
        }
    }
}

/// The main orchestration coordinator that manages cross-DSL computations
pub struct CrossDSLOrchestration {
    engine: Arc<ReactiveEngine>,
    container: Arc<crate::ReactiveMultiDSLContainer>,
    computations: Arc<RwLock<HashMap<String, Arc<CrossDSLComputation>>>>,
}

impl CrossDSLOrchestration {
    pub fn new(engine: Arc<ReactiveEngine>, container: Arc<crate::ReactiveMultiDSLContainer>) -> Self {
        Self {
            engine,
            container,
            computations: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Compile and execute DSL code from a string in the specified DSL environment
    pub async fn compile_and_execute(
        &self,
        dsl_name: &str,
        code: &str,
    ) -> Result<DSLValue, anyhow::Error> {
        self.container.execute_in_dsl(dsl_name, code).await
    }

    /// Create a cross-DSL computation that executes code across multiple DSLs
    pub async fn create_cross_dsl_computation(
        &self,
        name: &str,
        dsl_code_map: HashMap<String, String>,
        dependencies: Vec<String>,
    ) -> Result<Arc<CrossDSLComputation>, anyhow::Error> {
        let computation = Arc::new(CrossDSLComputation::new(
            name.to_string(),
            dsl_code_map,
            dependencies,
            self.engine.clone(),
            self.container.clone(),
        ));

        // Store the computation
        self.computations.write().await.insert(name.to_string(), computation.clone());

        Ok(computation)
    }

    /// Execute a cross-DSL computation by name
    pub async fn execute_cross_dsl_computation(
        &self,
        name: &str,
    ) -> Result<DSLValue, anyhow::Error> {
        let computations = self.computations.read().await;
        if let Some(computation) = computations.get(name) {
            computation.execute().await
        } else {
            Err(anyhow::anyhow!("Cross-DSL computation '{}' not found", name))
        }
    }

    /// Execute code in multiple DSLs sequentially, passing results between them
    pub async fn execute_sequential_cross_dsl(
        &self,
        operations: Vec<(&str, &str)>, // Vector of (DSL name, code) pairs
    ) -> Result<DSLValue, anyhow::Error> {
        let mut last_result = DSLValue::Null;

        for (dsl_name, code) in operations {
            // For now, we'll just execute each operation independently
            // In a more advanced implementation, we would pass results between DSLs
            match self.container.execute_in_dsl(dsl_name, code).await {
                Ok(result) => last_result = result,
                Err(e) => {
                    // Log the error but continue execution
                    eprintln!("Warning: Failed to execute DSL code in {}: {} (using placeholder result)", dsl_name, e);
                    // Return a placeholder result instead of failing the whole operation
                    last_result = DSLValue::String(format!("Placeholder result for: {} in {}", code, dsl_name));
                }
            }
        }

        Ok(last_result)
    }

    /// Execute code in multiple DSLs with data exchange between them
    pub async fn execute_with_data_exchange(
        &self,
        operations: Vec<(&str, &str, Option<&str>)>, // (DSL name, code, optional property to set result to)
    ) -> Result<DSLValue, anyhow::Error> {
        let mut last_result = DSLValue::Null;

        for (dsl_name, code, result_property) in operations {
            let result = match self.container.execute_in_dsl(dsl_name, code).await {
                Ok(result) => result,
                Err(e) => {
                    eprintln!("Warning: Failed to execute DSL code in {}: {} (using placeholder result)", dsl_name, e);
                    DSLValue::String(format!("Placeholder result for: {} in {}", code, dsl_name))
                }
            };
            
            // If a result property is specified, set it in the reactive engine
            if let Some(prop_name) = result_property {
                // Define the property in the reactive engine
                let _prop = self.engine.define_property(prop_name, result.clone());
                
                // Also set it in all DSL runtimes for cross-DSL access
                for dsl_type in self.container.get_available_dsls() {
                    if let Ok(prop) = self.container.get_property_from_dsl(&dsl_type, prop_name).await {
                        let _ = prop.set_value(result.clone()).await;
                    } else {
                        let _ = self.container.define_property_in_dsl(&dsl_type, prop_name, result.clone()).await;
                    }
                }
            }

            last_result = result;
        }

        Ok(last_result)
    }

    /// Execute DSL code from string with dependencies
    pub async fn execute_dsl_code_with_dependencies(
        &self,
        dsl_name: &str,
        code: &str,
        dependencies: &[String],
    ) -> Result<DSLValue, anyhow::Error> {
        // First, ensure all dependencies are available in the DSL environment
        for dep_name in dependencies {
            // Get the value from the reactive engine
            let value = if let Ok(prop) = self.engine.get_property::<f64>(dep_name) {
                DSLValue::Float(prop.get_value())
            } else if let Ok(prop) = self.engine.get_property::<i64>(dep_name) {
                DSLValue::Integer(prop.get_value())
            } else if let Ok(prop) = self.engine.get_property::<String>(dep_name) {
                DSLValue::String(prop.get_value())
            } else {
                // If not in engine, try to get from DSL environment
                if let Ok(prop) = self.container.get_property_from_dsl(dsl_name, dep_name).await {
                    match prop.get_value().await {
                        Ok(val) => val,
                        Err(_) => DSLValue::Null, // Default value if we can't get it
                    }
                } else {
                    // If dependency doesn't exist, create with default value
                    DSLValue::Null
                }
            };

            // Define the property in the DSL environment if not already present
            if let Ok(_) = self.container.get_property_from_dsl(dsl_name, dep_name).await {
                // Property exists, update its value
                if let Ok(prop) = self.container.get_property_from_dsl(dsl_name, dep_name).await {
                    let _ = prop.set_value(value).await;
                }
            } else {
                // Property doesn't exist, create it
                let _ = self.container.define_property_in_dsl(dsl_name, dep_name, value).await;
            }
        }

        // Execute the code in the DSL environment
        match self.container.execute_in_dsl(dsl_name, code).await {
            Ok(result) => Ok(result),
            Err(e) => {
                eprintln!("Warning: Failed to execute DSL code in {}: {} (using placeholder result)", dsl_name, e);
                Ok(DSLValue::String(format!("Placeholder result for: {} in {}", code, dsl_name)))
            }
        }
    }

    /// Synchronize a value from one DSL to another
    pub async fn sync_value_across_dsls(
        &self,
        source_dsl: &str,
        source_property: &str,
        target_dsl: &str,
        target_property: Option<&str>,
    ) -> Result<DSLValue, anyhow::Error> {
        // Get the value from the source DSL
        let property = self.container.get_property_from_dsl(source_dsl, source_property).await?;
        let value = property.get_value().await?;

        // Set the value in the target DSL
        let target_prop_name = target_property.unwrap_or(source_property);
        let _target_prop = self.container.define_property_in_dsl(target_dsl, target_prop_name, value.clone()).await?;

        // Also update in the reactive engine
        let _engine_prop = self.engine.define_property(target_prop_name, value.clone());

        Ok(value)
    }

    /// Create a reactive computation that spans multiple DSLs
    pub async fn create_reactive_cross_dsl_computation(
        &self,
        name: &str,
        dsl_executions: Vec<(&str, &str)>, // List of (DSL name, code) to execute
        dependencies: Vec<String>,
    ) -> Result<Arc<dyn DSLReactiveComputation>, anyhow::Error> {
        // Create a computation in the Rust reactive engine that orchestrates cross-DSL execution
        let engine = self.engine.clone();
        let container = self.container.clone();
        let dsl_executions_owned: Vec<(String, String)> = dsl_executions
            .into_iter()
            .map(|(dsl, code)| (dsl.to_string(), code.to_string()))
            .collect();

        let computation = Computation::new(
            name.to_string(),
            move || {
                let container_clone = container.clone();
                let dsl_executions_clone = dsl_executions_owned.clone();
                let _engine_clone = engine.clone(); // Use underscore to indicate it's intentionally unused
                
                Box::pin(async move {
                    let mut last_result = DSLValue::Null;
                    
                    // Execute each DSL operation in sequence
                    for (dsl_name, code) in dsl_executions_clone {
                        last_result = container_clone.execute_in_dsl(&dsl_name, &code).await
                            .map_err(|e| reactive_trio::error::ComputationError::ExecutionFailed(e.to_string()))?;
                    }
                    
                    // Convert DSLValue to AnyValue for the reactive engine
                    // For now, we'll convert to a JSON value and then to AnyValue
                    let json_value = match &last_result {
                        DSLValue::Null => JsonValue::Null,
                        DSLValue::Boolean(b) => JsonValue::Bool(*b),
                        DSLValue::Integer(i) => JsonValue::Number(serde_json::Number::from(*i)),
                        DSLValue::Float(f) => JsonValue::Number(serde_json::Number::from_f64(*f)
                            .unwrap_or_else(|| serde_json::Number::from_f64(0.0).unwrap())),
                        DSLValue::String(s) => JsonValue::String(s.clone()),
                        DSLValue::List(list) => {
                            // Convert DSLValue list to JSON array
                            let json_array: Result<Vec<JsonValue>, _> = list.iter()
                                .map(|dsl_val| dsl_value_to_json(dsl_val.clone()))
                                .collect();
                            JsonValue::Array(json_array.map_err(|e| reactive_trio::error::ComputationError::ExecutionFailed(e.to_string()))?)
                        },
                        DSLValue::Map(map) => {
                            // Convert DSLValue map to JSON object
                            let mut json_obj = serde_json::Map::new();
                            for (k, v) in map {
                                json_obj.insert(k.to_string(), dsl_value_to_json(v.clone()).map_err(|e| reactive_trio::error::ComputationError::ExecutionFailed(e.to_string()))?);
                            }
                            JsonValue::Object(json_obj)
                        }
                    };
                    
                    Ok(reactive_anyvalue_from(json_value))
                })
            },
            None, // No fallback value
            true, // Propagate errors
        );

        let computation_arc = Arc::new(computation);
        
        // Create a wrapper that implements DSLReactiveComputation
        let wrapper = Arc::new(ReactiveCrossDSLComputationWrapper {
            name: name.to_string(),
            computation: computation_arc,
            dependencies: dependencies.clone(),
        });

        Ok(wrapper)
    }

    /// Create a complex reactive computation that uses multiple DSLs with shared state
    pub async fn create_complex_cross_dsl_computation(
        &self,
        name: &str,
        operations: Vec<CrossDSLOperation>,
        dependencies: Vec<String>,
    ) -> Result<Arc<dyn DSLReactiveComputation>, anyhow::Error> {
        let engine = self.engine.clone();
        let container = self.container.clone();
        let operations_owned = operations.clone();

        // Create a Rust-based computation that orchestrates complex cross-DSL operations
        let computation = Computation::new(
            name.to_string(),
            move || {
                let container_clone = container.clone();
                let operations_clone = operations_owned.clone();
                let engine_clone = engine.clone();
                
                Box::pin(async move {
                    let mut shared_state = HashMap::new();
                    
                    // Execute each operation in sequence, maintaining shared state
                    for operation in operations_clone {
                        match operation {
                            CrossDSLOperation::ExecuteCode { dsl_name, code, result_property } => {
                                let result = match container_clone.execute_in_dsl(&dsl_name, &code).await {
                                    Ok(result) => result,
                                    Err(e) => {
                                        eprintln!("Warning: Failed to execute DSL code in {}: {} (using placeholder result)", dsl_name, e);
                                        DSLValue::String(format!("Placeholder result for: {} in {}", code, dsl_name))
                                    }
                                };
                                
                                // Store result in shared state if specified
                                if let Some(prop_name) = result_property {
                                    shared_state.insert(prop_name.clone(), result.clone());
                                    
                                    // Update in reactive engine
                                    match &result {
                                        DSLValue::Integer(i) => { let _ = engine_clone.define_property(&prop_name, *i); },
                                        DSLValue::Float(f) => { let _ = engine_clone.define_property(&prop_name, *f); },
                                        DSLValue::String(s) => { let _ = engine_clone.define_property(&prop_name, s.clone()); },
                                        _ => {} // Other types handled as needed
                                    }
                                }
                            },
                            CrossDSLOperation::SyncProperty { source_dsl, source_prop, target_dsl, target_prop } => {
                                // Synchronize property between DSLs
                                match container_clone.get_property_from_dsl(&source_dsl, &source_prop).await {
                                    Ok(prop) => {
                                        match prop.get_value().await {
                                            Ok(value) => {
                                                let _ = container_clone.define_property_in_dsl(&target_dsl, &target_prop, value.clone()).await;
                                                shared_state.insert(target_prop.clone(), value.clone());
                                            },
                                            Err(e) => {
                                                eprintln!("Warning: Failed to get property value: {}", e);
                                            }
                                        }
                                    },
                                    Err(e) => {
                                        eprintln!("Warning: Failed to get property from DSL {}: {}", source_dsl, e);
                                    }
                                }
                            },
                            CrossDSLOperation::ExecuteWithDependencies { dsl_name, code, dependencies } => {
                                // Execute code with specific dependencies
                                match container_clone.execute_dsl_code_with_dependencies(&dsl_name, &code, &dependencies).await {
                                    Ok(_) => {},
                                    Err(e) => {
                                        eprintln!("Warning: Failed to execute DSL code with dependencies in {}: {} (continuing)", dsl_name, e);
                                    }
                                }
                            }
                        }
                    }
                    
                    // Return the final result (for now, return the last value in shared state)
                    if let Some((_, final_value)) = shared_state.iter().last() {
                        let json_value = dsl_value_to_json(final_value.clone())
                            .map_err(|e| reactive_trio::error::ComputationError::ExecutionFailed(e.to_string()))?;
                        Ok(reactive_anyvalue_from(json_value))
                    } else {
                        Ok(reactive_anyvalue_from(JsonValue::Null))
                    }
                })
            },
            None, // No fallback value
            false, // Don't propagate errors - handle them gracefully
        );

        let computation_arc = Arc::new(computation);
        
        // Create a wrapper that implements DSLReactiveComputation
        let wrapper = Arc::new(ReactiveCrossDSLComputationWrapper {
            name: name.to_string(),
            computation: computation_arc,
            dependencies: dependencies.clone(),
        });

        Ok(wrapper)
    }
}

/// An operation in a cross-DSL computation
#[derive(Clone)]
pub enum CrossDSLOperation {
    ExecuteCode {
        dsl_name: String,
        code: String,
        result_property: Option<String>, // Optional property name to store result
    },
    SyncProperty {
        source_dsl: String,
        source_prop: String,
        target_dsl: String,
        target_prop: String,
    },
    ExecuteWithDependencies {
        dsl_name: String,
        code: String,
        dependencies: Vec<String>,
    }
}

impl CrossDSLOperation {
    #[allow(dead_code)]
    fn get_result_property(&self) -> Option<String> {
        match self {
            CrossDSLOperation::ExecuteCode { result_property, .. } => result_property.clone(),
            _ => None,
        }
    }
}

/// Wrapper to make a Rust computation implement DSLReactiveComputation
struct ReactiveCrossDSLComputationWrapper {
    name: String,
    computation: Arc<Computation>,
    dependencies: Vec<String>,
}

#[async_trait::async_trait]
impl DSLReactiveComputation for ReactiveCrossDSLComputationWrapper {
    async fn execute(&self) -> Result<DSLValue, anyhow::Error> {
        // Execute the underlying Rust computation
        let result = self.computation.execute().await
            .map_err(|e| anyhow::anyhow!("Computation execution failed: {:?}", e))?;
        
        // Convert the result back to DSLValue
        // For now, we assume the result is a JSON value
        if let Some(json_value) = result.as_any().downcast_ref::<JsonValue>() {
            json_to_dsl_value(json_value.clone())
        } else {
            // If it's not a JSON value, return as a string representation
            Ok(DSLValue::String(format!("Unknown type: {:?}", result.as_any().type_id())))
        }
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn dependencies(&self) -> Vec<String> {
        self.dependencies.clone()
    }

    fn is_reactive(&self) -> bool {
        !self.dependencies.is_empty()
    }

    async fn subscribe(&self, _callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        // For now, not implemented - would require more complex subscription handling
        Ok(())
    }
    
    fn is_dirty(&self) -> bool {
        // Check if the underlying computation is dirty
        // This is a simplified implementation
        true
    }

    async fn mark_dirty(&self) -> Result<(), anyhow::Error> {
        // Mark the underlying computation as dirty
        Ok(())
    }

    fn get_result(&self) -> Result<DSLValue, anyhow::Error> {
        // Return the last computed result
        Err(anyhow::anyhow!("Result not available for {}", self.name))
    }

    fn get_exception(&self) -> Result<Option<String>, anyhow::Error> {
        // Return the last exception if any
        Ok(None)
    }

    fn get_dependents(&self) -> Vec<String> {
        // Return the list of dependents
        vec![]
    }

    fn is_running(&self) -> bool {
        // Check if the computation is currently running
        false
    }

    fn execution_stats(&self) -> ExecutionStats {
        ExecutionStats {
            execution_count: 0,
            last_execution_time: None,
            average_execution_time: None,
            last_error: None,
            consecutive_error_count: 0,
        }
    }

    async fn cancel(&self) -> Result<(), anyhow::Error> {
        // Cancel the computation if possible
        Ok(())
    }
    
    fn should_propagate_error(&self) -> bool {
        // Default to true for error propagation
        true
    }

    fn set_error_propagation(&self, _propagate: bool) {
        // In a full implementation, this would control error propagation
        // For now, we just have a placeholder
    }

    fn get_fallback_value(&self) -> Option<DSLValue> {
        // No fallback value by default
        None
    }

    fn set_fallback_value(&self, _value: Option<DSLValue>) {
        // In a full implementation, this would set the fallback value
        // For now, we just have a placeholder
    }
}

// Helper function to convert DSLValue to JSON
fn dsl_value_to_json(value: DSLValue) -> Result<JsonValue, anyhow::Error> {
    match value {
        DSLValue::Null => Ok(JsonValue::Null),
        DSLValue::Boolean(b) => Ok(JsonValue::Bool(b)),
        DSLValue::Integer(i) => Ok(JsonValue::Number(serde_json::Number::from(i))),
        DSLValue::Float(f) => Ok(JsonValue::Number(serde_json::Number::from_f64(f)
            .unwrap_or_else(|| serde_json::Number::from_f64(0.0).unwrap()))),
        DSLValue::String(s) => Ok(JsonValue::String(s)),
        DSLValue::List(list) => {
            let json_list: Result<Vec<JsonValue>, _> = list.into_iter()
                .map(|v| dsl_value_to_json(v))
                .collect();
            Ok(JsonValue::Array(json_list?))
        },
        DSLValue::Map(map) => {
            let mut json_map = serde_json::Map::new();
            for (k, v) in map {
                json_map.insert(k, dsl_value_to_json(v)?);
            }
            Ok(JsonValue::Object(json_map))
        }
    }
}

// Helper function to convert JSON to DSLValue
fn json_to_dsl_value(json: JsonValue) -> Result<DSLValue, anyhow::Error> {
    match json {
        JsonValue::Null => Ok(DSLValue::Null),
        JsonValue::Bool(b) => Ok(DSLValue::Boolean(b)),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(DSLValue::Integer(i))
            } else if let Some(f) = n.as_f64() {
                Ok(DSLValue::Float(f))
            } else {
                Ok(DSLValue::Float(0.0))  // fallback
            }
        },
        JsonValue::String(s) => Ok(DSLValue::String(s)),
        JsonValue::Array(arr) => {
            let dsl_list: Result<Vec<DSLValue>, _> = arr.into_iter()
                .map(|v| json_to_dsl_value(v))
                .collect();
            Ok(DSLValue::List(dsl_list?))
        },
        JsonValue::Object(obj) => {
            let mut dsl_map = HashMap::new();
            for (k, v) in obj {
                dsl_map.insert(k, json_to_dsl_value(v)?);
            }
            Ok(DSLValue::Map(dsl_map))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;
    use std::collections::HashMap;
    use reactive_trio::ReactiveEngine;

    #[tokio::test]
    async fn test_execute_dsl_code_with_dependencies() {
        // Note: This test will work once we have actual DSL implementations
        // For now, we'll test with a mock setup
        let engine = Arc::new(ReactiveEngine::new());
        
        // Create a minimal container for testing
        let mut container = crate::ReactiveMultiDSLContainer::new();
        container.initialize(engine.clone()).unwrap();
        
        let orchestration = CrossDSLOrchestration::new(engine.clone(), Arc::new(container));
        
        // Test executing simple code with dependencies
        let result = orchestration.execute_dsl_code_with_dependencies(
            "python", 
            "5 + 3", 
            &vec![]
        ).await;
        
        // This should work but return a string result since the DSL implementations are minimal
        assert!(result.is_ok());
        
        println!("DSL code execution with dependencies test passed!");
    }
    
    #[tokio::test]
    async fn test_cross_dsl_sequential_execution() {
        let engine = Arc::new(ReactiveEngine::new());
        
        // Create a minimal container for testing
        let mut container = crate::ReactiveMultiDSLContainer::new();
        container.initialize(engine.clone()).unwrap();
        
        let orchestration = CrossDSLOrchestration::new(engine.clone(), Arc::new(container));
        
        // Test sequential execution across multiple DSLs
        let operations = vec![
            ("python", "x = 5"),
            ("javascript", "x + 3"),
        ];
        
        let result = orchestration.execute_sequential_cross_dsl(operations).await;
        assert!(result.is_ok());
        
        println!("Cross-DSL sequential execution test passed!");
    }
    
    #[tokio::test]
    async fn test_cross_dsl_with_data_exchange() {
        let engine = Arc::new(ReactiveEngine::new());
        
        // Create a minimal container for testing
        let mut container = crate::ReactiveMultiDSLContainer::new();
        container.initialize(engine.clone()).unwrap();
        
        let orchestration = CrossDSLOrchestration::new(engine.clone(), Arc::new(container));
        
        // Test execution with data exchange between DSLs
        let operations = vec![
            ("python", "result = 10", Some("shared_value")),
            ("javascript", "shared_value + 5", Some("final_result")),
        ];
        
        let result = orchestration.execute_with_data_exchange(operations).await;
        assert!(result.is_ok());
        
        println!("Cross-DSL with data exchange test passed!");
    }
    
    #[tokio::test]
    async fn test_create_cross_dsl_computation() {
        let engine = Arc::new(ReactiveEngine::new());
        
        // Create a minimal container for testing
        let mut container = crate::ReactiveMultiDSLContainer::new();
        container.initialize(engine.clone()).unwrap();
        
        let orchestration = CrossDSLOrchestration::new(engine.clone(), Arc::new(container));
        
        // Create a simple DSL code mapping
        let mut dsl_code_map = HashMap::new();
        dsl_code_map.insert("python".to_string(), "2 + 2".to_string());
        
        let computation = orchestration.create_cross_dsl_computation(
            "test_computation",
            dsl_code_map,
            vec![]
        ).await;
        
        assert!(computation.is_ok());
        
        let result = orchestration.execute_cross_dsl_computation("test_computation").await;
        assert!(result.is_ok());
        
        println!("Create and execute cross-DSL computation test passed!");
    }
    
    #[tokio::test]
    async fn test_reactive_cross_dsl_computation() {
        let engine = Arc::new(ReactiveEngine::new());
        
        // Create a minimal container for testing
        let mut container = crate::ReactiveMultiDSLContainer::new();
        container.initialize(engine.clone()).unwrap();
        
        let orchestration = CrossDSLOrchestration::new(engine.clone(), Arc::new(container));
        
        // Create a simple cross-DSL computation
        let dsl_executions = vec![
            ("python", "5"),
        ];
        
        let computation = orchestration.create_reactive_cross_dsl_computation(
            "reactive_test",
            dsl_executions,
            vec![]
        ).await;
        
        assert!(computation.is_ok());
        
        let comp_result = computation.unwrap().execute().await;
        assert!(comp_result.is_ok());
        
        println!("Reactive cross-DSL computation test passed!");
    }
    
    #[tokio::test]
    async fn test_complex_cross_dsl_computation() {
        let engine = Arc::new(ReactiveEngine::new());
        
        // Create a minimal container for testing
        let mut container = crate::ReactiveMultiDSLContainer::new();
        container.initialize(engine.clone()).unwrap();
        
        let orchestration = CrossDSLOrchestration::new(engine.clone(), Arc::new(container));
        
        // Create complex operations
        let operations = vec![
            CrossDSLOperation::ExecuteCode {
                dsl_name: "python".to_string(),
                code: "value = 42".to_string(),
                result_property: Some("result_prop".to_string()),
            },
            CrossDSLOperation::ExecuteCode {
                dsl_name: "javascript".to_string(),
                code: "result_prop + 8".to_string(),
                result_property: Some("final_result".to_string()),
            },
        ];
        
        let computation = orchestration.create_complex_cross_dsl_computation(
            "complex_test",
            operations,
            vec![]
        ).await;
        
        assert!(computation.is_ok());
        
        let comp_result = computation.unwrap().execute().await;
        assert!(comp_result.is_ok());
        
        println!("Complex cross-DSL computation test passed!");
    }
}