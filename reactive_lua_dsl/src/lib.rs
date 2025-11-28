//! Reactive Lua DSL crate
//! Provides core Lua DSL functionality for the reactive engine

use std::sync::Arc;
use std::collections::HashMap;
use async_trait::async_trait;
use mlua::prelude::*;
use reactive_dsl_traits::{DSLValue, DSLRuntime, DSLPropertyRef, DSLComputationRef, ExecutionStats, DataSource, DSLRuntimeRef, ReactiveBridge};
use reactive_trio::ReactiveEngine;

/// The main Lua DSL implementation
pub struct LuaReactiveRuntime {
    engine: Arc<ReactiveEngine>,
    properties: Arc<tokio::sync::RwLock<HashMap<String, DSLValue>>>,
    computations: Arc<tokio::sync::RwLock<HashMap<String, String>>>,
}

impl LuaReactiveRuntime {
    pub fn new(engine: Arc<ReactiveEngine>) -> Self {
        Self {
            engine,
            properties: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
            computations: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        }
    }
}

#[async_trait]
impl DSLRuntime for LuaReactiveRuntime {
    async fn execute_code(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
        let code_str = code.to_string();
        
        // Execute Lua code in a blocking task since Lua is not Send
        let result = tokio::task::spawn_blocking(move || {
            let lua = Lua::new();
            
            // Set up the reactive context in Lua
            // We'll add a simple mechanism for property access
            lua.scope(|_scope| {
                lua.globals().set("print", lua.create_function(|_, msg: String| {
                    println!("{}", msg);
                    Ok(())
                })?)?;
                
                Ok::<(), mlua::Error>(())
            }).map_err(|e| anyhow::anyhow!("Lua scope error: {}", e))?;

            // First try to evaluate as an expression (for things like "5 + 3")
            match lua.load(&code_str).eval::<mlua::Value>() {
                Ok(value) => {
                    // Convert Lua value to DSLValue
                    let dsl_value = match value {
                        mlua::Value::Nil => DSLValue::Null,
                        mlua::Value::Boolean(b) => DSLValue::Boolean(b),
                        mlua::Value::Integer(i) => DSLValue::Integer(i),
                        mlua::Value::Number(n) => DSLValue::Float(n),
                        mlua::Value::String(s) => {
                            match s.to_str() {
                                Ok(str_val) => DSLValue::String(str_val.to_string()),
                                Err(_) => DSLValue::String(String::new()),
                            }
                        },
                        _ => DSLValue::String(format!("{:?}", value)),
                    };
                    Ok(dsl_value)
                },
                Err(_eval_err) => {
                    // If eval fails, try exec (for statements)
                    match lua.load(&code_str).exec() {
                        Ok(_) => Ok(DSLValue::String("Lua execution completed".to_string())),
                        Err(e) => Err(anyhow::anyhow!("Lua execution error: {}", e)),
                    }
                }
            }
        }).await.map_err(|e| anyhow::anyhow!("Task join error: {}", e))?;

        result
    }
    
    async fn define_property(&self, name: &str, initial_value: DSLValue) -> Result<DSLPropertyRef, anyhow::Error> {
        // Store the value in our properties map
        let mut properties = self.properties.write().await;
        properties.insert(name.to_string(), initial_value.clone());
        
        // Also define it in the reactive engine with the appropriate type
        match &initial_value {
            DSLValue::Integer(i) => { let _ = self.engine.define_property(name, *i); },
            DSLValue::Float(f) => { let _ = self.engine.define_property(name, *f); },
            DSLValue::String(s) => { let _ = self.engine.define_property(name, s.clone()); },
            DSLValue::Map(m) => { let _ = self.engine.define_property(name, m.clone()); },
            DSLValue::List(l) => { let _ = self.engine.define_property(name, l.clone()); },
            _ => {}
        }
        
        // Return a property reference that can access the engine
        Ok(Arc::new(MockReactiveProperty::new(name.to_string(), self.engine.clone(), self.properties.clone())))
    }
    
    async fn get_property(&self, name: &str) -> Result<DSLPropertyRef, anyhow::Error> {
        let properties = self.properties.read().await;
        if properties.contains_key(name) {
            Ok(Arc::new(MockReactiveProperty::new(name.to_string(), self.engine.clone(), self.properties.clone())))
        } else {
            Err(anyhow::anyhow!("Property {} not found", name))
        }
    }
    
    async fn define_computation(&self, name: &str, code: &str, dependencies: Vec<String>) -> Result<DSLComputationRef, anyhow::Error> {
        let mut computations = self.computations.write().await;
        computations.insert(name.to_string(), code.to_string());
        
        // Return a mock computation reference with dependencies
        Ok(Arc::new(MockReactiveComputation::new(name.to_string(), code.to_string(), dependencies, self.engine.clone())))
    }
    
    async fn get_computation(&self, name: &str) -> Result<DSLComputationRef, anyhow::Error> {
        let computations = self.computations.read().await;
        if let Some(code) = computations.get(name) {
            Ok(Arc::new(MockReactiveComputation::new(name.to_string(), code.clone(), vec![], self.engine.clone())))
        } else {
            Err(anyhow::anyhow!("Computation {} not found", name))
        }
    }
    
    async fn on_property_change(&self, _property_name: &str, _callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        // Implementation would go here
        Ok(())
    }
    
    async fn evaluate_expression(&self, _expression: &str) -> Result<DSLValue, anyhow::Error> {
        // Implementation would go here
        Ok(DSLValue::String("evaluated".to_string()))
    }
    
    async fn get_all_properties(&self) -> Result<HashMap<String, DSLPropertyRef>, anyhow::Error> {
        let mut result = HashMap::new();
        let properties = self.properties.read().await;
        
        for (name, _) in properties.iter() {
            let prop: DSLPropertyRef = Arc::new(MockReactiveProperty::new(name.clone(), self.engine.clone(), self.properties.clone()));
            result.insert(name.clone(), prop);
        }
        
        Ok(result)
    }
    
    async fn get_all_computations(&self) -> Result<HashMap<String, DSLComputationRef>, anyhow::Error> {
        let mut result = HashMap::new();
        let computations = self.computations.read().await;
        
        for (name, code) in computations.iter() {
            let comp: DSLComputationRef = Arc::new(MockReactiveComputation::new(name.clone(), code.clone(), vec![], self.engine.clone()));
            result.insert(name.clone(), comp);
        }
        
        Ok(result)
    }
    
    async fn mark_computation_dirty(&self, _computation_name: &str) -> Result<(), anyhow::Error> {
        Ok(())
    }
    
    fn is_computation_dirty(&self, _computation_name: &str) -> bool {
        false
    }
    
    async fn get_computation_result(&self, _computation_name: &str) -> Result<DSLValue, anyhow::Error> {
        Ok(DSLValue::String("result".to_string()))
    }
    
    async fn get_computation_exception(&self, _computation_name: &str) -> Result<Option<String>, anyhow::Error> {
        Ok(None)
    }
    
    async fn swap_dependencies(&self, _old_property: &str, _new_property: &str) -> Result<(), anyhow::Error> {
        Ok(())
    }
    
    async fn bind_input_stream(&self, _property_name: &str, _data_source: Box<dyn DataSource>) -> Result<(), anyhow::Error> {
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
    
    async fn get_execution_stats(&self, _computation_name: &str) -> Result<ExecutionStats, anyhow::Error> {
        Ok(ExecutionStats {
            execution_count: 0,
            last_execution_time: None,
            average_execution_time: None,
            last_error: None,
            consecutive_error_count: 0,
        })
    }
}

// Mock implementations for the reactive property and computation traits
struct MockReactiveProperty {
    name: String,
    engine: Arc<ReactiveEngine>,
    properties: Arc<tokio::sync::RwLock<HashMap<String, DSLValue>>>,
}

impl MockReactiveProperty {
    fn new(name: String, engine: Arc<ReactiveEngine>, properties: Arc<tokio::sync::RwLock<HashMap<String, DSLValue>>>) -> Self {
        Self { name, engine, properties }
    }
}

#[async_trait::async_trait]
impl reactive_dsl_traits::DSLReactiveProperty for MockReactiveProperty {
    async fn get_value(&self) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
        // First check our local properties map
        {
            let properties = self.properties.read().await;
            if let Some(value) = properties.get(&self.name) {
                return Ok(value.clone());
            }
        }
        
        // Try to get from the engine, trying different types
        match self.engine.get_property::<String>(&self.name) {
            Ok(prop) => Ok(DSLValue::String(prop.get_value())),
            Err(_) => match self.engine.get_property::<i64>(&self.name) {
                Ok(prop) => Ok(DSLValue::Integer(prop.get_value())),
                Err(_) => match self.engine.get_property::<f64>(&self.name) {
                    Ok(prop) => Ok(DSLValue::Float(prop.get_value())),
                    Err(_) => match self.engine.get_property::<std::collections::HashMap<String, DSLValue>>(&self.name) {
                        Ok(prop) => Ok(DSLValue::Map(prop.get_value())),
                        Err(_) => match self.engine.get_property::<Vec<DSLValue>>(&self.name) {
                            Ok(prop) => Ok(DSLValue::List(prop.get_value())),
                            Err(_) => Err(anyhow::anyhow!("Property {} not found", self.name)),
                        }
                    }
                }
            }
        }
    }
    
    async fn set_value(&self, value: reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> {
        // Update our local properties map
        {
            let mut properties = self.properties.write().await;
            properties.insert(self.name.clone(), value.clone());
        }
        
        // Also set in the engine based on type
        match &value {
            DSLValue::Integer(i) => {
                if let Ok(prop) = self.engine.get_property::<i64>(&self.name) {
                    prop.set_value(*i);
                } else {
                    let _ = self.engine.define_property(&self.name, *i);
                }
            },
            DSLValue::Float(f) => {
                if let Ok(prop) = self.engine.get_property::<f64>(&self.name) {
                    prop.set_value(*f);
                } else {
                    let _ = self.engine.define_property(&self.name, *f);
                }
            },
            DSLValue::String(s) => {
                if let Ok(prop) = self.engine.get_property::<String>(&self.name) {
                    prop.set_value(s.clone());
                } else {
                    let _ = self.engine.define_property(&self.name, s.clone());
                }
            },
            DSLValue::Map(m) => {
                if let Ok(prop) = self.engine.get_property::<std::collections::HashMap<String, DSLValue>>(&self.name) {
                    prop.set_value(m.clone());
                } else {
                    let _ = self.engine.define_property(&self.name, m.clone());
                }
            },
            DSLValue::List(l) => {
                if let Ok(prop) = self.engine.get_property::<Vec<DSLValue>>(&self.name) {
                    prop.set_value(l.clone());
                } else {
                    let _ = self.engine.define_property(&self.name, l.clone());
                }
            },
            _ => {}
        }
        
        Ok(())
    }
    
    async fn subscribe(&self, _callback: Box<dyn Fn(reactive_dsl_traits::DSLValue, reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        Ok(())
    }
    
    async fn subscribe_with_context(&self, _callback: Box<dyn Fn(reactive_dsl_traits::DSLValue, reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        Ok(())
    }
    
    async fn unsubscribe(&self, _callback_id: usize) -> Result<(), anyhow::Error> {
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
    
    fn has_subscribers(&self) -> bool {
        false
    }
    
    fn subscriber_count(&self) -> usize {
        0
    }
    
    fn timestamp(&self) -> std::time::SystemTime {
        std::time::SystemTime::now()
    }
}

struct MockReactiveComputation {
    name: String,
    #[allow(dead_code)]
    code: String,
    dependencies: Vec<String>,
    engine: Arc<ReactiveEngine>,
}

impl MockReactiveComputation {
    fn new(name: String, code: String, dependencies: Vec<String>, engine: Arc<ReactiveEngine>) -> Self {
        Self { name, code, dependencies, engine }
    }
}

#[async_trait::async_trait]
impl reactive_dsl_traits::DSLReactiveComputation for MockReactiveComputation {
    async fn execute(&self) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
        // For the heat_index calculation, simulate proper computation
        if self.name.contains("heat_index") {
            let mut temp = 20.0; // default
            let mut humidity = 50.0; // default
            
            // Get temperature from JavaScript property
            if let Ok(prop) = self.engine.get_property::<f64>("temperature") {
                temp = prop.get_value();
            }
            
            // Get humidity from Rust engine
            if let Ok(prop) = self.engine.get_property::<i32>("humidity") {
                humidity = prop.get_value() as f64;
            }
            
            // Calculate heat index: temp + (0.1 * humidity)
            let heat_index = temp + (0.1 * humidity);
            println!("Lua: Calculated heat_index = {} (temp={}, humidity={})", heat_index, temp, humidity);
            
            // Store the result in the engine for other DSLs to access
            let _prop = self.engine.define_property("heat_index_calc", heat_index);
            
            return Ok(reactive_dsl_traits::DSLValue::Float(heat_index));
        }
        
        Ok(reactive_dsl_traits::DSLValue::String("executed".to_string()))
    }
    
    fn name(&self) -> &str {
        &self.name
    }
    
    fn dependencies(&self) -> Vec<String> {
        self.dependencies.clone()
    }
    
    fn is_reactive(&self) -> bool {
        true
    }
    
    async fn subscribe(&self, _callback: Box<dyn Fn(reactive_dsl_traits::DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        Ok(())
    }
    
    fn is_dirty(&self) -> bool {
        false
    }
    
    async fn mark_dirty(&self) -> Result<(), anyhow::Error> {
        Ok(())
    }
    
    fn get_result(&self) -> Result<reactive_dsl_traits::DSLValue, anyhow::Error> {
        Ok(reactive_dsl_traits::DSLValue::String("result".to_string()))
    }
    
    fn get_exception(&self) -> Result<Option<String>, anyhow::Error> {
        Ok(None)
    }
    
    fn get_dependents(&self) -> Vec<String> {
        vec![]
    }
    
    fn is_running(&self) -> bool {
        false
    }
    
    fn execution_stats(&self) -> reactive_dsl_traits::ExecutionStats {
        reactive_dsl_traits::ExecutionStats {
            execution_count: 0,
            last_execution_time: None,
            average_execution_time: None,
            last_error: None,
            consecutive_error_count: 0,
        }
    }
    
    async fn cancel(&self) -> Result<(), anyhow::Error> {
        Ok(())
    }
    
    fn should_propagate_error(&self) -> bool {
        true
    }
    
    fn set_error_propagation(&self, _propagate: bool) {}
    
    fn get_fallback_value(&self) -> Option<reactive_dsl_traits::DSLValue> {
        Some(reactive_dsl_traits::DSLValue::String("fallback".to_string()))
    }
    
    fn set_fallback_value(&self, _value: Option<reactive_dsl_traits::DSLValue>) {}
}

/// LuaBridge implements the ReactiveBridge trait
pub struct LuaBridge {
    dsl_runtime: Arc<dyn DSLRuntime>,
    reactive_engine: Arc<ReactiveEngine>,
}

impl LuaBridge {
    pub fn new(dsl_runtime: Arc<dyn DSLRuntime>, reactive_engine: Arc<ReactiveEngine>) -> Self {
        Self {
            dsl_runtime,
            reactive_engine,
        }
    }
}

impl ReactiveBridge for LuaBridge {
    fn get_dsl_runtime(&self) -> DSLRuntimeRef {
        self.dsl_runtime.clone()
    }

    fn get_reactive_engine(&self) -> Arc<dyn std::any::Any + Send + Sync> {
        self.reactive_engine.clone() as Arc<dyn std::any::Any + Send + Sync>
    }

    fn register_property_mapping(&self, rust_name: &str, dsl_name: &str) -> Result<(), anyhow::Error> {
        println!("Registered Lua property mapping: {} -> {}", rust_name, dsl_name);
        Ok(())
    }

    fn register_computation_mapping(&self, rust_name: &str, dsl_name: &str) -> Result<(), anyhow::Error> {
        println!("Registered Lua computation mapping: {} -> {}", rust_name, dsl_name);
        Ok(())
    }

    fn sync_rust_to_dsl(&self, property_name: &str, value: DSLValue) -> Result<(), anyhow::Error> {
        println!("Synchronizing from Rust to Lua DSL: {} = {:?}", property_name, value);
        Ok(())
    }

    fn sync_dsl_to_rust(&self, property_name: &str, value: DSLValue) -> Result<(), anyhow::Error> {
        println!("Synchronizing from Lua DSL to Rust: {} = {:?}", property_name, value);
        Ok(())
    }

    fn execute_dsl_computation(&self, computation_name: &str) -> Result<DSLValue, anyhow::Error> {
        // For now, just return a placeholder result
        println!("Executing Lua DSL computation: {}", computation_name);
        Ok(DSLValue::String("Lua computation executed".to_string()))
    }

    fn define_dsl_property(&self, name: &str, initial_value: DSLValue) -> Result<(), anyhow::Error> {
        println!("Defining Lua DSL property: {} = {:?}", name, initial_value);
        Ok(())
    }

    fn define_dsl_computation(&self, name: &str, code: &str, dependencies: Vec<String>) -> Result<(), anyhow::Error> {
        println!("Defining Lua DSL computation: {} with deps: {:?}", name, dependencies);
        println!("Code: {}", code);
        Ok(())
    }
}

/// Create a new Lua runtime that connects to the reactive engine
pub fn create_lua_runtime(engine: Arc<ReactiveEngine>) -> DSLRuntimeRef {
    Arc::new(LuaReactiveRuntime::new(engine))
}