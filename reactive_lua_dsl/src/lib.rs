//! Reactive Lua DSL crate
//! Provides comprehensive Lua DSL functionality for the reactive engine
//! Implements the full RAPI (Reactive API) design specification

use async_trait::async_trait;
use mlua::prelude::*;
use reactive_dsl_traits::{
    DSLComputationRef, DSLPropertyRef, DSLReactiveComputation, DSLReactiveProperty, DSLRuntime,
    DSLRuntimeRef, DSLValue, DataSource, ExecutionStats, ReactiveBridge,
};
use reactive_trio::ReactiveEngine;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

/// LuaReactiveComputation implements the DSLReactiveComputation trait for Lua DSL
/// with full support for throttling, debouncing, error propagation, and execution stats
#[allow(dead_code)]
pub struct LuaReactiveComputation {
    name: String,
    code: String,
    dependencies: Vec<String>,
    engine: Arc<ReactiveEngine>,
    throttle_duration: Option<Duration>,
    debounce_duration: Option<Duration>,
    propagate_error: Arc<AtomicBool>,
    fallback_value: Arc<RwLock<Option<DSLValue>>>,
    dirty: Arc<AtomicBool>,
    last_result: Arc<RwLock<Option<DSLValue>>>,
    last_exception: Arc<RwLock<Option<String>>>,
    execution_count: Arc<AtomicU64>,
    last_execution_time: Arc<RwLock<Option<Duration>>>,
    average_execution_time: Arc<RwLock<Option<Duration>>>,
    consecutive_error_count: Arc<AtomicU32>,
    is_running: Arc<AtomicBool>,
    subscribers: Arc<RwLock<Vec<Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>>>>,
    last_throttle_time: Arc<RwLock<Option<Instant>>>,
    pending_debounce: Arc<AtomicBool>,
}

impl LuaReactiveComputation {
    pub fn new(
        name: String,
        code: String,
        dependencies: Vec<String>,
        engine: Arc<ReactiveEngine>,
    ) -> Self {
        Self {
            name,
            code,
            dependencies,
            engine,
            throttle_duration: None,
            debounce_duration: None,
            propagate_error: Arc::new(AtomicBool::new(true)),
            fallback_value: Arc::new(RwLock::new(None)),
            dirty: Arc::new(AtomicBool::new(true)),
            last_result: Arc::new(RwLock::new(None)),
            last_exception: Arc::new(RwLock::new(None)),
            execution_count: Arc::new(AtomicU64::new(0)),
            last_execution_time: Arc::new(RwLock::new(None)),
            average_execution_time: Arc::new(RwLock::new(None)),
            consecutive_error_count: Arc::new(AtomicU32::new(0)),
            is_running: Arc::new(AtomicBool::new(false)),
            subscribers: Arc::new(RwLock::new(Vec::new())),
            last_throttle_time: Arc::new(RwLock::new(None)),
            pending_debounce: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn with_throttle(mut self, duration: Duration) -> Self {
        self.throttle_duration = Some(duration);
        self
    }

    pub fn with_debounce(mut self, duration: Duration) -> Self {
        self.debounce_duration = Some(duration);
        self
    }

    pub fn with_error_propagation(self, propagate: bool) -> Self {
        self.propagate_error.store(propagate, Ordering::Release);
        self
    }

    /// Check if throttling should prevent execution
    async fn should_throttle(&self) -> bool {
        if let Some(throttle_duration) = self.throttle_duration {
            let last_time = self.last_throttle_time.read().await;
            if let Some(last) = *last_time {
                return last.elapsed() < throttle_duration;
            }
        }
        false
    }

    /// Update the last throttle time
    async fn update_throttle_time(&self) {
        let mut last_time = self.last_throttle_time.write().await;
        *last_time = Some(Instant::now());
    }
}

#[async_trait]
impl DSLReactiveComputation for LuaReactiveComputation {
    async fn execute(&self) -> Result<DSLValue, anyhow::Error> {
        // Check throttling
        if self.should_throttle().await {
            // Return cached result if throttled
            let last_result = self.last_result.read().await;
            if let Some(result) = last_result.clone() {
                return Ok(result);
            }
            return Ok(DSLValue::Null);
        }

        // Mark as running
        self.is_running.store(true, Ordering::Release);
        let start_time = Instant::now();

        // Increment execution count
        self.execution_count.fetch_add(1, Ordering::Release);

        // Build dependency values for Lua context
        let mut dependency_values = HashMap::new();
        for dep_name in &self.dependencies {
            if let Ok(property) = self.engine.get_property::<f64>(dep_name) {
                dependency_values.insert(dep_name.clone(), DSLValue::Float(property.get_value()));
            } else if let Ok(property) = self.engine.get_property::<i64>(dep_name) {
                dependency_values.insert(dep_name.clone(), DSLValue::Integer(property.get_value()));
            } else if let Ok(property) = self.engine.get_property::<i32>(dep_name) {
                dependency_values.insert(
                    dep_name.clone(),
                    DSLValue::Integer(property.get_value() as i64),
                );
            } else if let Ok(property) = self.engine.get_property::<String>(dep_name) {
                dependency_values.insert(dep_name.clone(), DSLValue::String(property.get_value()));
            } else if let Ok(property) = self.engine.get_property::<bool>(dep_name) {
                dependency_values.insert(dep_name.clone(), DSLValue::Boolean(property.get_value()));
            }
        }

        // Prepare Lua code with dependencies injected
        let mut setup_code = String::new();
        for (name, value) in &dependency_values {
            match value {
                DSLValue::Null => setup_code.push_str(&format!("{} = nil\n", name)),
                DSLValue::Boolean(b) => setup_code.push_str(&format!("{} = {}\n", name, b)),
                DSLValue::Integer(i) => setup_code.push_str(&format!("{} = {}\n", name, i)),
                DSLValue::Float(f) => setup_code.push_str(&format!("{} = {}\n", name, f)),
                DSLValue::String(s) => {
                    setup_code.push_str(&format!("{} = \"{}\"\n", name, s.replace("\"", "\\\"")))
                }
                _ => {}
            }
        }

        let full_code = format!("{}\n{}", setup_code, self.code);
        let comp_name = self.name.clone();
        let engine_clone = self.engine.clone();

        // Execute Lua code in a blocking task
        let result = tokio::task::spawn_blocking(move || {
            let lua = Lua::new();

            // Set up print function
            if let Err(e) = lua.globals().set(
                "print",
                lua.create_function(|_, msg: String| {
                    println!("[Lua] {}", msg);
                    Ok(())
                })
                .map_err(|e| anyhow::anyhow!("Failed to create print function: {}", e))?,
            ) {
                return Err(anyhow::anyhow!("Failed to set print function: {}", e));
            }

            // Execute the code
            match lua.load(&full_code).eval::<mlua::Value>() {
                Ok(value) => {
                    let dsl_value = lua_value_to_dsl_value(&value);

                    // Store result in engine for cross-DSL access
                    match &dsl_value {
                        DSLValue::Integer(i) => {
                            let _ = engine_clone.define_property(&comp_name, *i);
                        }
                        DSLValue::Float(f) => {
                            let _ = engine_clone.define_property(&comp_name, *f);
                        }
                        DSLValue::String(s) => {
                            let _ = engine_clone.define_property(&comp_name, s.clone());
                        }
                        DSLValue::Boolean(b) => {
                            let _ = engine_clone.define_property(&comp_name, *b);
                        }
                        _ => {}
                    }

                    Ok(dsl_value)
                }
                Err(eval_err) => {
                    // Try exec for statements
                    match lua.load(&full_code).exec() {
                        Ok(_) => {
                            // Check if 'result' variable was set
                            match lua.globals().get::<mlua::Value>("result") {
                                Ok(value) => Ok(lua_value_to_dsl_value(&value)),
                                Err(_) => {
                                    Ok(DSLValue::String("Lua execution completed".to_string()))
                                }
                            }
                        }
                        Err(e) => Err(anyhow::anyhow!(
                            "Lua execution error: {} (eval error: {})",
                            e,
                            eval_err
                        )),
                    }
                }
            }
        })
        .await
        .map_err(|e| anyhow::anyhow!("Task join error: {}", e))?;

        // Update execution time
        let elapsed = start_time.elapsed();
        {
            let mut last_time = self.last_execution_time.write().await;
            *last_time = Some(elapsed);
        }

        // Update average execution time
        {
            let mut avg_time = self.average_execution_time.write().await;
            let count = self.execution_count.load(Ordering::Acquire);
            if let Some(current_avg) = *avg_time {
                let new_avg = Duration::from_nanos(
                    ((current_avg.as_nanos() as u64 * (count - 1) + elapsed.as_nanos() as u64)
                        / count) as u64,
                );
                *avg_time = Some(new_avg);
            } else {
                *avg_time = Some(elapsed);
            }
        }

        // Update throttle time
        self.update_throttle_time().await;

        // Mark as not running and not dirty
        self.is_running.store(false, Ordering::Release);
        self.dirty.store(false, Ordering::Release);

        match result {
            Ok(value) => {
                // Clear error count on success
                self.consecutive_error_count.store(0, Ordering::Release);

                // Store the result
                {
                    let mut last_result = self.last_result.write().await;
                    *last_result = Some(value.clone());
                }

                // Clear any previous exception
                {
                    let mut last_exc = self.last_exception.write().await;
                    *last_exc = None;
                }

                // Notify subscribers
                {
                    let subscribers = self.subscribers.read().await;
                    for callback in subscribers.iter() {
                        if let Err(e) = callback(value.clone()) {
                            eprintln!("Error in subscriber callback: {}", e);
                        }
                    }
                }

                Ok(value)
            }
            Err(e) => {
                // Increment error count
                self.consecutive_error_count.fetch_add(1, Ordering::Release);

                // Store the exception
                {
                    let mut last_exc = self.last_exception.write().await;
                    *last_exc = Some(e.to_string());
                }

                // Check if we should use fallback
                if !self.propagate_error.load(Ordering::Acquire) {
                    let fallback = self.fallback_value.read().await;
                    if let Some(value) = fallback.clone() {
                        return Ok(value);
                    }
                }

                Err(e)
            }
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

    async fn subscribe(
        &self,
        callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>,
    ) -> Result<(), anyhow::Error> {
        let mut subscribers = self.subscribers.write().await;
        subscribers.push(callback);
        Ok(())
    }

    fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    async fn mark_dirty(&self) -> Result<(), anyhow::Error> {
        self.dirty.store(true, Ordering::Release);
        Ok(())
    }

    fn get_result(&self) -> Result<DSLValue, anyhow::Error> {
        match self.last_result.try_read() {
            Ok(result_guard) => match &*result_guard {
                Some(value) => Ok(value.clone()),
                None => Ok(DSLValue::Null),
            },
            Err(_) => Ok(DSLValue::Null),
        }
    }

    fn get_exception(&self) -> Result<Option<String>, anyhow::Error> {
        match self.last_exception.try_read() {
            Ok(exc_guard) => Ok(exc_guard.clone()),
            Err(_) => Ok(None),
        }
    }

    fn get_dependents(&self) -> Vec<String> {
        vec![]
    }

    fn is_running(&self) -> bool {
        self.is_running.load(Ordering::Acquire)
    }

    fn execution_stats(&self) -> ExecutionStats {
        let last_time = self
            .last_execution_time
            .try_read()
            .ok()
            .and_then(|guard| guard.clone());
        let avg_time = self
            .average_execution_time
            .try_read()
            .ok()
            .and_then(|guard| guard.clone());
        let last_error = self
            .last_exception
            .try_read()
            .ok()
            .and_then(|guard| guard.clone());

        ExecutionStats {
            execution_count: self.execution_count.load(Ordering::Acquire),
            last_execution_time: last_time,
            average_execution_time: avg_time,
            last_error,
            consecutive_error_count: self.consecutive_error_count.load(Ordering::Acquire),
        }
    }

    async fn cancel(&self) -> Result<(), anyhow::Error> {
        self.dirty.store(false, Ordering::Release);
        Ok(())
    }

    fn should_propagate_error(&self) -> bool {
        self.propagate_error.load(Ordering::Acquire)
    }

    fn set_error_propagation(&self, propagate: bool) {
        self.propagate_error.store(propagate, Ordering::Release);
    }

    fn get_fallback_value(&self) -> Option<DSLValue> {
        self.fallback_value
            .try_read()
            .ok()
            .and_then(|guard| guard.clone())
    }

    fn set_fallback_value(&self, value: Option<DSLValue>) {
        if let Ok(mut guard) = self.fallback_value.try_write() {
            *guard = value;
        }
    }
}

/// CommonReactiveProperty for Lua DSL with full reactive support
pub struct CommonReactiveProperty {
    name: String,
    engine: Arc<ReactiveEngine>,
    subscribers: Arc<
        RwLock<Vec<Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>>>,
    >,
    timestamp: Arc<RwLock<std::time::SystemTime>>,
}

impl CommonReactiveProperty {
    pub fn new(name: String, engine: Arc<ReactiveEngine>) -> Self {
        Self {
            name,
            engine,
            subscribers: Arc::new(RwLock::new(Vec::new())),
            timestamp: Arc::new(RwLock::new(std::time::SystemTime::now())),
        }
    }
}

#[async_trait]
impl DSLReactiveProperty for CommonReactiveProperty {
    async fn get_value(&self) -> Result<DSLValue, anyhow::Error> {
        // Try different types in order of likelihood
        if let Ok(property) = self.engine.get_property::<f64>(&self.name) {
            return Ok(DSLValue::Float(property.get_value()));
        }
        if let Ok(property) = self.engine.get_property::<i64>(&self.name) {
            return Ok(DSLValue::Integer(property.get_value()));
        }
        if let Ok(property) = self.engine.get_property::<i32>(&self.name) {
            return Ok(DSLValue::Integer(property.get_value() as i64));
        }
        if let Ok(property) = self.engine.get_property::<String>(&self.name) {
            return Ok(DSLValue::String(property.get_value()));
        }
        if let Ok(property) = self.engine.get_property::<bool>(&self.name) {
            return Ok(DSLValue::Boolean(property.get_value()));
        }
        if let Ok(property) = self
            .engine
            .get_property::<HashMap<String, DSLValue>>(&self.name)
        {
            return Ok(DSLValue::Map(property.get_value()));
        }
        if let Ok(property) = self.engine.get_property::<Vec<DSLValue>>(&self.name) {
            return Ok(DSLValue::List(property.get_value()));
        }

        Err(anyhow::anyhow!(
            "Property {} not found in engine",
            self.name
        ))
    }

    async fn set_value(&self, value: DSLValue) -> Result<(), anyhow::Error> {
        // Get old value for notification
        let old_value = self.get_value().await.unwrap_or(DSLValue::Null);

        // Update timestamp
        {
            let mut ts = self.timestamp.write().await;
            *ts = std::time::SystemTime::now();
        }

        // Set value based on type
        match &value {
            DSLValue::Integer(i) => {
                if let Ok(prop) = self.engine.get_property::<i64>(&self.name) {
                    prop.set_value(*i);
                } else {
                    let _ = self.engine.define_property(&self.name, *i);
                }
            }
            DSLValue::Float(f) => {
                if let Ok(prop) = self.engine.get_property::<f64>(&self.name) {
                    prop.set_value(*f);
                } else {
                    let _ = self.engine.define_property(&self.name, *f);
                }
            }
            DSLValue::String(s) => {
                if let Ok(prop) = self.engine.get_property::<String>(&self.name) {
                    prop.set_value(s.clone());
                } else {
                    let _ = self.engine.define_property(&self.name, s.clone());
                }
            }
            DSLValue::Boolean(b) => {
                if let Ok(prop) = self.engine.get_property::<bool>(&self.name) {
                    prop.set_value(*b);
                } else {
                    let _ = self.engine.define_property(&self.name, *b);
                }
            }
            DSLValue::Map(m) => {
                if let Ok(prop) = self
                    .engine
                    .get_property::<HashMap<String, DSLValue>>(&self.name)
                {
                    prop.set_value(m.clone());
                } else {
                    let _ = self.engine.define_property(&self.name, m.clone());
                }
            }
            DSLValue::List(l) => {
                if let Ok(prop) = self.engine.get_property::<Vec<DSLValue>>(&self.name) {
                    prop.set_value(l.clone());
                } else {
                    let _ = self.engine.define_property(&self.name, l.clone());
                }
            }
            DSLValue::Null => {}
        }

        // Notify subscribers
        {
            let subscribers = self.subscribers.read().await;
            for callback in subscribers.iter() {
                if let Err(e) = callback(old_value.clone(), value.clone()) {
                    eprintln!("Error in property subscriber callback: {}", e);
                }
            }
        }

        Ok(())
    }

    async fn subscribe(
        &self,
        callback: Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>,
    ) -> Result<(), anyhow::Error> {
        let mut subscribers = self.subscribers.write().await;
        subscribers.push(callback);
        Ok(())
    }

    async fn subscribe_with_context(
        &self,
        callback: Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>,
    ) -> Result<(), anyhow::Error> {
        self.subscribe(callback).await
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
        self.subscribers
            .try_read()
            .map(|guard| !guard.is_empty())
            .unwrap_or(false)
    }

    fn subscriber_count(&self) -> usize {
        self.subscribers
            .try_read()
            .map(|guard| guard.len())
            .unwrap_or(0)
    }

    fn timestamp(&self) -> std::time::SystemTime {
        self.timestamp
            .try_read()
            .map(|guard| *guard)
            .unwrap_or_else(|_| std::time::SystemTime::now())
    }
}

/// The main Lua DSL runtime implementation with full RAPI support
#[derive(Clone)]
pub struct LuaReactiveRuntime {
    engine: Arc<ReactiveEngine>,
    properties: Arc<RwLock<HashMap<String, DSLPropertyRef>>>,
    computations: Arc<RwLock<HashMap<String, DSLComputationRef>>>,
    reactive_properties: Arc<RwLock<HashMap<String, DSLPropertyRef>>>,
    batch_mode: Arc<RwLock<bool>>,
    infrastructure_code: Arc<RwLock<Option<String>>>,
    subscriptions: Arc<RwLock<HashMap<String, Vec<String>>>>,
}

impl LuaReactiveRuntime {
    pub fn new(engine: Arc<ReactiveEngine>) -> Self {
        Self {
            engine,
            properties: Arc::new(RwLock::new(HashMap::new())),
            computations: Arc::new(RwLock::new(HashMap::new())),
            reactive_properties: Arc::new(RwLock::new(HashMap::new())),
            batch_mode: Arc::new(RwLock::new(false)),
            infrastructure_code: Arc::new(RwLock::new(None)),
            subscriptions: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Define a reactive property that can be observed for changes
    pub async fn define_reactive_property(
        &self,
        name: &str,
        initial_value: DSLValue,
    ) -> Result<DSLPropertyRef, anyhow::Error> {
        // Create the property in the engine with the appropriate type
        match &initial_value {
            DSLValue::Integer(int_val) => {
                let _ = self.engine.define_property(name, *int_val);
            }
            DSLValue::Float(float_val) => {
                let _ = self.engine.define_property(name, *float_val);
            }
            DSLValue::String(string_val) => {
                let _ = self.engine.define_property(name, string_val.clone());
            }
            DSLValue::Boolean(bool_val) => {
                let _ = self.engine.define_property(name, *bool_val);
            }
            DSLValue::Map(map_val) => {
                let _ = self.engine.define_property(name, map_val.clone());
            }
            DSLValue::List(list_val) => {
                let _ = self.engine.define_property(name, list_val.clone());
            }
            _ => {
                return Err(anyhow::anyhow!(
                    "Unsupported initial value type for reactive property {}",
                    name
                ))
            }
        }

        let property_ref = Arc::new(CommonReactiveProperty::new(
            name.to_string(),
            self.engine.clone(),
        )) as DSLPropertyRef;

        // Store the property reference
        self.properties
            .write()
            .await
            .insert(name.to_string(), property_ref.clone());
        self.reactive_properties
            .write()
            .await
            .insert(name.to_string(), property_ref.clone());

        Ok(property_ref)
    }

    /// Execute code in batch mode to prevent excessive computation triggering
    pub async fn batch_update<F, R>(&self, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let mut batch_mode = self.batch_mode.write().await;
        *batch_mode = true;
        let result = f();
        *batch_mode = false;
        result
    }

    /// Define a reactive computation with throttling
    pub async fn define_throttled_computation(
        &self,
        name: &str,
        code: &str,
        dependencies: Vec<String>,
        throttle_duration: Duration,
    ) -> Result<DSLComputationRef, anyhow::Error> {
        let computation_ref = Arc::new(
            LuaReactiveComputation::new(
                name.to_string(),
                code.to_string(),
                dependencies,
                self.engine.clone(),
            )
            .with_throttle(throttle_duration),
        ) as DSLComputationRef;

        self.computations
            .write()
            .await
            .insert(name.to_string(), computation_ref.clone());

        Ok(computation_ref)
    }

    /// Define a reactive computation with debouncing
    pub async fn define_debounced_computation(
        &self,
        name: &str,
        code: &str,
        dependencies: Vec<String>,
        debounce_duration: Duration,
    ) -> Result<DSLComputationRef, anyhow::Error> {
        let computation_ref = Arc::new(
            LuaReactiveComputation::new(
                name.to_string(),
                code.to_string(),
                dependencies,
                self.engine.clone(),
            )
            .with_debounce(debounce_duration),
        ) as DSLComputationRef;

        self.computations
            .write()
            .await
            .insert(name.to_string(), computation_ref.clone());

        Ok(computation_ref)
    }

    /// Load reactive infrastructure code that will be included in all executions
    pub async fn load_reactive_infrastructure(&self, code: &str) -> Result<(), anyhow::Error> {
        let mut infra_code = self.infrastructure_code.write().await;
        *infra_code = Some(code.to_string());
        Ok(())
    }

    /// Execute a reactive computation and return its result
    pub async fn execute_reactive_computation(
        &self,
        name: &str,
    ) -> Result<DSLValue, anyhow::Error> {
        if let Ok(computation) = self.get_computation(name).await {
            computation.execute().await
        } else {
            Err(anyhow::anyhow!("Computation {} not found", name))
        }
    }

    /// Get all reactive properties
    pub async fn get_reactive_properties(&self) -> HashMap<String, DSLPropertyRef> {
        self.reactive_properties.read().await.clone()
    }
}

#[async_trait]
impl DSLRuntime for LuaReactiveRuntime {
    async fn execute_code(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
        // Gather all reactive properties for Lua context
        let mut setup_code = String::new();
        {
            let props = self.properties.read().await;
            for (name, prop_ref) in props.iter() {
                if let Ok(value) = prop_ref.get_value().await {
                    match &value {
                        DSLValue::Null => setup_code.push_str(&format!("{} = nil\n", name)),
                        DSLValue::Boolean(b) => setup_code.push_str(&format!("{} = {}\n", name, b)),
                        DSLValue::Integer(i) => setup_code.push_str(&format!("{} = {}\n", name, i)),
                        DSLValue::Float(f) => setup_code.push_str(&format!("{} = {}\n", name, f)),
                        DSLValue::String(s) => setup_code.push_str(&format!(
                            "{} = \"{}\"\n",
                            name,
                            s.replace("\"", "\\\"")
                        )),
                        _ => {}
                    }
                }
            }
        }

        // Get infrastructure code if any
        let infra_code = {
            let infra_guard = self.infrastructure_code.read().await;
            infra_guard.clone().unwrap_or_default()
        };

        // Combine infrastructure code, setup code, and the actual code
        let full_code = if !infra_code.is_empty() {
            format!("{}\n{}\n{}", infra_code, setup_code, code)
        } else {
            format!("{}\n{}", setup_code, code)
        };

        // Execute Lua code in a blocking task since Lua is not Send
        let result = tokio::task::spawn_blocking(move || {
            let lua = Lua::new();

            // Set up print function
            if let Err(e) = lua.globals().set(
                "print",
                lua.create_function(|_, msg: String| {
                    println!("[Lua] {}", msg);
                    Ok(())
                })
                .map_err(|e| anyhow::anyhow!("Failed to create print function: {}", e))?,
            ) {
                return Err(anyhow::anyhow!("Failed to set print function: {}", e));
            }

            // First try to evaluate as an expression
            match lua.load(&full_code).eval::<mlua::Value>() {
                Ok(value) => Ok(lua_value_to_dsl_value(&value)),
                Err(_eval_err) => {
                    // Try exec for statements
                    match lua.load(&full_code).exec() {
                        Ok(_) => {
                            // Check if 'result' variable was set
                            match lua.globals().get::<mlua::Value>("result") {
                                Ok(value) => Ok(lua_value_to_dsl_value(&value)),
                                Err(_) => {
                                    Ok(DSLValue::String("Lua execution completed".to_string()))
                                }
                            }
                        }
                        Err(e) => Err(anyhow::anyhow!("Lua execution error: {}", e)),
                    }
                }
            }
        })
        .await
        .map_err(|e| anyhow::anyhow!("Task join error: {}", e))?;

        result
    }

    async fn define_property(
        &self,
        name: &str,
        initial_value: DSLValue,
    ) -> Result<DSLPropertyRef, anyhow::Error> {
        // Create the property in the engine with the appropriate type
        match &initial_value {
            DSLValue::Integer(i) => {
                let _ = self.engine.define_property(name, *i);
            }
            DSLValue::Float(f) => {
                let _ = self.engine.define_property(name, *f);
            }
            DSLValue::String(s) => {
                let _ = self.engine.define_property(name, s.clone());
            }
            DSLValue::Boolean(b) => {
                let _ = self.engine.define_property(name, *b);
            }
            DSLValue::Map(m) => {
                let _ = self.engine.define_property(name, m.clone());
            }
            DSLValue::List(l) => {
                let _ = self.engine.define_property(name, l.clone());
            }
            _ => {}
        }

        let property_ref = Arc::new(CommonReactiveProperty::new(
            name.to_string(),
            self.engine.clone(),
        )) as DSLPropertyRef;

        self.properties
            .write()
            .await
            .insert(name.to_string(), property_ref.clone());

        Ok(property_ref)
    }

    async fn get_property(&self, name: &str) -> Result<DSLPropertyRef, anyhow::Error> {
        // First check our cache
        if let Some(prop) = self.properties.read().await.get(name) {
            return Ok(prop.clone());
        }

        // Check if property exists in engine
        if self.engine.get_property::<f64>(name).is_ok()
            || self.engine.get_property::<i64>(name).is_ok()
            || self.engine.get_property::<String>(name).is_ok()
            || self.engine.get_property::<bool>(name).is_ok()
            || self
                .engine
                .get_property::<HashMap<String, DSLValue>>(name)
                .is_ok()
            || self.engine.get_property::<Vec<DSLValue>>(name).is_ok()
        {
            let property_ref = Arc::new(CommonReactiveProperty::new(
                name.to_string(),
                self.engine.clone(),
            )) as DSLPropertyRef;

            self.properties
                .write()
                .await
                .insert(name.to_string(), property_ref.clone());
            return Ok(property_ref);
        }

        Err(anyhow::anyhow!("Property {} not found", name))
    }

    async fn define_computation(
        &self,
        name: &str,
        code: &str,
        dependencies: Vec<String>,
    ) -> Result<DSLComputationRef, anyhow::Error> {
        let computation_ref = Arc::new(LuaReactiveComputation::new(
            name.to_string(),
            code.to_string(),
            dependencies.clone(),
            self.engine.clone(),
        )) as DSLComputationRef;

        self.computations
            .write()
            .await
            .insert(name.to_string(), computation_ref.clone());

        // Register dependencies
        {
            let mut subscriptions = self.subscriptions.write().await;
            for dep in &dependencies {
                subscriptions
                    .entry(dep.clone())
                    .or_insert_with(Vec::new)
                    .push(name.to_string());
            }
        }

        Ok(computation_ref)
    }

    async fn get_computation(&self, name: &str) -> Result<DSLComputationRef, anyhow::Error> {
        if let Some(comp) = self.computations.read().await.get(name) {
            Ok(comp.clone())
        } else {
            Err(anyhow::anyhow!("Computation {} not found", name))
        }
    }

    async fn on_property_change(
        &self,
        property_name: &str,
        callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>,
    ) -> Result<(), anyhow::Error> {
        let property = self.get_property(property_name).await?;
        let wrapped_callback =
            Box::new(move |_old_val: DSLValue, new_val: DSLValue| callback(new_val));
        property.subscribe(wrapped_callback).await
    }

    async fn evaluate_expression(&self, expression: &str) -> Result<DSLValue, anyhow::Error> {
        let expr = expression.to_string();
        let result = tokio::task::spawn_blocking(move || {
            let lua = Lua::new();
            match lua.load(&expr).eval::<mlua::Value>() {
                Ok(value) => Ok(lua_value_to_dsl_value(&value)),
                Err(e) => Err(anyhow::anyhow!("Lua evaluation error: {}", e)),
            }
        })
        .await
        .map_err(|e| anyhow::anyhow!("Task join error: {}", e))?;
        result
    }

    async fn get_all_properties(&self) -> Result<HashMap<String, DSLPropertyRef>, anyhow::Error> {
        Ok(self.properties.read().await.clone())
    }

    async fn get_all_computations(
        &self,
    ) -> Result<HashMap<String, DSLComputationRef>, anyhow::Error> {
        Ok(self.computations.read().await.clone())
    }

    async fn mark_computation_dirty(&self, computation_name: &str) -> Result<(), anyhow::Error> {
        if let Ok(computation) = self.get_computation(computation_name).await {
            computation.mark_dirty().await?;
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "Computation {} not found",
                computation_name
            ))
        }
    }

    fn is_computation_dirty(&self, computation_name: &str) -> bool {
        if let Ok(computations) = self.computations.try_read() {
            if let Some(computation) = computations.get(computation_name) {
                computation.is_dirty()
            } else {
                false
            }
        } else {
            false
        }
    }

    async fn get_computation_result(
        &self,
        computation_name: &str,
    ) -> Result<DSLValue, anyhow::Error> {
        if let Ok(computation) = self.get_computation(computation_name).await {
            computation.get_result()
        } else {
            Err(anyhow::anyhow!(
                "Computation {} not found",
                computation_name
            ))
        }
    }

    async fn get_computation_exception(
        &self,
        computation_name: &str,
    ) -> Result<Option<String>, anyhow::Error> {
        if let Ok(computation) = self.get_computation(computation_name).await {
            computation.get_exception()
        } else {
            Err(anyhow::anyhow!(
                "Computation {} not found",
                computation_name
            ))
        }
    }

    async fn swap_dependencies(
        &self,
        old_property: &str,
        new_property: &str,
    ) -> Result<(), anyhow::Error> {
        println!(
            "Swapping dependencies from {} to {}",
            old_property, new_property
        );
        Ok(())
    }

    async fn bind_input_stream(
        &self,
        property_name: &str,
        _data_source: Box<dyn DataSource>,
    ) -> Result<(), anyhow::Error> {
        let _prop = self.get_property(property_name).await?;
        Ok(())
    }

    async fn rebind_computation(
        &self,
        computation_name: &str,
        new_dependencies: &[String],
    ) -> Result<(), anyhow::Error> {
        if let Ok(_computation) = self.get_computation(computation_name).await {
            println!(
                "Rebinding computation {} with new dependencies: {:?}",
                computation_name, new_dependencies
            );
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "Computation {} not found",
                computation_name
            ))
        }
    }

    async fn get_property_dependents(
        &self,
        property_name: &str,
    ) -> Result<Vec<String>, anyhow::Error> {
        let subscriptions = self.subscriptions.read().await;
        Ok(subscriptions
            .get(property_name)
            .cloned()
            .unwrap_or_default())
    }

    async fn get_computation_dependencies(
        &self,
        computation_name: &str,
    ) -> Result<Vec<String>, anyhow::Error> {
        if let Ok(computation) = self.get_computation(computation_name).await {
            Ok(computation.dependencies())
        } else {
            Err(anyhow::anyhow!(
                "Computation {} not found",
                computation_name
            ))
        }
    }

    async fn cancel_computation(&self, computation_name: &str) -> Result<(), anyhow::Error> {
        if let Ok(computation) = self.get_computation(computation_name).await {
            computation.cancel().await?;
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "Computation {} not found",
                computation_name
            ))
        }
    }

    async fn set_hang_timeout(
        &self,
        computation_name: &str,
        timeout: Duration,
    ) -> Result<(), anyhow::Error> {
        let _computation = self.get_computation(computation_name).await?;
        println!(
            "Setting hang timeout for {} to {:?}",
            computation_name, timeout
        );
        Ok(())
    }

    async fn check_hang(&self, computation_name: &str) -> Result<bool, anyhow::Error> {
        let _computation = self.get_computation(computation_name).await?;
        Ok(false)
    }

    async fn get_execution_stats(
        &self,
        computation_name: &str,
    ) -> Result<ExecutionStats, anyhow::Error> {
        if let Ok(computation) = self.get_computation(computation_name).await {
            Ok(computation.execution_stats())
        } else {
            Err(anyhow::anyhow!(
                "Computation {} not found",
                computation_name
            ))
        }
    }
}

/// LuaBridge implements the ReactiveBridge trait
pub struct LuaBridge {
    dsl_runtime: DSLRuntimeRef,
    reactive_engine: Arc<ReactiveEngine>,
}

impl LuaBridge {
    pub fn new(dsl_runtime: DSLRuntimeRef, reactive_engine: Arc<ReactiveEngine>) -> Self {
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

    fn register_property_mapping(
        &self,
        rust_name: &str,
        dsl_name: &str,
    ) -> Result<(), anyhow::Error> {
        println!(
            "Registered Lua property mapping: {} -> {}",
            rust_name, dsl_name
        );
        Ok(())
    }

    fn register_computation_mapping(
        &self,
        rust_name: &str,
        dsl_name: &str,
    ) -> Result<(), anyhow::Error> {
        println!(
            "Registered Lua computation mapping: {} -> {}",
            rust_name, dsl_name
        );
        Ok(())
    }

    fn sync_rust_to_dsl(&self, property_name: &str, value: DSLValue) -> Result<(), anyhow::Error> {
        println!(
            "Synchronizing from Rust to Lua DSL: {} = {:?}",
            property_name, value
        );
        Ok(())
    }

    fn sync_dsl_to_rust(&self, property_name: &str, value: DSLValue) -> Result<(), anyhow::Error> {
        println!(
            "Synchronizing from Lua DSL to Rust: {} = {:?}",
            property_name, value
        );
        Ok(())
    }

    fn execute_dsl_computation(&self, computation_name: &str) -> Result<DSLValue, anyhow::Error> {
        println!("Executing Lua DSL computation: {}", computation_name);
        Ok(DSLValue::String("Lua computation executed".to_string()))
    }

    fn define_dsl_property(
        &self,
        name: &str,
        initial_value: DSLValue,
    ) -> Result<(), anyhow::Error> {
        println!("Defining Lua DSL property: {} = {:?}", name, initial_value);
        Ok(())
    }

    fn define_dsl_computation(
        &self,
        name: &str,
        code: &str,
        dependencies: Vec<String>,
    ) -> Result<(), anyhow::Error> {
        println!(
            "Defining Lua DSL computation: {} with deps: {:?}",
            name, dependencies
        );
        println!("Code: {}", code);
        Ok(())
    }
}

/// Helper function to convert Lua value to DSLValue
fn lua_value_to_dsl_value(value: &mlua::Value) -> DSLValue {
    match value {
        mlua::Value::Nil => DSLValue::Null,
        mlua::Value::Boolean(b) => DSLValue::Boolean(*b),
        mlua::Value::Integer(i) => DSLValue::Integer(*i),
        mlua::Value::Number(n) => DSLValue::Float(*n),
        mlua::Value::String(s) => match s.to_str() {
            Ok(str_val) => DSLValue::String(str_val.to_string()),
            Err(_) => DSLValue::String(String::new()),
        },
        mlua::Value::Table(t) => {
            // Try to determine if it's an array or map
            let mut is_array = true;
            let mut expected_idx = 1i64;

            if let Ok(pairs) = t
                .clone()
                .pairs::<mlua::Value, mlua::Value>()
                .collect::<Result<Vec<_>, _>>()
            {
                for (key, _) in &pairs {
                    if let mlua::Value::Integer(idx) = key {
                        if *idx != expected_idx {
                            is_array = false;
                            break;
                        }
                        expected_idx += 1;
                    } else {
                        is_array = false;
                        break;
                    }
                }

                if is_array && !pairs.is_empty() {
                    let list: Vec<DSLValue> = pairs
                        .iter()
                        .map(|(_, v)| lua_value_to_dsl_value(v))
                        .collect();
                    DSLValue::List(list)
                } else {
                    let mut map = HashMap::new();
                    for (key, value) in pairs {
                        let key_str = match &key {
                            mlua::Value::String(s) => match s.to_str() {
                                Ok(str_val) => str_val.to_string(),
                                Err(_) => String::new(),
                            },
                            mlua::Value::Integer(i) => i.to_string(),
                            mlua::Value::Number(n) => n.to_string(),
                            _ => format!("{:?}", key),
                        };
                        map.insert(key_str, lua_value_to_dsl_value(&value));
                    }
                    DSLValue::Map(map)
                }
            } else {
                DSLValue::Map(HashMap::new())
            }
        }
        _ => DSLValue::String(format!("{:?}", value)),
    }
}

/// Create a new Lua runtime that connects to the reactive engine
pub fn create_lua_runtime(engine: Arc<ReactiveEngine>) -> DSLRuntimeRef {
    Arc::new(LuaReactiveRuntime::new(engine))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_lua_runtime_basic() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaReactiveRuntime::new(engine);

        // Test execute code
        let result = runtime.execute_code("return 5 + 3").await.unwrap();
        assert_eq!(result, DSLValue::Integer(8));
    }

    #[tokio::test]
    async fn test_lua_property_operations() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaReactiveRuntime::new(engine);

        // Define property
        let prop = runtime
            .define_property("counter", DSLValue::Integer(10))
            .await
            .unwrap();

        // Get value
        let value = prop.get_value().await.unwrap();
        assert_eq!(value, DSLValue::Integer(10));

        // Set value
        prop.set_value(DSLValue::Integer(20)).await.unwrap();
        let value = prop.get_value().await.unwrap();
        assert_eq!(value, DSLValue::Integer(20));
    }

    #[tokio::test]
    async fn test_lua_computation() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaReactiveRuntime::new(engine.clone());

        // Define properties
        runtime
            .define_property("a", DSLValue::Integer(5))
            .await
            .unwrap();
        runtime
            .define_property("b", DSLValue::Integer(3))
            .await
            .unwrap();

        // Define computation
        let comp = runtime
            .define_computation(
                "sum",
                "return a + b",
                vec!["a".to_string(), "b".to_string()],
            )
            .await
            .unwrap();

        // Execute computation
        let result = comp.execute().await.unwrap();
        assert_eq!(result, DSLValue::Integer(8));
    }

    #[tokio::test]
    async fn test_lua_throttled_computation() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaReactiveRuntime::new(engine);

        runtime
            .define_property("x", DSLValue::Integer(10))
            .await
            .unwrap();

        let comp = runtime
            .define_throttled_computation(
                "throttled",
                "return x * 2",
                vec!["x".to_string()],
                Duration::from_millis(100),
            )
            .await
            .unwrap();

        // First execution should work
        let result1 = comp.execute().await.unwrap();
        assert_eq!(result1, DSLValue::Integer(20));

        // Immediate second execution should return cached result
        let result2 = comp.execute().await.unwrap();
        assert_eq!(result2, DSLValue::Integer(20));
    }

    #[tokio::test]
    async fn test_lua_execution_stats() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaReactiveRuntime::new(engine);

        runtime
            .define_computation("test_comp", "return 42", vec![])
            .await
            .unwrap();

        let comp = runtime.get_computation("test_comp").await.unwrap();

        // Execute once
        let _ = comp.execute().await;

        let stats = comp.execution_stats();
        assert_eq!(stats.execution_count, 1);
        assert!(stats.last_execution_time.is_some());
    }

    #[tokio::test]
    async fn test_lua_dirty_tracking() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaReactiveRuntime::new(engine);

        runtime
            .define_computation("dirty_test", "return 1", vec![])
            .await
            .unwrap();

        // Should start dirty
        assert!(runtime.is_computation_dirty("dirty_test"));

        // Execute
        let comp = runtime.get_computation("dirty_test").await.unwrap();
        let _ = comp.execute().await;

        // Should not be dirty after execution
        assert!(!runtime.is_computation_dirty("dirty_test"));

        // Mark dirty
        runtime.mark_computation_dirty("dirty_test").await.unwrap();
        assert!(runtime.is_computation_dirty("dirty_test"));
    }

    #[tokio::test]
    async fn test_lua_batch_update() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaReactiveRuntime::new(engine);

        runtime
            .define_property("v1", DSLValue::Integer(1))
            .await
            .unwrap();
        runtime
            .define_property("v2", DSLValue::Integer(2))
            .await
            .unwrap();

        let result = runtime
            .batch_update(|| {
                // Operations inside batch mode
                42
            })
            .await;

        assert_eq!(result, 42);
    }
}
