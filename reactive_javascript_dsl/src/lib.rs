use async_trait::async_trait;
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

use cross_dsl_bindings::DSLFunctionRegistry;
use reactive_dsl_traits::*;
use reactive_trio::{
    computation::{anyvalue_from, Computation},
    ReactiveEngine,
};

// JavaScript-related imports for quick-js
use quick_js::{Context, JsValue as QuickJsValue};

/// JavaScriptReactiveComputation implements the DSLReactiveComputation trait for JavaScript DSL
#[allow(dead_code)]
pub struct JavaScriptReactiveComputation {
    name: String,
    code: String,
    dependencies: Vec<String>,
    engine: Arc<ReactiveEngine>,
    throttle_duration: Option<Duration>,
    debounce_duration: Option<Duration>,
    propagate_error: Arc<AtomicBool>,
    // Error handling and fallback fields
    fallback_value: Arc<RwLock<Option<DSLValue>>>,
    is_dirty_flag: Arc<AtomicBool>,
    last_result: Arc<RwLock<Option<DSLValue>>>,
    last_exception: Arc<RwLock<Option<String>>>,
    execution_count: Arc<AtomicU64>,
    last_execution_time: Arc<RwLock<Option<Duration>>>,
    average_execution_time: Arc<RwLock<Option<Duration>>>,
    consecutive_error_count: Arc<AtomicU32>,
    is_running: Arc<AtomicBool>,
    subscribers: Arc<RwLock<Vec<Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>>>>,
    last_throttle_time: Arc<RwLock<Option<std::time::Instant>>>,
}

impl JavaScriptReactiveComputation {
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
            is_dirty_flag: Arc::new(AtomicBool::new(true)),
            last_result: Arc::new(RwLock::new(None)),
            last_exception: Arc::new(RwLock::new(None)),
            execution_count: Arc::new(AtomicU64::new(0)),
            last_execution_time: Arc::new(RwLock::new(None)),
            average_execution_time: Arc::new(RwLock::new(None)),
            consecutive_error_count: Arc::new(AtomicU32::new(0)),
            is_running: Arc::new(AtomicBool::new(false)),
            subscribers: Arc::new(RwLock::new(Vec::new())),
            last_throttle_time: Arc::new(RwLock::new(None)),
        }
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
        *last_time = Some(std::time::Instant::now());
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
}

#[async_trait]
impl DSLReactiveComputation for JavaScriptReactiveComputation {
    async fn execute(&self) -> Result<DSLValue, anyhow::Error> {
        // Check throttling
        if self.should_throttle().await {
            let last_result = self.last_result.read().await;
            if let Some(result) = last_result.clone() {
                return Ok(result);
            }
            return Ok(DSLValue::Null);
        }

        // Mark as running
        self.is_running.store(true, Ordering::Release);
        let start_time = std::time::Instant::now();

        // Increment execution count
        self.execution_count.fetch_add(1, Ordering::Release);

        // Clear previous exception
        {
            let mut exc = self.last_exception.write().await;
            *exc = None;
        }

        // Set up dependencies as variables for JavaScript context
        let mut setup_code = String::new();
        for dep in &self.dependencies {
            // Try to get the property value and set it in JS context
            // Try different types in order of likelihood
            if let Ok(prop) = self.engine.get_property::<i64>(dep) {
                let value = prop.get_value();
                setup_code.push_str(&format!("var {} = {};\n", dep, value));
            } else if let Ok(prop) = self.engine.get_property::<f64>(dep) {
                let value = prop.get_value();
                setup_code.push_str(&format!("var {} = {};\n", dep, value));
            } else if let Ok(prop) = self.engine.get_property::<i32>(dep) {
                let value = prop.get_value();
                setup_code.push_str(&format!("var {} = {};\n", dep, value));
            } else if let Ok(prop) = self.engine.get_property::<String>(dep) {
                let value = prop.get_value();
                setup_code.push_str(&format!(
                    "var {} = \"{}\";\n",
                    dep,
                    value.replace("\"", "\\\"")
                ));
            } else if let Ok(prop) = self.engine.get_property::<bool>(dep) {
                let value = prop.get_value();
                setup_code.push_str(&format!(
                    "var {} = {};\n",
                    dep,
                    if value { "true" } else { "false" }
                ));
            } else {
                // If dependency is not found, set it to null to avoid reference errors
                setup_code.push_str(&format!("var {} = null;\n", dep));
            }
        }

        // Add console.log functionality that maps to Rust logging
        let console_code = r#"
var console = {
    log: function(...args) {
        var message = args.map(arg => {
            if (typeof arg === 'object' && arg !== null) {
                try { return JSON.stringify(arg); } catch (e) { return '[object Object]'; }
            }
            return String(arg);
        }).join(' ');
        return message;
    },
    error: function(...args) { return 'ERROR: ' + args.map(arg => String(arg)).join(' '); },
    warn: function(...args) { return 'WARN: ' + args.map(arg => String(arg)).join(' '); },
    info: function(...args) { return 'INFO: ' + args.map(arg => String(arg)).join(' '); }
};
"#;

        // Combine console code, setup code, and the computation code
        let full_code = format!("{}\n{}\n{}", console_code, setup_code, self.code);
        let comp_name = self.name.clone();
        let engine_clone = self.engine.clone();

        // Execute JavaScript synchronously in this block (Context is not Send)
        // All JS execution must complete before any .await calls
        let dsl_result: Result<DSLValue, anyhow::Error> = {
            let ctx = Context::new()?;

            // Evaluate the JavaScript code
            let result = ctx.eval(&full_code).map_err(|e| {
                anyhow::anyhow!(
                    "JavaScript execution error in computation '{}': {:?}",
                    comp_name,
                    e
                )
            })?;

            // Convert the result to DSLValue
            let dsl_value = match result {
                QuickJsValue::Null | QuickJsValue::Undefined => DSLValue::Null,
                QuickJsValue::Bool(b) => DSLValue::Boolean(b),
                QuickJsValue::Int(i) => DSLValue::Integer(i as i64),
                QuickJsValue::Float(f) => DSLValue::Float(f),
                QuickJsValue::String(s) => DSLValue::String(s),
                QuickJsValue::Array(vec) => {
                    let mut arr_result = Vec::new();
                    for item in vec {
                        match item {
                            QuickJsValue::Null | QuickJsValue::Undefined => {
                                arr_result.push(DSLValue::Null)
                            }
                            QuickJsValue::Bool(b) => arr_result.push(DSLValue::Boolean(b)),
                            QuickJsValue::Int(i) => arr_result.push(DSLValue::Integer(i as i64)),
                            QuickJsValue::Float(f) => arr_result.push(DSLValue::Float(f)),
                            QuickJsValue::String(s) => arr_result.push(DSLValue::String(s)),
                            _ => arr_result
                                .push(DSLValue::String("unsupported_array_item".to_string())),
                        }
                    }
                    DSLValue::List(arr_result)
                }
                QuickJsValue::Object(map) => {
                    let mut map_result = HashMap::new();
                    for (key, value) in map {
                        match value {
                            QuickJsValue::Null | QuickJsValue::Undefined => {
                                map_result.insert(key, DSLValue::Null);
                            }
                            QuickJsValue::Bool(b) => {
                                map_result.insert(key, DSLValue::Boolean(b));
                            }
                            QuickJsValue::Int(i) => {
                                map_result.insert(key, DSLValue::Integer(i as i64));
                            }
                            QuickJsValue::Float(f) => {
                                map_result.insert(key, DSLValue::Float(f));
                            }
                            QuickJsValue::String(s) => {
                                map_result.insert(key, DSLValue::String(s));
                            }
                            _ => {
                                map_result.insert(
                                    key,
                                    DSLValue::String("unsupported_object_value".to_string()),
                                );
                            }
                        }
                    }
                    DSLValue::Map(map_result)
                }
                _ => DSLValue::String(format!("JS Result of {}", comp_name)),
            };

            // Store the result in the engine for other DSLs to access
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
                _ => {
                    if let Ok(json) = serde_json::to_string(&dsl_value) {
                        let _ = engine_clone.define_property(&comp_name, json);
                    }
                }
            }

            Ok(dsl_value)
        }; // Context is dropped here, before any .await calls

        // Now we can safely use async operations
        let dsl_result = dsl_result?;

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
        self.is_dirty_flag.store(false, Ordering::Release);

        // Clear error count on success
        self.consecutive_error_count.store(0, Ordering::Release);

        // Store the result
        {
            let mut last_result = self.last_result.write().await;
            *last_result = Some(dsl_result.clone());
        }

        // Notify subscribers
        {
            let subscribers = self.subscribers.read().await;
            for callback in subscribers.iter() {
                if let Err(e) = callback(dsl_result.clone()) {
                    eprintln!("Error in JS computation subscriber callback: {}", e);
                }
            }
        }

        Ok(dsl_result)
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
        self.is_dirty_flag.load(Ordering::Acquire)
    }

    async fn mark_dirty(&self) -> Result<(), anyhow::Error> {
        self.is_dirty_flag.store(true, Ordering::Release);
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
        // Dependents tracking would require runtime support
        // Return empty for now - could be enhanced with a dependents registry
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
        self.is_dirty_flag.store(false, Ordering::Release);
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

// JavaScript Runtime - Enhanced to properly integrate with reactive engine
#[derive(Clone)]
pub struct JavaScriptRuntime {
    engine: Arc<ReactiveEngine>,
    properties: Arc<RwLock<HashMap<String, DSLPropertyRef>>>,
    computations: Arc<RwLock<HashMap<String, DSLComputationRef>>>,
    reactive_properties: Arc<RwLock<HashMap<String, DSLPropertyRef>>>,
    batch_mode: Arc<RwLock<bool>>,
    // For tracking reactive subscriptions
    subscriptions: Arc<RwLock<HashMap<String, Vec<String>>>>, // property -> [computation names]
    // Store loaded infrastructure code to include in each execution
    infrastructure_code: Arc<RwLock<Option<String>>>,
    // Cross-DSL function registry
    #[allow(dead_code)]
    function_registry: Arc<DSLFunctionRegistry>,
}

impl JavaScriptRuntime {
    pub fn new(engine: Arc<ReactiveEngine>) -> Result<Self, anyhow::Error> {
        Ok(Self {
            engine,
            properties: Arc::new(RwLock::new(HashMap::new())),
            computations: Arc::new(RwLock::new(HashMap::new())),
            reactive_properties: Arc::new(RwLock::new(HashMap::new())),
            batch_mode: Arc::new(RwLock::new(false)),
            subscriptions: Arc::new(RwLock::new(HashMap::new())),
            infrastructure_code: Arc::new(RwLock::new(None)),
            function_registry: Arc::new(DSLFunctionRegistry::new()),
        })
    }

    /// Define a reactive property that can be observed for changes
    pub async fn define_reactive_property(
        &self,
        name: &str,
        initial_value: DSLValue,
    ) -> Result<DSLPropertyRef, anyhow::Error> {
        // First create the property in the engine with the appropriate type
        match &initial_value {
            DSLValue::Integer(int_val) => {
                let _prop = self.engine.define_property(name, *int_val);
            }
            DSLValue::Float(float_val) => {
                let _prop = self.engine.define_property(name, *float_val);
            }
            DSLValue::String(string_val) => {
                let _prop = self.engine.define_property(name, string_val.clone());
            }
            DSLValue::Boolean(bool_val) => {
                let _prop = self.engine.define_property(name, *bool_val);
            }
            _ => {
                return Err(anyhow::anyhow!(
                    "Unsupported initial value type for reactive property {}",
                    name
                ));
            }
        }

        let property_ref = Arc::new(CommonReactiveProperty::new(
            name.to_string(),
            self.engine.clone(),
        )) as DSLPropertyRef;

        // Store the property reference in both regular and reactive property maps
        self.properties
            .write()
            .await
            .insert(name.to_string(), property_ref.clone());
        self.reactive_properties
            .write()
            .await
            .insert(name.to_string(), property_ref.clone());

        // Set the initial value
        property_ref.set_value(initial_value).await?;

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

    #[allow(dead_code)]
    fn dsl_value_to_json(&self, value: DSLValue) -> Result<JsonValue, anyhow::Error> {
        match value {
            DSLValue::Null => Ok(JsonValue::Null),
            DSLValue::Boolean(b) => Ok(JsonValue::Bool(b)),
            DSLValue::Integer(i) => Ok(JsonValue::Number(i.into())),
            DSLValue::Float(f) => Ok(JsonValue::Number(
                serde_json::Number::from_f64(f)
                    .unwrap_or_else(|| serde_json::Number::from_f64(0.0).unwrap()),
            )),
            DSLValue::String(s) => Ok(JsonValue::String(s)),
            DSLValue::List(list) => {
                let json_list: Result<Vec<JsonValue>, _> = list
                    .into_iter()
                    .map(|v| self.dsl_value_to_json(v))
                    .collect();
                Ok(JsonValue::Array(json_list?))
            }
            DSLValue::Map(map) => {
                let mut json_map = serde_json::Map::new();
                for (k, v) in map {
                    json_map.insert(k, self.dsl_value_to_json(v)?);
                }
                Ok(JsonValue::Object(json_map))
            }
        }
    }

    #[allow(dead_code)]
    fn json_to_dsl_value(&self, json: JsonValue) -> Result<DSLValue, anyhow::Error> {
        match json {
            JsonValue::Null => Ok(DSLValue::Null),
            JsonValue::Bool(b) => Ok(DSLValue::Boolean(b)),
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(DSLValue::Integer(i))
                } else if let Some(f) = n.as_f64() {
                    Ok(DSLValue::Float(f))
                } else {
                    Ok(DSLValue::Float(0.0)) // fallback
                }
            }
            JsonValue::String(s) => Ok(DSLValue::String(s)),
            JsonValue::Array(arr) => {
                let dsl_list: Result<Vec<DSLValue>, _> =
                    arr.into_iter().map(|v| self.json_to_dsl_value(v)).collect();
                Ok(DSLValue::List(dsl_list?))
            }
            JsonValue::Object(obj) => {
                let mut dsl_map = HashMap::new();
                for (k, v) in obj {
                    dsl_map.insert(k, self.json_to_dsl_value(v)?);
                }
                Ok(DSLValue::Map(dsl_map))
            }
        }
    }

    /// Helper to convert quick-js::JsValue to DSLValue
    fn js_value_to_dsl_value(
        &self,
        _ctx: &Context,
        js_value: QuickJsValue,
    ) -> Result<DSLValue, anyhow::Error> {
        match js_value {
            QuickJsValue::Null | QuickJsValue::Undefined => Ok(DSLValue::Null),
            QuickJsValue::Bool(b) => Ok(DSLValue::Boolean(b)),
            QuickJsValue::Int(i) => Ok(DSLValue::Integer(i as i64)),
            QuickJsValue::Float(f) => Ok(DSLValue::Float(f)),
            QuickJsValue::String(s) => Ok(DSLValue::String(s)),
            QuickJsValue::Array(vec) => {
                let mut result = Vec::new();
                for item in vec {
                    result.push(self.js_value_to_dsl_value(_ctx, item)?);
                }
                Ok(DSLValue::List(result))
            }
            QuickJsValue::Object(map) => {
                let mut result = HashMap::new();
                for (key, value) in map {
                    result.insert(key, self.js_value_to_dsl_value(_ctx, value)?);
                }
                Ok(DSLValue::Map(result))
            }
            _ => Ok(DSLValue::String("unsupported_js_value".to_string())),
        }
    }

    /// Helper to convert DSLValue to quick-js::JsValue
    #[allow(dead_code)]
    fn dsl_value_to_js_value(&self, value: &DSLValue) -> Result<QuickJsValue, anyhow::Error> {
        Ok(match value {
            DSLValue::Null => QuickJsValue::Null,
            DSLValue::Boolean(b) => QuickJsValue::Bool(*b),
            DSLValue::Integer(i) => QuickJsValue::Int(*i as i32), // QuickJS uses i32
            DSLValue::Float(f) => QuickJsValue::Float(*f),
            DSLValue::String(s) => QuickJsValue::String(s.clone()),
            DSLValue::List(list) => {
                let mut js_list = Vec::new();
                for item in list {
                    js_list.push(self.dsl_value_to_js_value(item)?);
                }
                QuickJsValue::Array(js_list)
            }
            DSLValue::Map(map) => {
                let mut js_map = std::collections::HashMap::new(); // Use HashMap to match QuickJS expectation
                for (key, value) in map {
                    js_map.insert(key.clone(), self.dsl_value_to_js_value(value)?);
                }
                QuickJsValue::Object(js_map)
            }
        })
    }

    /// Helper to convert quick-js::JsValue to string representation
    fn js_value_to_string(&self, value: &QuickJsValue) -> Result<String, anyhow::Error> {
        Ok(match value {
            QuickJsValue::Null => "null".to_string(),
            QuickJsValue::Undefined => "undefined".to_string(),
            QuickJsValue::Bool(b) => b.to_string(),
            QuickJsValue::Int(i) => i.to_string(),
            QuickJsValue::Float(f) => f.to_string(),
            QuickJsValue::String(s) => format!("\"{}\"", s.replace("\"", "\\\"")), // Properly escape quotes
            QuickJsValue::Array(arr) => {
                let items: Result<Vec<String>, _> =
                    arr.iter().map(|v| self.js_value_to_string(v)).collect();
                format!("[{}]", items?.join(", "))
            }
            QuickJsValue::Object(_) => "object".to_string(), // For now, just return "object" for complex objects
            _ => "unknown".to_string(),                      // Catch-all for other types
        })
    }
}

#[async_trait]
impl DSLRuntime for JavaScriptRuntime {
    async fn execute_code(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
        // First, get the reactive properties to include in the execution
        let mut setup_code = String::new();
        {
            let props = self.properties.read().await;
            for (name, prop_ref) in props.iter() {
                if let Ok(value) = prop_ref.get_value().await {
                    let js_value = self.dsl_value_to_js_value(&value)?;
                    // Set the property in the JavaScript context
                    // Note: quick-js doesn't have a direct way to set global variables
                    // so we'll use eval to define them
                    if let Ok(js_str) = self.js_value_to_string(&js_value) {
                        setup_code.push_str(&format!(
                            "var {} = {};
",
                            name, js_str
                        ));
                    }
                }
            }
        }

        // Get infrastructure code if any
        let infra_code = {
            let infra_guard = self.infrastructure_code.read().await;
            infra_guard.clone().unwrap_or_default()
        };

        // Add console.log functionality that maps to Rust logging
        let console_code = r#"
// Add console.log functionality that maps to Rust logging
var console = {
    log: function(...args) {
        // In the current implementation, we'll just collect the arguments
        // The actual logging happens through Rust's logging system if needed
        var message = args.map(arg => {
            if (typeof arg === 'object' && arg !== null) {
                try {
                    return JSON.stringify(arg);
                } catch (e) {
                    return '[object Object]';
                }
            }
            return String(arg);
        }).join(' ');

        // For now we'll just return the formatted message as a side effect
        // In a more advanced implementation, we could send this to Rust logging
        return message;
    },
    error: function(...args) {
        var message = 'ERROR: ' + args.map(arg => String(arg)).join(' ');
        return message;
    },
    warn: function(...args) {
        var message = 'WARN: ' + args.map(arg => String(arg)).join(' ');
        return message;
    },
    info: function(...args) {
        var message = 'INFO: ' + args.map(arg => String(arg)).join(' ');
        return message;
    }
};
"#;

        // Create a new context for this execution (after async operations)
        let ctx = Context::new()?;

        // Combine console code, infrastructure code, setup code, and the actual code to execute
        let full_code = if !infra_code.is_empty() {
            format!("{}\n{}\n{}\n{}", console_code, infra_code, setup_code, code)
        } else {
            format!("{}\n{}\n{}", console_code, setup_code, code)
        };

        // Evaluate the JavaScript code
        let result = ctx
            .eval(&full_code)
            .map_err(|e| anyhow::anyhow!("JavaScript execution error: {:?}", e))?;

        // Convert the result to DSLValue
        self.js_value_to_dsl_value(&ctx, result)
    }

    async fn define_property(
        &self,
        name: &str,
        initial_value: DSLValue,
    ) -> Result<DSLPropertyRef, anyhow::Error> {
        // Try to create the property with the appropriate type
        let property_ref: DSLPropertyRef = match initial_value {
            DSLValue::Integer(int_val) => {
                let _prop = self.engine.define_property(name, int_val);
                Arc::new(CommonReactiveProperty::new(
                    name.to_string(),
                    self.engine.clone(),
                )) as DSLPropertyRef
            }
            DSLValue::Float(float_val) => {
                let _prop = self.engine.define_property(name, float_val);
                Arc::new(CommonReactiveProperty::new(
                    name.to_string(),
                    self.engine.clone(),
                )) as DSLPropertyRef
            }
            DSLValue::String(string_val) => {
                let _prop = self.engine.define_property(name, string_val);
                Arc::new(CommonReactiveProperty::new(
                    name.to_string(),
                    self.engine.clone(),
                )) as DSLPropertyRef
            }
            DSLValue::Boolean(bool_val) => {
                let _prop = self.engine.define_property(name, bool_val);
                Arc::new(CommonReactiveProperty::new(
                    name.to_string(),
                    self.engine.clone(),
                )) as DSLPropertyRef
            }
            DSLValue::List(list) => {
                let _prop = self.engine.define_property(name, list);
                Arc::new(CommonReactiveProperty::new(
                    name.to_string(),
                    self.engine.clone(),
                )) as DSLPropertyRef
            }
            DSLValue::Map(map) => {
                let _prop = self.engine.define_property(name, map);
                Arc::new(CommonReactiveProperty::new(
                    name.to_string(),
                    self.engine.clone(),
                )) as DSLPropertyRef
            }
            _ => {
                return Err(anyhow::anyhow!(
                    "Unsupported initial value type for property {}",
                    name
                ));
            }
        };

        // Store the property reference
        self.properties
            .write()
            .await
            .insert(name.to_string(), property_ref.clone());

        Ok(property_ref)
    }

    async fn get_property(&self, name: &str) -> Result<DSLPropertyRef, anyhow::Error> {
        // First, check if we have a cached reference
        if let Some(prop) = self.properties.read().await.get(name) {
            return Ok(prop.clone());
        }

        // Check if the property exists in the engine
        if self.engine.get_property::<f64>(name).is_ok()
            || self.engine.get_property::<i64>(name).is_ok()
            || self.engine.get_property::<String>(name).is_ok()
            || self.engine.get_property::<bool>(name).is_ok()
            || self.engine.get_property::<Vec<DSLValue>>(name).is_ok()
            || self
                .engine
                .get_property::<HashMap<String, DSLValue>>(name)
                .is_ok()
        {
            let property_ref = Arc::new(CommonReactiveProperty::new(
                name.to_string(),
                self.engine.clone(),
            )) as DSLPropertyRef;

            // Cache the reference
            self.properties
                .write()
                .await
                .insert(name.to_string(), property_ref.clone());
            return Ok(property_ref);
        }

        Err(anyhow::anyhow!("Property {} not found ", name))
    }

    async fn define_computation(
        &self,
        name: &str,
        code: &str,
        dependencies: Vec<String>,
    ) -> Result<DSLComputationRef, anyhow::Error> {
        // Create the computation with the original code
        let computation_ref = Arc::new(JavaScriptReactiveComputation::new(
            name.to_string(),
            code.to_string(),
            dependencies.clone(),
            self.engine.clone(),
        )) as DSLComputationRef;

        // Store the computation reference
        self.computations
            .write()
            .await
            .insert(name.to_string(), computation_ref.clone());

        // Register dependencies in our subscription map
        {
            let mut subscriptions = self.subscriptions.write().await;
            for dep in &dependencies {
                subscriptions
                    .entry(dep.clone())
                    .or_insert_with(Vec::new)
                    .push(name.to_string());
            }
        }

        // Subscribe to each dependency to trigger the computation when they change
        for dep in dependencies.clone() {
            // Clone the dependencies vector to own it
            let comp_name = name.to_string();
            let comp_ref = computation_ref.clone();
            let dep_name = dep.clone(); // Clone for use outside the closure

            // Create a subscription callback that will trigger the computation
            let callback = Box::new(move |_old_value: DSLValue, new_value: DSLValue| {
                let comp_name_local = comp_name.clone();
                let comp_ref_local = comp_ref.clone();
                let dep_local = dep.clone(); // dep is now owned since we iterated over cloned vector

                println!(
                    "Dependency '{}' changed to {:?}, triggering computation '{}'",
                    dep_local, new_value, comp_name_local
                );

                // Execute the computation in the background (fire-and-forget)
                tokio::spawn(async move {
                    if let Err(e) = comp_ref_local.execute().await {
                        eprintln!("Error executing computation '{}': {}", comp_name_local, e);
                    }
                });

                Ok(())
            });

            // Subscribe to the dependency
            if let Ok(prop_ref) = self.get_property(&dep_name).await {
                // Use the cloned dep_name
                let _ = prop_ref.subscribe(callback).await;
            }
        }

        Ok(computation_ref)
    }

    async fn get_computation(&self, name: &str) -> Result<DSLComputationRef, anyhow::Error> {
        if let Some(comp) = self.computations.read().await.get(name) {
            Ok(comp.clone())
        } else {
            Err(anyhow::anyhow!("Computation {} not found ", name))
        }
    }

    async fn on_property_change(
        &self,
        property_name: &str,
        callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>,
    ) -> Result<(), anyhow::Error> {
        let property = self.get_property(property_name).await?;
        // Wrap the single-value callback to match the new (old, new) signature
        let wrapped_callback = Box::new(move |_old_val: DSLValue, new_val: DSLValue| {
            // Call the original callback with the new value only
            callback(new_val)
        });
        property.subscribe(wrapped_callback).await
    }

    async fn evaluate_expression(&self, expression: &str) -> Result<DSLValue, anyhow::Error> {
        // Create a new JavaScript context for evaluation
        let ctx = Context::new()?;

        // Evaluate the JavaScript expression
        let result = ctx
            .eval(expression)
            .map_err(|e| anyhow::anyhow!("JavaScript evaluation error: {:?}", e))?;

        // Convert the result to DSLValue
        self.js_value_to_dsl_value(&ctx, result)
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
        // Check if the computation exists in our internal map and is dirty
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
        // Update subscriptions map to swap dependencies
        let mut subscriptions = self.subscriptions.write().await;

        // Get computations that depend on old_property
        if let Some(dependent_comps) = subscriptions.remove(old_property) {
            // Add them to new_property's dependents
            subscriptions
                .entry(new_property.to_string())
                .or_insert_with(Vec::new)
                .extend(dependent_comps);
        }

        Ok(())
    }

    async fn bind_input_stream(
        &self,
        property_name: &str,
        _data_source: Box<dyn DataSource>,
    ) -> Result<(), anyhow::Error> {
        // Implementation would bind the data source to the property
        // For now, just ensure the property exists
        let _prop = self.get_property(property_name).await?;
        Ok(())
    }

    async fn rebind_computation(
        &self,
        computation_name: &str,
        new_dependencies: &[String],
    ) -> Result<(), anyhow::Error> {
        // Verify computation exists
        let _computation = self.get_computation(computation_name).await?;

        // Update subscriptions - remove old subscriptions and add new ones
        {
            let mut subscriptions = self.subscriptions.write().await;

            // Remove computation from all current dependency lists
            for (_prop, comps) in subscriptions.iter_mut() {
                comps.retain(|c| c != computation_name);
            }

            // Add computation to new dependency lists
            for dep in new_dependencies {
                subscriptions
                    .entry(dep.clone())
                    .or_insert_with(Vec::new)
                    .push(computation_name.to_string());
            }
        }

        Ok(())
    }

    async fn get_property_dependents(
        &self,
        property_name: &str,
    ) -> Result<Vec<String>, anyhow::Error> {
        // Return all computations that depend on this property from subscriptions map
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
        timeout: std::time::Duration,
    ) -> Result<(), anyhow::Error> {
        // Verify computation exists
        let _computation = self.get_computation(computation_name).await?;
        // Hang timeout tracking would require additional infrastructure
        // Log for now, could be enhanced with a timeout registry
        println!(
            "Setting hang timeout for {} to {:?}",
            computation_name, timeout
        );
        Ok(())
    }

    async fn check_hang(&self, computation_name: &str) -> Result<bool, anyhow::Error> {
        // Check if computation is running and has exceeded expected time
        let computation = self.get_computation(computation_name).await?;
        // If running, could compare against timeout - for now just check running state
        Ok(computation.is_running())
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

impl JavaScriptRuntime {
    /// Define a reactive computation with throttling
    pub async fn define_throttled_computation(
        &self,
        name: &str,
        code: &str,
        dependencies: Vec<String>,
        throttle_duration: Duration,
    ) -> Result<DSLComputationRef, anyhow::Error> {
        let computation_ref = Arc::new(
            JavaScriptReactiveComputation::new(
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
            JavaScriptReactiveComputation::new(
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

    /// Execute reactive computation in fire-and-forget mode
    pub async fn execute_reactive_computation(
        &self,
        computation_name: &str,
    ) -> Result<(), anyhow::Error> {
        if let Ok(computation) = self.get_computation(computation_name).await {
            let computation_name = computation_name.to_string();
            // Execute the computation in the background (fire-and-forget)
            tokio::spawn(async move {
                if let Err(e) = computation.execute().await {
                    eprintln!(
                        "Error in reactive computation '{}': {}",
                        computation_name, e
                    );
                }
            });
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "Computation {} not found",
                computation_name
            ))
        }
    }

    /// Get reactive properties
    pub async fn get_reactive_properties(
        &self,
    ) -> Result<HashMap<String, DSLPropertyRef>, anyhow::Error> {
        Ok(self.reactive_properties.read().await.clone())
    }

    /// Create a reactive function wrapper that automatically tracks dependencies
    pub fn reactive<F>(&self, func: F) -> JsReactiveFunction
    where
        F: Fn() -> Result<DSLValue, anyhow::Error> + Send + Sync + 'static,
    {
        JsReactiveFunction::new(func)
    }

    /// Subscribe to property changes with a callback
    pub async fn subscribe_to_property(
        &self,
        property_name: &str,
        callback: Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>,
    ) -> Result<(), anyhow::Error> {
        let property = self.get_property(property_name).await?;
        property.subscribe(callback).await
    }

    /// Define conditional reactive computation
    pub async fn define_conditional_computation(
        &self,
        name: &str,
        condition_property: &str,
        computation_code: &str,
        dependencies: Vec<String>,
    ) -> Result<DSLComputationRef, anyhow::Error> {
        let code_with_condition = format!(
            r#"
            (function() {{
                var conditionValue = {};
                if (conditionValue) {{
                    return {};
                }}
                return null;
            }})()
            "#,
            condition_property, computation_code
        );

        self.define_computation(name, &code_with_condition, dependencies)
            .await
    }

    /// Execute code with error handling
    pub async fn execute_with_error_handling(
        &self,
        code: &str,
        error_fallback: Option<DSLValue>,
    ) -> Result<DSLValue, anyhow::Error> {
        match self.execute_code(code).await {
            Ok(result) => Ok(result),
            Err(e) => {
                eprintln!("JavaScript execution error: {}", e);
                if let Some(fallback) = error_fallback {
                    Ok(fallback)
                } else {
                    Err(e)
                }
            }
        }
    }

    /// Load pure JavaScript reactive infrastructure that works without Rust engine dependencies
    pub async fn load_pure_javascript_reactive_infrastructure(
        &self,
    ) -> Result<DSLValue, anyhow::Error> {
        // Define pure JavaScript reactive infrastructure code that works entirely within JavaScript
        let pure_infrastructure_code = r#"
// Pure JavaScript reactive infrastructure without Rust dependencies

// Global storage for reactive contexts
let _currentScope = null;

// ReactiveValue class
class ReactiveValue {
    constructor(initialValue, name = null) {
        this._value = initialValue;
        this._subscribers = [];
        this._computedBy = new Set(); // Computations that depend on this value
        this._name = name || `reactive_${Math.random().toString(36).substr(2, 9)}`;
    }

    get value() {
        // Track this dependency if we're in a reactive scope
        if (_currentScope) {
            _currentScope.track(this);
        }
        return this._value;
    }

    set value(newValue) {
        const oldValue = this._value;
        this._value = newValue;

        // Notify all subscribers of the change
        for (const subscriber of this._subscribers) {
            try {
                subscriber(newValue, oldValue);
            } catch (e) {
                console.error("Error in subscriber callback:", e);
                // Ignore errors in subscriber callbacks
            }
        }

        // Trigger all computations that depend on this value
        for (const computed of this._computedBy) {
            computed._invalidate();
        }
    }

    subscribe(callback) {
        this._subscribers.push(callback);
    }

    addDependency(computed) {
        this._computedBy.add(computed);
    }
}

// ComputedValue class
class ComputedValue {
    constructor(computeFn, name = null) {
        this._computeFn = computeFn;
        this._value = null;
        this._dependencies = new Set(); // Can be ReactiveValue or ComputedValue
        this._subscribers = [];
        this._dirty = true; // Always start as dirty so evaluation happens when first accessed
        this._name = name || `computed_${Math.random().toString(36).substr(2, 9)}`;
        this._computedBy = new Set(); // Computations that depend on this computed value
    }

    get value() {
        // Track this dependency if we're in a reactive scope
        if (_currentScope) {
            _currentScope.track(this);
        }

        if (this._dirty) {
            this._evaluate();
        }
        return this._value;
    }

    _evaluate() {
        // Clear old dependencies
        for (const dep of this._dependencies) {
            if (dep._computedBy && dep._computedBy.has(this)) {
                dep._computedBy.delete(this);
            }
        }

        // Set up new tracking scope
        const oldScope = _currentScope;
        const newScope = new ReactiveScope();
        _currentScope = newScope;

        try {
            // Execute the compute function with error handling
            let result;
            try {
                result = this._computeFn();
            } catch (e) {
                // If function execution fails, return a default/error value
                console.error("Error in compute function:", e);
                result = null;
            }

            this._value = result;
            this._dirty = false;

            // Register dependencies from the tracking scope
            this._dependencies = new Set(newScope.tracked);
            for (const dep of newScope.tracked) {
                if (dep.addDependency) {
                    dep.addDependency(this);
                }
            }
        } finally {
            // Restore the previous scope
            _currentScope = oldScope;
        }
    }

    _invalidate() {
        if (!this._dirty) {
            this._dirty = true;
            // Notify all computations that depend on this computed value
            for (const computed of this._computedBy) {
                computed._invalidate();
            }
            // Notify subscribers of the change
            for (const subscriber of this._subscribers) {
                try {
                    subscriber(this._value, this._value); // Using same value for both old/new for invalidation
                } catch (e) {
                    console.error("Error in subscriber callback:", e);
                    // Ignore errors in subscriber callbacks
                }
            }
        }
    }

    addDependency(computed) {
        this._computedBy.add(computed);
    }

    subscribe(callback) {
        this._subscribers.push(callback);
    }
}

// ReactiveScope class
class ReactiveScope {
    constructor() {
        this.tracked = [];
    }

    track(reactiveValue) {
        // Check if already tracked
        if (!this.tracked.includes(reactiveValue)) {
            this.tracked.push(reactiveValue);
        }
    }
}

// Main reactive functions
function reactive(initialValue, name) {
    return new ReactiveValue(initialValue, name);
}

function ref(initialValue, name) {
    return reactive(initialValue, name);
}

function computed(computeFn, name) {
    return new ComputedValue(computeFn, name);
}

function effect(effectFn) {
    // Execute once to establish dependencies
    const comp = new ComputedValue(effectFn);

    // Subscribe to changes to re-execute
    function onChange(newVal, oldVal) {
        // Re-execute the effect when dependencies change
        try {
            effectFn();
        } catch (e) {
            console.error("Error in effect function:", e);
            // Ignore errors in effect function
        }
    }

    comp.subscribe(onChange);
    return comp;
}

// Make functions available globally
globalThis.reactive = reactive;
globalThis.ref = ref;
globalThis.computed = computed;
globalThis.effect = effect;
globalThis.ReactiveValue = ReactiveValue;
globalThis.ComputedValue = ComputedValue;
globalThis.ReactiveScope = ReactiveScope;
"#;

        // Store the infrastructure code so it's available in subsequent executions
        {
            let mut infra_guard = self.infrastructure_code.write().await;
            *infra_guard = Some(pure_infrastructure_code.to_string());
        }

        // Return success
        Ok(DSLValue::String(
            "Pure JavaScript infrastructure loaded".to_string(),
        ))
    }

    /// Load the JavaScript reactive infrastructure module that works with Rust engine
    pub async fn load_reactive_infrastructure(&self) -> Result<DSLValue, anyhow::Error> {
        // Define the JavaScript reactive infrastructure code that integrates with the Rust engine
        let infrastructure_code = r#"
// This is a version of the reactive infrastructure that connects to the Rust engine

// ReactiveValue class
class ReactiveValue {
    constructor(name, initialValue = null) {
        this._name = name;
        this._value = initialValue;
    }

    get value() {
        // Get value from Rust engine using the builtin
        const rustValue = getPropertyValue(this._name);
        this._value = rustValue;
        return this._value;
    }

    set value(newValue) {
        this._value = newValue;
        // Set value in Rust engine using the builtin
        setPropertyValue(this._name, newValue.toString());
    }

    subscribe(callback) {
        // Subscribe to changes in Rust engine
        subscribeToProperty(this._name, callback);
    }
}

// ComputedValue class
class ComputedValue {
    constructor(computeFn, dependencies = null) {
        this._computeFn = computeFn;
        this._value = null;
        this._dependencies = dependencies || [];
        this._subscribers = [];
        this._dirty = true;
        this._evaluate();
    }

    get value() {
        if (this._dirty) {
            this._evaluate();
        }
        return this._value;
    }

    _evaluate() {
        // Execute the compute function
        const result = this._computeFn();
        this._value = result;
        this._dirty = false;
    }

    _invalidate() {
        this._dirty = true;
        // Notify subscribers
        for (const callback of this._subscribers) {
            callback(this._value);
        }
    }

    subscribe(callback) {
        this._subscribers.push(callback);
    }
}

// Main reactive functions
function reactive(initialValue = null, name = null) {
    if (!name) {
        name = `reactive_${Math.random().toString(36).substr(2, 9)}`;
    }
    // Create property in Rust engine
    createReactiveProperty(name, initialValue.toString());
    return new ReactiveValue(name, initialValue);
}

function computed(computeFn) {
    const name = `computed_${Math.random().toString(36).substr(2, 9)}`;
    // Create computation in Rust engine
    createReactiveComputation(name, []); // For now, no explicit dependencies
    return new ComputedValue(computeFn);
}

function ref(initialValue = null, name = null) {
    return reactive(initialValue, name);
}

function effect(effectFn) {
    computed(effectFn);
}

// Make functions available at module level
globalThis.reactive = reactive;
globalThis.computed = computed;
globalThis.ref = ref;
globalThis.effect = effect;
globalThis.ReactiveValue = ReactiveValue;
globalThis.ComputedValue = ComputedValue;
"#;

        self.execute_code(infrastructure_code).await
    }
}

// Add a reactive function wrapper to simulate reactive function functionality
pub struct JsReactiveFunction {
    func: Box<dyn Fn() -> Result<DSLValue, anyhow::Error> + Send + Sync>,
    throttle_duration: Option<Duration>,
    debounce_duration: Option<Duration>,
    propagate_error: Arc<AtomicBool>,
    dependencies: Vec<String>, // Track dependencies for this reactive function
}

impl JsReactiveFunction {
    pub fn new<F>(func: F) -> Self
    where
        F: Fn() -> Result<DSLValue, anyhow::Error> + Send + Sync + 'static,
    {
        Self {
            func: Box::new(func),
            throttle_duration: None,
            debounce_duration: None,
            propagate_error: Arc::new(AtomicBool::new(true)),
            dependencies: Vec::new(),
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

    pub fn with_dependencies(mut self, dependencies: Vec<String>) -> Self {
        self.dependencies = dependencies;
        self
    }

    pub fn with_error_propagation(self, propagate: bool) -> Self {
        self.propagate_error.store(propagate, Ordering::Release);
        self
    }

    /// Execute the reactive function (fire-and-forget)
    pub fn execute_fire_and_forget(self: Arc<Self>) {
        tokio::spawn(async move {
            if let Err(e) = (self.func)() {
                eprintln!("Error in reactive function: {}", e);
            }
        });
    }

    /// Execute the reactive function and return result
    pub async fn execute(&self) -> Result<DSLValue, anyhow::Error> {
        (self.func)()
    }

    /// Get the dependencies for this reactive function
    pub fn get_dependencies(&self) -> &[String] {
        &self.dependencies
    }
}

/// JavaScriptBridge implements the ReactiveBridge trait
pub struct JavaScriptBridge {
    dsl_runtime: Arc<dyn DSLRuntime>,
    reactive_engine: Arc<ReactiveEngine>,
}

impl JavaScriptBridge {
    pub fn new(dsl_runtime: Arc<dyn DSLRuntime>, reactive_engine: Arc<ReactiveEngine>) -> Self {
        Self {
            dsl_runtime,
            reactive_engine,
        }
    }
}

impl ReactiveBridge for JavaScriptBridge {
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
            "Registered JavaScript property mapping: {} -> {}",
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
            "Registered JavaScript computation mapping: {} -> {}",
            rust_name, dsl_name
        );
        Ok(())
    }

    fn sync_rust_to_dsl(&self, property_name: &str, value: DSLValue) -> Result<(), anyhow::Error> {
        println!(
            "Synchronizing from Rust to JavaScript DSL: {} = {:?}",
            property_name, value
        );
        Ok(())
    }

    fn sync_dsl_to_rust(&self, property_name: &str, value: DSLValue) -> Result<(), anyhow::Error> {
        println!(
            "Synchronizing from JavaScript DSL to Rust: {} = {:?}",
            property_name, value
        );
        Ok(())
    }

    fn execute_dsl_computation(&self, computation_name: &str) -> Result<DSLValue, anyhow::Error> {
        Err(anyhow::anyhow!(
            "Cannot execute async DSL computation from sync context: {}",
            computation_name
        ))
    }

    fn define_dsl_property(
        &self,
        name: &str,
        _initial_value: DSLValue,
    ) -> Result<(), anyhow::Error> {
        Err(anyhow::anyhow!(
            "Cannot define DSL property from sync context: {}",
            name
        ))
    }

    fn define_dsl_computation(
        &self,
        name: &str,
        _code: &str,
        _dependencies: Vec<String>,
    ) -> Result<(), anyhow::Error> {
        Err(anyhow::anyhow!(
            "Cannot define DSL computation from sync context: {}",
            name
        ))
    }
}

// Common reactive property implementation that works with all DSLs
pub struct CommonReactiveProperty {
    name: String,
    engine: Arc<ReactiveEngine>,
}

impl CommonReactiveProperty {
    pub fn new(name: String, engine: Arc<ReactiveEngine>) -> Self {
        Self { name, engine }
    }

    /// Helper to convert DSLValue to a concrete type for the reactive property
    #[allow(dead_code)]
    fn dsl_value_to_concrete_type<T>(&self, value: DSLValue) -> Result<T, anyhow::Error>
    where
        T: Clone + Send + Sync + serde::Serialize + serde::de::DeserializeOwned + 'static,
    {
        let json_value = self.dsl_value_to_json(value)?;
        serde_json::from_value(json_value).map_err(|e| anyhow::anyhow!(e))
    }

    /// Helper to convert DSLValue to JSON
    #[allow(dead_code)]
    fn dsl_value_to_json(&self, value: DSLValue) -> Result<JsonValue, anyhow::Error> {
        match value {
            DSLValue::Null => Ok(JsonValue::Null),
            DSLValue::Boolean(b) => Ok(JsonValue::Bool(b)),
            DSLValue::Integer(i) => Ok(JsonValue::Number(i.into())),
            DSLValue::Float(f) => Ok(JsonValue::Number(
                serde_json::Number::from_f64(f)
                    .unwrap_or_else(|| serde_json::Number::from_f64(0.0).unwrap()),
            )),
            DSLValue::String(s) => Ok(JsonValue::String(s)),
            DSLValue::List(list) => {
                let json_list: Result<Vec<JsonValue>, _> = list
                    .into_iter()
                    .map(|v| self.dsl_value_to_json(v))
                    .collect();
                Ok(JsonValue::Array(json_list?))
            }
            DSLValue::Map(map) => {
                let mut json_map = serde_json::Map::new();
                for (k, v) in map {
                    json_map.insert(k, self.dsl_value_to_json(v)?);
                }
                Ok(JsonValue::Object(json_map))
            }
        }
    }

    /// Helper to convert JSON to DSLValue
    #[allow(dead_code)]
    fn json_to_dsl_value(&self, json: JsonValue) -> Result<DSLValue, anyhow::Error> {
        match json {
            JsonValue::Null => Ok(DSLValue::Null),
            JsonValue::Bool(b) => Ok(DSLValue::Boolean(b)),
            JsonValue::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(DSLValue::Integer(i))
                } else if let Some(f) = n.as_f64() {
                    Ok(DSLValue::Float(f))
                } else {
                    Ok(DSLValue::Float(0.0)) // fallback
                }
            }
            JsonValue::String(s) => Ok(DSLValue::String(s)),
            JsonValue::Array(arr) => {
                let dsl_list: Result<Vec<DSLValue>, _> =
                    arr.into_iter().map(|v| self.json_to_dsl_value(v)).collect();
                Ok(DSLValue::List(dsl_list?))
            }
            JsonValue::Object(obj) => {
                let mut dsl_map = HashMap::new();
                for (k, v) in obj {
                    dsl_map.insert(k, self.json_to_dsl_value(v)?);
                }
                Ok(DSLValue::Map(dsl_map))
            }
        }
    }
}

// Implement a method to convert CommonReactiveProperty to AnyReactiveProperty
impl CommonReactiveProperty {
    pub fn as_any_property(
        &self,
    ) -> Option<Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>> {
        // Check if the property exists in the underlying reactive engine
        // and return it as an AnyReactiveProperty trait object

        // Try different types to find the matching reactive property in the engine
        if let Ok(prop) = self.engine.get_property::<f64>(&self.name) {
            // We can safely cast the ReactiveProperty<f64> to AnyReactiveProperty
            return Some(Arc::new(prop.as_ref().clone())
                as Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>);
        }

        if let Ok(prop) = self.engine.get_property::<i64>(&self.name) {
            return Some(Arc::new(prop.as_ref().clone())
                as Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>);
        }

        if let Ok(prop) = self.engine.get_property::<String>(&self.name) {
            return Some(Arc::new(prop.as_ref().clone())
                as Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>);
        }

        if let Ok(prop) = self.engine.get_property::<bool>(&self.name) {
            return Some(Arc::new(prop.as_ref().clone())
                as Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>);
        }

        // Property doesn't exist in the Rust engine as a ReactiveProperty
        None
    }
}

#[async_trait]
impl DSLReactiveProperty for CommonReactiveProperty {
    async fn get_value(&self) -> Result<DSLValue, anyhow::Error> {
        // Try to get the property as a common type (f64 as default)
        match self.engine.get_property::<f64>(&self.name) {
            Ok(prop) => {
                let value = prop.get_value();
                Ok(DSLValue::Float(value))
            }
            Err(_) => {
                // If f64 doesn't work, try other types
                match self.engine.get_property::<i64>(&self.name) {
                    Ok(prop) => {
                        let value = prop.get_value();
                        Ok(DSLValue::Integer(value))
                    }
                    Err(_) => match self.engine.get_property::<String>(&self.name) {
                        Ok(prop) => {
                            let value = prop.get_value();
                            Ok(DSLValue::String(value))
                        }
                        Err(_) => match self.engine.get_property::<bool>(&self.name) {
                            Ok(prop) => {
                                let value = prop.get_value();
                                Ok(DSLValue::Boolean(value))
                            }
                            Err(_) => match self.engine.get_property::<Vec<DSLValue>>(&self.name) {
                                Ok(prop) => {
                                    let value = prop.get_value();
                                    Ok(DSLValue::List(value))
                                }
                                Err(_) => {
                                    match self
                                        .engine
                                        .get_property::<HashMap<String, DSLValue>>(&self.name)
                                    {
                                        Ok(prop) => {
                                            let value = prop.get_value();
                                            Ok(DSLValue::Map(value))
                                        }
                                        Err(_) => Err(anyhow::anyhow!(
                                            "Property {} not found or incompatible type ",
                                            self.name
                                        )),
                                    }
                                }
                            },
                        },
                    },
                }
            }
        }
    }

    async fn set_value(&self, value: DSLValue) -> Result<(), anyhow::Error> {
        // Convert DSLValue to JSON then deserialize to appropriate type
        let json_value = self.dsl_value_to_json(value)?;

        // Try to set the value as different types until one works
        if let Ok(int_val) = serde_json::from_value::<i64>(json_value.clone()) {
            if let Ok(prop) = self.engine.get_property::<i64>(&self.name) {
                prop.set_value(int_val);
                return Ok(());
            }
        }

        if let Ok(float_val) = serde_json::from_value::<f64>(json_value.clone()) {
            if let Ok(prop) = self.engine.get_property::<f64>(&self.name) {
                prop.set_value(float_val);
                return Ok(());
            }
        }

        if let Ok(string_val) = serde_json::from_value::<String>(json_value.clone()) {
            if let Ok(prop) = self.engine.get_property::<String>(&self.name) {
                prop.set_value(string_val);
                return Ok(());
            }
        }

        if let Ok(bool_val) = serde_json::from_value::<bool>(json_value.clone()) {
            if let Ok(prop) = self.engine.get_property::<bool>(&self.name) {
                prop.set_value(bool_val);
                return Ok(());
            }
        }

        // Try complex types
        // Note: We need to use json_to_dsl_value to convert back to DSLValue structure from JSON
        // because direct deserialization might not match exactly if DSLValue has custom serialization

        // Try List (Vec<DSLValue>)
        if let serde_json::Value::Array(arr) = &json_value {
            if let Ok(prop) = self.engine.get_property::<Vec<DSLValue>>(&self.name) {
                let dsl_list: Result<Vec<DSLValue>, _> = arr
                    .iter()
                    .map(|v| self.json_to_dsl_value(v.clone()))
                    .collect();
                if let Ok(list) = dsl_list {
                    prop.set_value(list);
                    return Ok(());
                }
            }
        }

        // Try Map (HashMap<String, DSLValue>)
        if let serde_json::Value::Object(obj) = &json_value {
            if let Ok(prop) = self
                .engine
                .get_property::<HashMap<String, DSLValue>>(&self.name)
            {
                let mut dsl_map = HashMap::new();
                let mut success = true;
                for (k, v) in obj {
                    match self.json_to_dsl_value(v.clone()) {
                        Ok(val) => {
                            dsl_map.insert(k.clone(), val);
                        }
                        Err(_) => {
                            success = false;
                            break;
                        }
                    }
                }
                if success {
                    prop.set_value(dsl_map);
                    return Ok(());
                }
            }
        }

        // If no type matches, try to create a new property with the value
        if let Ok(float_val) = serde_json::from_value::<f64>(json_value.clone()) {
            let _prop = self.engine.define_property(&self.name, float_val);
            return Ok(());
        }

        if let Ok(bool_val) = serde_json::from_value::<bool>(json_value.clone()) {
            let _prop = self.engine.define_property(&self.name, bool_val);
            return Ok(());
        }

        // Try creating complex properties
        if let serde_json::Value::Array(arr) = &json_value {
            let dsl_list: Result<Vec<DSLValue>, _> = arr
                .iter()
                .map(|v| self.json_to_dsl_value(v.clone()))
                .collect();
            if let Ok(list) = dsl_list {
                let _prop = self.engine.define_property(&self.name, list);
                return Ok(());
            }
        }

        if let serde_json::Value::Object(obj) = &json_value {
            let mut dsl_map = HashMap::new();
            let mut success = true;
            for (k, v) in obj {
                match self.json_to_dsl_value(v.clone()) {
                    Ok(val) => {
                        dsl_map.insert(k.clone(), val);
                    }
                    Err(_) => {
                        success = false;
                        break;
                    }
                }
            }
            if success {
                let _prop = self.engine.define_property(&self.name, dsl_map);
                return Ok(());
            }
        }

        Err(anyhow::anyhow!(
            "Unable to set value for property {}",
            self.name
        ))
    }

    async fn subscribe(
        &self,
        callback: Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>,
    ) -> Result<(), anyhow::Error> {
        // To implement proper subscription with old and new values, we need to create a reactive computation
        // that depends on this property and executes the callback when the property changes.

        // First, get the current value to determine the type and use it as initial old value
        let current_value = self.get_value().await?;

        // Create a simple reactive computation that will execute when the property changes
        match current_value.clone() {
            DSLValue::Integer(initial_val) => {
                if let Ok(prop) = self.engine.get_property::<i64>(&self.name) {
                    // Use RwLock to store the previous value
                    let old_value = Arc::new(RwLock::new(initial_val));
                    let computation = Computation::new(
                        format!(
                            "{}_subscription_{}",
                            self.name,
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_nanos()
                        ),
                        {
                            let prop_clone = prop.clone();
                            let old_value_clone = old_value.clone();
                            let callback_clone = Arc::new(callback);
                            let name_clone = self.name.clone();
                            move || {
                                let prop_inner = prop_clone.clone();
                                let old_value_inner = old_value_clone.clone();
                                let callback_inner = callback_clone.clone();
                                let name_inner = name_clone.clone();
                                Box::pin(async move {
                                    let new_val = prop_inner.get_value();
                                    let old_val = {
                                        let mut guard = old_value_inner.write().await;
                                        let old_val = *guard;
                                        *guard = new_val;
                                        old_val
                                    };

                                    let dsl_new_val = DSLValue::Integer(new_val);
                                    let dsl_old_val = DSLValue::Integer(old_val);

                                    if let Err(e) = callback_inner(dsl_old_val, dsl_new_val) {
                                        eprintln!(
                                            "Error in subscription callback for property '{}': {}",
                                            name_inner, e
                                        );
                                    }
                                    Ok(anyvalue_from(new_val))
                                })
                            }
                        },
                        Some(anyvalue_from(initial_val)),
                        false,
                    );

                    // Add the property as a dependency to this computation
                    let _ = self.engine.define_computation(Arc::new(computation));
                }
            }
            DSLValue::Float(initial_val) => {
                if let Ok(prop) = self.engine.get_property::<f64>(&self.name) {
                    let old_value = Arc::new(RwLock::new(initial_val));
                    let computation = Computation::new(
                        format!(
                            "{}_subscription_{}",
                            self.name,
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_nanos()
                        ),
                        {
                            let prop_clone = prop.clone();
                            let old_value_clone = old_value.clone();
                            let callback_clone = Arc::new(callback);
                            let name_clone = self.name.clone();
                            move || {
                                let prop_inner = prop_clone.clone();
                                let old_value_inner = old_value_clone.clone();
                                let callback_inner = callback_clone.clone();
                                let name_inner = name_clone.clone();
                                Box::pin(async move {
                                    let new_val = prop_inner.get_value();
                                    let old_val = {
                                        let mut guard = old_value_inner.write().await;
                                        let old_val = *guard;
                                        *guard = new_val;
                                        old_val
                                    };

                                    let dsl_new_val = DSLValue::Float(new_val);
                                    let dsl_old_val = DSLValue::Float(old_val);

                                    if let Err(e) = callback_inner(dsl_old_val, dsl_new_val) {
                                        eprintln!(
                                            "Error in subscription callback for property '{}': {}",
                                            name_inner, e
                                        );
                                    }
                                    Ok(anyvalue_from(new_val))
                                })
                            }
                        },
                        Some(anyvalue_from(initial_val)),
                        false,
                    );

                    let _ = self.engine.define_computation(Arc::new(computation));
                }
            }
            DSLValue::String(initial_val) => {
                if let Ok(prop) = self.engine.get_property::<String>(&self.name) {
                    let old_value = Arc::new(RwLock::new(initial_val.clone()));
                    let computation = Computation::new(
                        format!(
                            "{}_subscription_{}",
                            self.name,
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_nanos()
                        ),
                        {
                            let prop_clone = prop.clone();
                            let old_value_clone = old_value.clone();
                            let callback_clone = Arc::new(callback);
                            let name_clone = self.name.clone();
                            move || {
                                let prop_inner = prop_clone.clone();
                                let old_value_inner = old_value_clone.clone();
                                let callback_inner = callback_clone.clone();
                                let name_inner = name_clone.clone();
                                Box::pin(async move {
                                    let new_val = prop_inner.get_value();
                                    let old_val = {
                                        let mut guard = old_value_inner.write().await;
                                        let old_val = guard.clone();
                                        *guard = new_val.clone();
                                        old_val
                                    };

                                    let dsl_new_val = DSLValue::String(new_val.clone());
                                    let dsl_old_val = DSLValue::String(old_val.clone());

                                    if let Err(e) = callback_inner(dsl_old_val, dsl_new_val) {
                                        eprintln!(
                                            "Error in subscription callback for property '{}': {}",
                                            name_inner, e
                                        );
                                    }
                                    Ok(anyvalue_from(new_val))
                                })
                            }
                        },
                        Some(anyvalue_from(initial_val)),
                        false,
                    );

                    let _ = self.engine.define_computation(Arc::new(computation));
                }
            }
            _ => {
                // For complex types, we'll handle them by re-checking the property type when set
                // This is a simplified approach - in a full implementation, we'd need to handle this properly
            }
        }

        Ok(())
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn is_reactive(&self) -> bool {
        // Check if the underlying property is reactive by looking for it in the engine
        self.engine.get_property::<f64>(&self.name).is_ok()
            || self.engine.get_property::<i64>(&self.name).is_ok()
            || self.engine.get_property::<String>(&self.name).is_ok()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn subscribe_with_context(
        &self,
        callback: Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>,
    ) -> Result<(), anyhow::Error> {
        // subscribe_with_context is the same as subscribe now that both take (old, new) values
        self.subscribe(callback).await
    }

    async fn unsubscribe(&self, _callback_id: usize) -> Result<(), anyhow::Error> {
        // Unsubscribe would require callback ID tracking - not implemented yet
        Ok(())
    }

    fn has_subscribers(&self) -> bool {
        // Check from subscriptions map in runtime would be needed for full implementation
        // For now return false as we don't track property-level subscribers here
        false
    }

    fn subscriber_count(&self) -> usize {
        // Would need runtime access to count subscribers
        0
    }

    fn timestamp(&self) -> std::time::SystemTime {
        // Return current time
        std::time::SystemTime::now()
    }
}

// Additional implementation methods to support the reactive features

impl JavaScriptRuntime {
    /// Create a reactive computation that only executes when a condition is met
    pub async fn define_conditional_reactive_computation(
        &self,
        name: &str,
        condition_code: &str,
        computation_code: &str,
        dependencies: Vec<String>,
    ) -> Result<DSLComputationRef, anyhow::Error> {
        let full_code = format!(
            r#"
            (function() {{
                if ({}) {{
                    return {};
                }}
                return null;
            }})()
            "#,
            condition_code, computation_code
        );

        self.define_computation(name, &full_code, dependencies)
            .await
    }

    /// Get all subscriptions for a given property
    pub async fn get_property_subscriptions(
        &self,
        property_name: &str,
    ) -> Result<Vec<String>, anyhow::Error> {
        let subscriptions = self.subscriptions.read().await;
        if let Some(comps) = subscriptions.get(property_name) {
            Ok(comps.clone())
        } else {
            Ok(Vec::new())
        }
    }

    /// Execute JavaScript code as a Rust computation that runs in parallel through the ReactiveEngine
    pub async fn execute_javascript_as_rust_computation(
        &self,
        name: String,
        javascript_code: String,
        dependencies: Vec<String>,
        propagate_error: bool,
    ) -> Result<Arc<Computation>, anyhow::Error> {
        // Clone necessary data to move into the computation closure
        let runtime_self = self.clone();
        let deps_for_closure = dependencies.clone();

        let computation = Computation::new(
            name,
            move || {
                let runtime = runtime_self.clone();
                let code = javascript_code.clone();
                let deps = deps_for_closure.clone();

                Box::pin(async move {
                    // First, gather all dependencies and make them available to JavaScript
                    let mut setup_code = String::new();

                    for dep_name in deps.iter() {
                        if let Ok(property) = runtime.get_property(dep_name).await {
                            if let Ok(value) = property.get_value().await {
                                // Convert DSLValue to JavaScript literal representation
                                match &value {
                                    DSLValue::Null => {
                                        setup_code.push_str(&format!("var {} = null;\n", dep_name))
                                    }
                                    DSLValue::Boolean(b) => setup_code.push_str(&format!(
                                        "var {} = {} ;\n",
                                        dep_name,
                                        if *b { "true" } else { "false" }
                                    )),
                                    DSLValue::Integer(i) => setup_code
                                        .push_str(&format!("var {} = {} ;\n", dep_name, i)),
                                    DSLValue::Float(f) => setup_code
                                        .push_str(&format!("var {} = {} ;\n", dep_name, f)),
                                    DSLValue::String(s) => setup_code.push_str(&format!(
                                        "var {} = \"{}\" ; \n",
                                        dep_name,
                                        s.replace("\"", "\\\"")
                                    )),
                                    DSLValue::List(_) | DSLValue::Map(_) => {
                                        // For complex types, we'll set them as null for now
                                        setup_code.push_str(&format!("var {} = null;\n", dep_name));
                                    }
                                }
                            }
                        } else {
                            // If property is not found via runtime, try to get it directly from engine
                            // This handles the case where properties were created directly in the engine
                            if let Ok(prop_i64) = runtime.engine.get_property::<i64>(dep_name) {
                                let value = prop_i64.get_value();
                                setup_code.push_str(&format!("var {} = {} ;\n", dep_name, value));
                            } else if let Ok(prop_f64) =
                                runtime.engine.get_property::<f64>(dep_name)
                            {
                                let value = prop_f64.get_value();
                                setup_code.push_str(&format!("var {} = {} ;\n", dep_name, value));
                            } else if let Ok(prop_i32) =
                                runtime.engine.get_property::<i32>(dep_name)
                            {
                                let value = prop_i32.get_value();
                                setup_code.push_str(&format!("var {} = {} ;\n", dep_name, value));
                            } else if let Ok(prop_str) =
                                runtime.engine.get_property::<String>(dep_name)
                            {
                                let value = prop_str.get_value();
                                setup_code.push_str(&format!(
                                    "var {} = \"{}\" ; \n",
                                    dep_name,
                                    value.replace("\"", "\\\"")
                                ));
                            } else if let Ok(prop_bool) =
                                runtime.engine.get_property::<bool>(dep_name)
                            {
                                let value = prop_bool.get_value();
                                setup_code.push_str(&format!(
                                    "var {} = {} ;\n",
                                    dep_name,
                                    if value { "true" } else { "false" }
                                ));
                            } else {
                                // If dependency is not found, set it to null to avoid reference errors
                                setup_code.push_str(&format!("var {} = null;\n", dep_name));
                            }
                        }
                    }

                    // Combine setup code with the actual code to execute
                    let full_code = format!("{}\n{}", setup_code, code);

                    // Execute the JavaScript code in a separate thread to not block the async runtime
                    let task_result = tokio::task::spawn_blocking(move || {
                        let ctx = Context::new()?;

                        match ctx.eval(&full_code) {
                            Ok(result) => {
                                // Convert the JavaScript result to DSLValue
                                match result {
                                    quick_js::JsValue::Null | quick_js::JsValue::Undefined => {
                                        Ok(DSLValue::Null)
                                    }
                                    quick_js::JsValue::Bool(b) => Ok(DSLValue::Boolean(b)),
                                    quick_js::JsValue::Int(i) => Ok(DSLValue::Integer(i as i64)),
                                    quick_js::JsValue::Float(f) => Ok(DSLValue::Float(f)),
                                    quick_js::JsValue::String(s) => Ok(DSLValue::String(s)),
                                    quick_js::JsValue::Array(vec) => {
                                        let mut result = Vec::new();
                                        for item in vec {
                                            match item {
                                                quick_js::JsValue::Null
                                                | quick_js::JsValue::Undefined => {
                                                    result.push(DSLValue::Null)
                                                }
                                                quick_js::JsValue::Bool(b) => {
                                                    result.push(DSLValue::Boolean(b))
                                                }
                                                quick_js::JsValue::Int(i) => {
                                                    result.push(DSLValue::Integer(i as i64))
                                                }
                                                quick_js::JsValue::Float(f) => {
                                                    result.push(DSLValue::Float(f))
                                                }
                                                quick_js::JsValue::String(s) => {
                                                    result.push(DSLValue::String(s))
                                                }
                                                _ => result.push(DSLValue::String(
                                                    "unsupported_array_item".to_string(),
                                                )),
                                            }
                                        }
                                        Ok(DSLValue::List(result))
                                    }
                                    quick_js::JsValue::Object(map) => {
                                        let mut result = std::collections::HashMap::new();
                                        for (key, value) in map {
                                            match value {
                                                quick_js::JsValue::Null
                                                | quick_js::JsValue::Undefined => {
                                                    result.insert(key, DSLValue::Null);
                                                }
                                                quick_js::JsValue::Bool(b) => {
                                                    result.insert(key, DSLValue::Boolean(b));
                                                }
                                                quick_js::JsValue::Int(i) => {
                                                    result.insert(key, DSLValue::Integer(i as i64));
                                                }
                                                quick_js::JsValue::Float(f) => {
                                                    result.insert(key, DSLValue::Float(f));
                                                }
                                                quick_js::JsValue::String(s) => {
                                                    result.insert(key, DSLValue::String(s));
                                                }
                                                _ => {
                                                    result.insert(
                                                        key,
                                                        DSLValue::String(
                                                            "unsupported_object_value".to_string(),
                                                        ),
                                                    );
                                                }
                                            }
                                        }
                                        Ok(DSLValue::Map(result))
                                    }
                                    _ => Ok(DSLValue::String("JS Result".to_string())),
                                }
                            }
                            Err(e) => Err(anyhow::anyhow!("JavaScript execution error: {:?}", e)),
                        }
                    })
                    .await;

                    match task_result {
                        Ok(js_result) => {
                            // The JavaScript execution completed successfully, now handle the result
                            match js_result {
                                Ok(dsl_value) => {
                                    // Convert DSLValue to AnyValue based on type
                                    match dsl_value {
                                        DSLValue::Integer(i) => Ok(anyvalue_from(i)),
                                        DSLValue::Float(f) => Ok(anyvalue_from(f)),
                                        DSLValue::String(s) => Ok(anyvalue_from(s)),
                                        DSLValue::Boolean(b) => Ok(anyvalue_from(b)),
                                        DSLValue::Null => Ok(anyvalue_from(())),
                                        _ => Ok(anyvalue_from(format!("{:?}", dsl_value))),
                                    }
                                }
                                Err(e) => {
                                    Err(reactive_trio::error::ComputationError::ExecutionFailed(
                                        e.to_string(),
                                    ))
                                }
                            }
                        }
                        Err(e) => Err(reactive_trio::error::ComputationError::ExecutionFailed(
                            format!("Task execution error: {}", e),
                        )),
                    }
                })
            },
            None, // No fallback initially
            propagate_error,
        );

        let computation = Arc::new(computation);

        // Add dependencies to the computation by linking to the reactive properties
        for dep_name in dependencies {
            if let Ok(property) = self.get_property(&dep_name).await {
                // Try to downcast to CommonReactiveProperty to access the method
                use std::any::Any;
                if let Some(common_prop) =
                    (property.as_any() as &dyn Any).downcast_ref::<CommonReactiveProperty>()
                {
                    if let Some(any_prop) = common_prop.as_any_property() {
                        computation.add_dependency(any_prop);
                    }
                }
            }
        }

        // Store the computation in the engine
        self.engine
            .define_computation_with_propagation(computation.clone(), Some(propagate_error));

        Ok(computation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_javascript_runtime() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine).unwrap();

        // Execute some JavaScript code
        let result = runtime.execute_code("2 + 3").await.unwrap();
        assert!(matches!(result, DSLValue::Integer(_) | DSLValue::Float(_)));

        println!("JavaScript runtime test passed!");
    }

    #[tokio::test]
    async fn test_javascript_property_operations() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine).unwrap();

        // Test property creation and operations
        let initial_value = DSLValue::Float(3.14);
        let property = runtime
            .define_property("js_test_prop", initial_value)
            .await
            .unwrap();

        assert_eq!(property.name(), "js_test_prop");
        assert!(property.is_reactive());

        let retrieved_value = property.get_value().await.unwrap();
        if let DSLValue::Float(val) = retrieved_value {
            assert!((val - 3.14).abs() < f64::EPSILON);
        } else {
            panic!("Expected Float value ");
        }

        // Test evaluating JavaScript expression
        let eval_result = runtime.evaluate_expression("12 + 8").await.unwrap();
        println!("JavaScript evaluation result: {:?}", eval_result);

        println!("JavaScript property operations test passed!");
    }

    #[tokio::test]
    async fn test_reactive_property_extensions() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();

        // Test reactive property creation
        let initial_value = DSLValue::Float(42.0);
        let reactive_prop = runtime
            .define_reactive_property("reactive_js_prop", initial_value)
            .await
            .unwrap();

        assert_eq!(reactive_prop.name(), "reactive_js_prop");
        assert!(reactive_prop.is_reactive());

        let retrieved_value = reactive_prop.get_value().await.unwrap();
        if let DSLValue::Float(val) = retrieved_value {
            assert!((val - 42.0).abs() < f64::EPSILON);
        } else {
            panic!("Expected Float value");
        }

        println!("JavaScript reactive property extensions test passed!");
    }

    #[tokio::test]
    async fn test_reactive_computation_extensions() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();

        // Test reactive computation creation
        let dependencies = vec!["prop_a".to_string(), "prop_b".to_string()];
        let computation = runtime
            .define_computation("js_test_comp", "a + b", dependencies)
            .await
            .unwrap();

        assert_eq!(computation.name(), "js_test_comp");
        assert!(computation.is_reactive());
        assert_eq!(computation.dependencies().len(), 2);

        // Test throttled computation
        let throttled_comp = runtime
            .define_throttled_computation(
                "js_throttled_comp",
                "x * 2",
                vec!["prop_c".to_string()],
                Duration::from_millis(100),
            )
            .await
            .unwrap();

        assert_eq!(throttled_comp.name(), "js_throttled_comp");

        // Test debounced computation
        let debounced_comp = runtime
            .define_debounced_computation(
                "js_debounced_comp",
                "y * 3",
                vec!["prop_d".to_string()],
                Duration::from_millis(50),
            )
            .await
            .unwrap();

        assert_eq!(debounced_comp.name(), "js_debounced_comp");

        println!("JavaScript reactive computation extensions test passed!");
    }

    #[tokio::test]
    async fn test_fire_and_forget_execution() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();

        // Create a computation first
        let computation = runtime
            .define_computation("js_fire_and_forget_test", "42", vec![])
            .await
            .unwrap();

        assert_eq!(computation.name(), "js_fire_and_forget_test");

        // Execute in fire-and-forget mode
        runtime
            .execute_reactive_computation("js_fire_and_forget_test")
            .await
            .unwrap();

        println!("JavaScript fire-and-forget execution test passed!");
    }

    #[tokio::test]
    async fn test_batch_update() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();

        // Create properties
        let prop1 = runtime
            .define_property("js_batch_prop1", DSLValue::Float(10.0))
            .await
            .unwrap();
        let prop2 = runtime
            .define_property("js_batch_prop2", DSLValue::Float(20.0))
            .await
            .unwrap();

        // Test batch update
        runtime
            .batch_update(|| {
                // This would normally prevent excessive computation triggering
                println!("Executing JavaScript batch update");
            })
            .await;

        // Verify properties are still accessible
        if let DSLValue::Float(val1) = prop1.get_value().await.unwrap() {
            assert!((val1 - 10.0).abs() < f64::EPSILON);
        } else {
            panic!("Expected Float value");
        }

        if let DSLValue::Float(val2) = prop2.get_value().await.unwrap() {
            assert!((val2 - 20.0).abs() < f64::EPSILON);
        } else {
            panic!("Expected Float value");
        }

        println!("JavaScript batch update test passed!");
    }

    #[tokio::test]
    async fn test_js_reactive_function_wrapper() {
        let func = Arc::new(
            JsReactiveFunction::new(|| Ok(DSLValue::String("js reactive result".to_string())))
                .with_throttle(Duration::from_millis(100))
                .with_error_propagation(true),
        );

        // Test normal execution
        let result = func.execute().await.unwrap();
        if let DSLValue::String(s) = result {
            assert_eq!(s, "js reactive result");
        } else {
            panic!("Expected string result");
        }

        // Test fire-and-forget execution
        func.execute_fire_and_forget();

        println!("JavaScript reactive function wrapper test passed!");
    }

    #[tokio::test]
    async fn test_javascript_infrastructure_persistence() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();

        // Define a property in the initial infrastructure
        let infra_code = r#"
// Define a function in infrastructure that can be used in each execution
function calculateSum(a, b) {
    return a + b;
}

function createDefaultObject() {
    return { type: "infrastructure", version: "1.0" };
}
"#;

        // Store infrastructure code
        {
            let mut infra_guard = runtime.infrastructure_code.write().await;
            *infra_guard = Some(infra_code.to_string());
        }

        // Execute code that uses the infrastructure function
        let result = runtime.execute_code("calculateSum(5, 3)").await.unwrap();
        if let DSLValue::Integer(val) = result {
            // Should return 8 (5 + 3)
            assert_eq!(val, 8);
        } else {
            panic!("Expected Integer result");
        }

        // Execute code that uses another infrastructure function
        let result = runtime
            .execute_code("createDefaultObject().type")
            .await
            .unwrap();
        if let DSLValue::String(val) = result {
            // Should return "infrastructure"
            assert_eq!(val, "infrastructure");
        } else {
            panic!("Expected String result");
        }

        println!("JavaScript infrastructure persistence test passed!");
    }

    #[tokio::test]
    async fn test_javascript_reactive_infrastructure_loading() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();

        // Load the pure JavaScript reactive infrastructure
        let load_result = runtime.load_pure_javascript_reactive_infrastructure().await;
        assert!(
            load_result.is_ok(),
            "Failed to load pure JavaScript reactive infrastructure"
        );

        // Test that the reactive functions are available by using them in a single execution
        let test_reactive_code = r#"
// Test that reactive functions are available from the infrastructure
const counter = reactive(5);
const doubled = computed(() => counter.value * 2);

// Return the initial values to verify they work
({ counter: counter.value, doubled: doubled.value });
"#;

        let result = runtime.execute_code(test_reactive_code).await;
        assert!(
            result.is_ok(),
            "Failed to execute reactive infrastructure code"
        );

        // Check that we got the expected result
        match result.unwrap() {
            DSLValue::Map(map) => {
                if let Some(counter_val) = map.get("counter") {
                    if let DSLValue::Integer(val) = counter_val {
                        assert_eq!(*val, 5);
                    } else {
                        panic!("Expected counter to be Integer(5)");
                    }
                } else {
                    panic!("Expected 'counter' key in result");
                }

                if let Some(doubled_val) = map.get("doubled") {
                    if let DSLValue::Integer(val) = doubled_val {
                        assert_eq!(*val, 10); // 5 * 2
                    } else {
                        panic!("Expected doubled to be Integer(10)");
                    }
                } else {
                    panic!("Expected 'doubled' key in result");
                }
            }
            _ => panic!("Expected Map result from reactive infrastructure test"),
        }

        println!("JavaScript reactive infrastructure loading test passed!");
    }

    #[tokio::test]
    async fn test_javascript_computation_integration_with_rust_engine() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();

        // Define some properties in the Rust engine first
        let _input_prop = engine.define_property("input_value", 10i32);
        let _multiplier_prop = engine.define_property("multiplier", 3i32);

        // Define a JavaScript computation that runs as a Rust computation
        let js_code = r#"
// Simple JavaScript code that should work with dependencies
var result = input_value + multiplier;
result;
"#;

        // Execute the JavaScript code as a Rust computation with dependencies
        let rust_computation = runtime
            .execute_javascript_as_rust_computation(
                "javascript_calculation".to_string(),
                js_code.to_string(),
                vec!["input_value".to_string(), "multiplier".to_string()], // Dependencies
                true,
            )
            .await
            .expect("Failed to create JavaScript computation as Rust computation");

        // Schedule the computation to run
        let handle = engine.schedule_computation(rust_computation.clone());

        // Wait for the computation to complete
        let result = handle.await.expect("Computation task failed");

        match result {
            Ok(_value) => {
                // The result should be available
                println!("JavaScript computation executed successfully in Rust engine");
            }
            Err(e) => {
                panic!("JavaScript computation failed: {:?}", e);
            }
        }

        println!("JavaScript-Rust engine integration test passed!");
    }

    #[tokio::test]
    async fn test_javascript_computation_with_dependencies() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine.clone()).unwrap();

        // Create properties in the engine
        let _prop_a = engine.define_property("test_prop_a", 5i32);
        let _prop_b = engine.define_property("test_prop_b", 3i32);

        // Define a computation with dependencies - use expression instead of return statement
        let computation = runtime
            .define_computation(
                "test_js_dep_comp",
                "(function() { return test_prop_a + test_prop_b; })()",
                vec!["test_prop_a".to_string(), "test_prop_b".to_string()],
            )
            .await
            .unwrap();

        // Execute the computation
        let result = computation.execute().await.unwrap();

        if let DSLValue::Integer(val) = result {
            assert_eq!(val, 8); // 5 + 3
        } else {
            panic!("Expected integer result from computation with dependencies");
        }

        println!("JavaScript computation with dependencies test passed!");
    }

    #[tokio::test]
    async fn test_javascript_console_functionality() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine).unwrap();

        // Test that console.log doesn't cause an error
        let result = runtime
            .execute_code("console.log('Hello from JavaScript!'); 42")
            .await;
        assert!(result.is_ok(), "console.log should not cause an error");

        if let Ok(dsl_value) = result {
            if let DSLValue::Integer(val) = dsl_value {
                assert_eq!(
                    val, 42,
                    "Should return the expected value after console.log"
                );
            } else {
                panic!(
                    "Expected integer result after console.log, got {:?}",
                    dsl_value
                );
            }
        }

        // Test other console functions
        let result2 = runtime
            .execute_code("console.info('Info message'); console.warn('Warning'); 123")
            .await;
        assert!(
            result2.is_ok(),
            "Other console functions should not cause an error"
        );

        // Test that normal JavaScript still works
        let result3 = runtime.execute_code("2 + 3").await.unwrap();
        if let DSLValue::Integer(val) = result3 {
            assert_eq!(val, 5, "Normal JS operations should still work");
        } else {
            panic!("Expected integer result for 2+3, got {:?}", result3);
        }

        println!("JavaScript console functionality test passed!");
    }
}
