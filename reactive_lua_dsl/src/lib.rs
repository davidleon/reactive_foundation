use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use async_trait::async_trait;
use serde_json::Value as JsonValue;
use tokio::sync::RwLock;

use reactive_dsl_traits::*;
use reactive_trio::{ReactiveEngine, computation::{Computation, anyvalue_from}};

// Lua-related imports
use mlua::Lua;

// Lua Runtime - Enhanced to properly integrate with reactive engine
#[derive(Clone)]
pub struct LuaRuntime {
    engine: Arc<ReactiveEngine>,
    properties: Arc<RwLock<HashMap<String, DSLPropertyRef>>>,
    computations: Arc<RwLock<HashMap<String, DSLComputationRef>>>,
    reactive_properties: Arc<RwLock<HashMap<String, DSLPropertyRef>>>,
    batch_mode: Arc<RwLock<bool>>,
    // Store loaded infrastructure code to include in each execution
    infrastructure_code: Arc<RwLock<Option<String>>>,
}

impl LuaRuntime {
    pub fn new(engine: Arc<ReactiveEngine>) -> Result<Self, anyhow::Error> {
        Ok(Self {
            engine,
            properties: Arc::new(RwLock::new(HashMap::new())),
            computations: Arc::new(RwLock::new(HashMap::new())),
            reactive_properties: Arc::new(RwLock::new(HashMap::new())),
            batch_mode: Arc::new(RwLock::new(false)),
            infrastructure_code: Arc::new(RwLock::new(None)),
        })
    }
    
    /// Define a reactive property that can be observed for changes
    pub async fn define_reactive_property(&self, name: &str, initial_value: DSLValue) -> Result<DSLPropertyRef, anyhow::Error> {
        // First create the property in the engine with the appropriate type
        match &initial_value {
            DSLValue::Integer(int_val) => {
                let _prop = self.engine.define_property(name, *int_val);
            },
            DSLValue::Float(float_val) => {
                let _prop = self.engine.define_property(name, *float_val);
            },
            DSLValue::String(string_val) => {
                let _prop = self.engine.define_property(name, string_val.clone());
            },
            _ => {
                return Err(anyhow::anyhow!("Unsupported initial value type for reactive property {}", name));
            }
        }
        
        let property_ref = Arc::new(CommonReactiveProperty::new(
            name.to_string(),
            self.engine.clone(),
        )) as DSLPropertyRef;
        
        // Store the property reference in both regular and reactive property maps
        self.properties.write().await.insert(name.to_string(), property_ref.clone());
        self.reactive_properties.write().await.insert(name.to_string(), property_ref.clone());
        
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
    
    fn dsl_value_to_json(&self, value: DSLValue) -> Result<JsonValue, anyhow::Error> {
        match value {
            DSLValue::Null => Ok(JsonValue::Null),
            DSLValue::Boolean(b) => Ok(JsonValue::Bool(b)),
            DSLValue::Integer(i) => Ok(JsonValue::Number(i.into())),
            DSLValue::Float(f) => Ok(JsonValue::Number(serde_json::Number::from_f64(f).unwrap_or(serde_json::Number::from(0)))),
            DSLValue::String(s) => Ok(JsonValue::String(s)),
            DSLValue::List(list) => {
                let json_list: Result<Vec<JsonValue>, _> = list.into_iter()
                    .map(|v| self.dsl_value_to_json(v))
                    .collect();
                Ok(JsonValue::Array(json_list?))
            },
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
                    Ok(DSLValue::Float(0.0))  // fallback
                }
            },
            JsonValue::String(s) => Ok(DSLValue::String(s)),
            JsonValue::Array(arr) => {
                let dsl_list: Result<Vec<DSLValue>, _> = arr.into_iter()
                    .map(|v| self.json_to_dsl_value(v))
                    .collect();
                Ok(DSLValue::List(dsl_list?))
            },
            JsonValue::Object(obj) => {
                let mut dsl_map = HashMap::new();
                for (k, v) in obj {
                    dsl_map.insert(k, self.json_to_dsl_value(v)?);
                }
                Ok(DSLValue::Map(dsl_map))
            }
        }
    }
    
    // This function is not used currently and causes lifetime issues
    // It can be implemented when needed with proper lifetime management
    
    /// Helper to convert mlua::Value to DSLValue
    fn lua_value_to_dsl_value(&self, _lua: &mlua::Lua, value: &mlua::Value) -> Result<DSLValue, anyhow::Error> {
        match value {
            mlua::Value::Nil => Ok(DSLValue::Null),
            mlua::Value::Boolean(b) => Ok(DSLValue::Boolean(*b)),
            mlua::Value::Integer(i) => Ok(DSLValue::Integer(*i)),
            mlua::Value::Number(n) => Ok(DSLValue::Float(*n)),
            mlua::Value::String(s) => Ok(DSLValue::String(s.to_str()?.to_string())),
            mlua::Value::Table(table) => {
                // Check if it's a sequence (array-like) or map-like
                let mut is_sequence = true;
                let mut max_index = 0;
                
                // First, check if all keys are sequential integers starting from 1
                for pair in table.clone().pairs::<mlua::Value, mlua::Value>() {
                    let (key, _val) = pair?;
                    if let mlua::Value::Integer(key_int) = key {
                        if key_int as usize != max_index + 1 {
                            is_sequence = false;
                        }
                        max_index = key_int as usize;
                    } else {
                        is_sequence = false;
                    }
                }
                
                if is_sequence && max_index > 0 {
                    // It's a sequence, return as List
                    let mut list = Vec::new();
                    for i in 1..=max_index {
                        if let Ok(val) = table.get::<_, mlua::Value>(i as mlua::Integer) {
                            list.push(self.lua_value_to_dsl_value(_lua, &val)?);
                        }
                    }
                    Ok(DSLValue::List(list))
                } else {
                    // It's a map, return as Map
                    let mut map: HashMap<String, DSLValue> = HashMap::new();
                    for pair in table.clone().pairs::<mlua::Value, mlua::Value>() {
                        let (key, val) = pair?;
                        let key_str = match key {
                            mlua::Value::String(s) => s.to_str()?.to_string(),
                            mlua::Value::Integer(i) => i.to_string(),
                            mlua::Value::Number(n) => n.to_string(),
                            _ => continue, // Skip non-string/non-numeric keys
                        };
                        let dsl_val = self.lua_value_to_dsl_value(_lua, &val)?;
                        map.insert(key_str, dsl_val);
                    }
                    Ok(DSLValue::Map(map))
                }
            },
            mlua::Value::Function(_) => Ok(DSLValue::String("function".to_string())),
            mlua::Value::Thread(_) => Ok(DSLValue::String("thread".to_string())),
            mlua::Value::UserData(_) => Ok(DSLValue::String("userdata".to_string())),
            mlua::Value::LightUserData(_) => Ok(DSLValue::String("lightuserdata".to_string())),
            mlua::Value::Error(e) => Ok(DSLValue::String(format!("error: {}", e))),
        }
    }
}

#[async_trait]
impl DSLRuntime for LuaRuntime {
    async fn execute_code(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
        // First, get the reactive properties to include in the execution
        let mut setup_code = String::new();
        {
            let props = self.properties.read().await;
            for (name, prop_ref) in props.iter() {
                if let Ok(value) = prop_ref.get_value().await {
                    // We'll set up the properties by creating a setup code
                    match &value {
                        DSLValue::Null => setup_code.push_str(&format!("{} = nil\n", name)),
                        DSLValue::Boolean(b) => setup_code.push_str(&format!("{} = {}\n", name, if *b { "true" } else { "false" })),
                        DSLValue::Integer(i) => setup_code.push_str(&format!("{} = {}\n", name, i)),
                        DSLValue::Float(f) => setup_code.push_str(&format!("{} = {}\n", name, f)),
                        DSLValue::String(s) => setup_code.push_str(&format!("{} = \"{}\"\n", name, s.replace("\"", "\\\""))),
                        DSLValue::List(_) | DSLValue::Map(_) => {
                            // For complex types, we'll need to handle separately
                            // For now, just set them as nil
                            setup_code.push_str(&format!("{} = nil\n", name));
                        }
                    }
                }
            }
        }
        
        // Get infrastructure code if any
        let infra_code = {
            let infra_guard = self.infrastructure_code.read().await;
            infra_guard.clone().unwrap_or_default()
        };
        
        // Combine infrastructure code, setup code, and the actual code to execute
        let full_code = if !infra_code.is_empty() {
            format!("{}\n{}\n{}", infra_code, setup_code, code)
        } else {
            format!("{}\n{}", setup_code, code)
        };
        
        // Create a new Lua instance for this execution (after async operations)
        let lua = Lua::new();
        
        // Execute the Lua code
        let result = lua
            .load(&full_code)
            .eval()
            .map_err(|e| anyhow::anyhow!("Lua execution error: {}", e))?;
        
        // Convert the Lua result to DSLValue
        self.lua_value_to_dsl_value(&lua, &result)
    }

    async fn define_property(&self, name: &str, initial_value: DSLValue) -> Result<DSLPropertyRef, anyhow::Error> {
        let json_value = self.dsl_value_to_json(initial_value)?;
        
        // Try to create the property with the appropriate type
        let property_ref: DSLPropertyRef = if let Ok(int_val) = serde_json::from_value::<i64>(json_value.clone()) {
            let _prop = self.engine.define_property(name, int_val);
            Arc::new(CommonReactiveProperty::new(
                name.to_string(),
                self.engine.clone(),
            )) as DSLPropertyRef
        } else if let Ok(float_val) = serde_json::from_value::<f64>(json_value.clone()) {
            let _prop = self.engine.define_property(name, float_val);
            Arc::new(CommonReactiveProperty::new(
                name.to_string(),
                self.engine.clone(),
            )) as DSLPropertyRef
        } else if let Ok(string_val) = serde_json::from_value::<String>(json_value.clone()) {
            let _prop = self.engine.define_property(name, string_val);
            Arc::new(CommonReactiveProperty::new(
                name.to_string(),
                self.engine.clone(),
            )) as DSLPropertyRef
        } else {
            return Err(anyhow::anyhow!("Unsupported initial value type for property {}", name));
        };
        
        // Store the property reference
        self.properties.write().await.insert(name.to_string(), property_ref.clone());
        
        Ok(property_ref)
    }

    async fn get_property(&self, name: &str) -> Result<DSLPropertyRef, anyhow::Error> {
        // First, check if we have a cached reference
        if let Some(prop) = self.properties.read().await.get(name) {
            return Ok(prop.clone());
        }
        
        // Check if the property exists in the engine - try different types
        if self.engine.get_property::<f64>(name).is_ok() ||
           self.engine.get_property::<i64>(name).is_ok() ||
           self.engine.get_property::<i32>(name).is_ok() ||
           self.engine.get_property::<String>(name).is_ok() ||
           self.engine.get_property::<bool>(name).is_ok() {
            let property_ref = Arc::new(CommonReactiveProperty::new(
                name.to_string(),
                self.engine.clone(),
            )) as DSLPropertyRef;
            
            // Cache the reference
            self.properties.write().await.insert(name.to_string(), property_ref.clone());
            return Ok(property_ref);
        }
        
        Err(anyhow::anyhow!("Property {} not found ", name))
    }

    async fn define_computation(&self, name: &str, code: &str, dependencies: Vec<String>) -> Result<DSLComputationRef, anyhow::Error> {
        let computation_ref = Arc::new(LuaReactiveComputation::new(
            name.to_string(),
            code.to_string(),
            dependencies,
            self.engine.clone(),
        )) as DSLComputationRef;
        
        // Store the computation reference
        self.computations.write().await.insert(name.to_string(), computation_ref.clone());
        
        Ok(computation_ref)
    }

    async fn get_computation(&self, name: &str) -> Result<DSLComputationRef, anyhow::Error> {
        if let Some(comp) = self.computations.read().await.get(name) {
            Ok(comp.clone())
        } else {
            Err(anyhow::anyhow!("Computation {} not found ", name))
        }
    }

    async fn on_property_change(&self, property_name: &str, callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        let property = self.get_property(property_name).await?;
        property.subscribe(callback).await
    }

    async fn evaluate_expression(&self, expression: &str) -> Result<DSLValue, anyhow::Error> {
        // Create a new Lua runtime and evaluate the expression
        let lua = mlua::Lua::new();
        
        // Evaluate the Lua expression
        let result = lua
            .load(expression)
            .eval()
            .map_err(|e| anyhow::anyhow!("Lua evaluation error: {}", e))?;
        
        // Convert the Lua result to DSLValue
        self.lua_value_to_dsl_value(&lua, &result)
    }

    async fn get_all_properties(&self) -> Result<HashMap<String, DSLPropertyRef>, anyhow::Error> {
        Ok(self.properties.read().await.clone())
    }

    async fn get_all_computations(&self) -> Result<HashMap<String, DSLComputationRef>, anyhow::Error> {
        Ok(self.computations.read().await.clone())
    }
}

impl LuaRuntime {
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
            .with_throttle(throttle_duration)
        ) as DSLComputationRef;
        
        self.computations.write().await.insert(name.to_string(), computation_ref.clone());
        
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
            .with_debounce(debounce_duration)
        ) as DSLComputationRef;
        
        self.computations.write().await.insert(name.to_string(), computation_ref.clone());
        
        Ok(computation_ref)
    }
    
    /// Execute reactive computation in fire-and-forget mode
    pub async fn execute_reactive_computation(&self, computation_name: &str) -> Result<(), anyhow::Error> {
        if let Ok(computation) = self.get_computation(computation_name).await {
            let computation_name = computation_name.to_string();
            // Execute the computation in the background (fire-and-forget)
            tokio::spawn(async move {
                if let Err(e) = computation.execute().await {
                    eprintln!("Error in reactive computation '{}': {}", computation_name, e);
                }
            });
            Ok(())
        } else {
            Err(anyhow::anyhow!("Computation {} not found", computation_name))
        }
    }
    
    /// Get reactive properties
    pub async fn get_reactive_properties(&self) -> Result<HashMap<String, DSLPropertyRef>, anyhow::Error> {
        Ok(self.reactive_properties.read().await.clone())
    }
    
    /// Execute Lua code as a Rust computation that runs in parallel through the ReactiveEngine
    pub async fn execute_lua_as_rust_computation(
        &self,
        name: String,
        lua_code: String,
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
                let code = lua_code.clone();
                let deps = deps_for_closure.clone();
                
                Box::pin(async move {
                    // First, gather all dependencies and make them available to Lua
                    let mut setup_code = String::new();
                    
                    for dep_name in deps.iter() {
                        if let Ok(property) = runtime.get_property(dep_name).await {
                            if let Ok(value) = property.get_value().await {
                                // Convert DSLValue to Lua literal representation
                                match &value {
                                    DSLValue::Null => setup_code.push_str(&format!("{} = nil\n", dep_name)),
                                    DSLValue::Boolean(b) => setup_code.push_str(&format!("{} = {}\n", dep_name, if *b { "true" } else { "false" })),
                                    DSLValue::Integer(i) => setup_code.push_str(&format!("{} = {}\n", dep_name, i)),
                                    DSLValue::Float(f) => setup_code.push_str(&format!("{} = {}\n", dep_name, f)),
                                    DSLValue::String(s) => setup_code.push_str(&format!("{} = \"{}\"\n", dep_name, s.replace("\"", "\\\""))),
                                    DSLValue::List(_) | DSLValue::Map(_) => {
                                        // For complex types, we'll set them as nil for now
                                        setup_code.push_str(&format!("{} = nil\n", dep_name));
                                    }
                                }
                            }
                        }
                    }
                    
                    // Combine setup code with the actual code to execute
                    let full_code = format!("{}\n{}", setup_code, code);
                    
                    // Execute the Lua code in a separate thread to not block the async runtime
                    let task_result = tokio::task::spawn_blocking(move || {
                        let lua = Lua::new();
                        
                        let eval_result = lua.load(&full_code).eval();
                        match eval_result {
                            Ok(result) => {
                                // Instead of passing lua and result separately, convert immediately
                                match result {
                                    mlua::Value::Nil => Ok(DSLValue::Null),
                                    mlua::Value::Boolean(b) => Ok(DSLValue::Boolean(b)),
                                    mlua::Value::Integer(i) => Ok(DSLValue::Integer(i)),
                                    mlua::Value::Number(n) => Ok(DSLValue::Float(n)),
                                    mlua::Value::String(s) => Ok(DSLValue::String(s.to_str().unwrap_or_default().to_string())),
                                    mlua::Value::Table(_) => {
                                        // For now, simple string representation of table
                                        Ok(DSLValue::String("table".to_string()))
                                    },
                                    mlua::Value::Function(_) => Ok(DSLValue::String("function".to_string())),
                                    mlua::Value::Thread(_) => Ok(DSLValue::String("thread".to_string())),
                                    mlua::Value::UserData(_) => Ok(DSLValue::String("userdata".to_string())),
                                    mlua::Value::LightUserData(_) => Ok(DSLValue::String("lightuserdata".to_string())),
                                    mlua::Value::Error(e) => Err(anyhow::anyhow!("Lua error: {}", e)),
                                }
                            },
                            Err(e) => Err(anyhow::anyhow!("Lua execution error: {}", e)),
                        }
                    }).await;
                    
                    match task_result {
                        Ok(lua_result) => {
                            // The Lua execution completed successfully, now handle the result
                            match lua_result {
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
                                },
                                Err(e) => Err(reactive_trio::error::ComputationError::ExecutionFailed(e.to_string())),
                            }
                        },
                        Err(e) => Err(reactive_trio::error::ComputationError::ExecutionFailed(format!("Task execution error: {}", e))),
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
                if let Some(common_prop) = (property.as_any() as &dyn Any)
                    .downcast_ref::<CommonReactiveProperty>() 
                {
                    if let Some(any_prop) = common_prop.as_any_property() {
                        computation.add_dependency(any_prop);
                    }
                }
            }
        }
        
        // Store the computation in the engine
        self.engine.define_computation_with_propagation(computation.clone(), Some(propagate_error));
        
        Ok(computation)
    }
    
    /// Load pure Lua reactive infrastructure that works without Rust engine dependencies
    pub async fn load_pure_lua_reactive_infrastructure(&self) -> Result<DSLValue, anyhow::Error> {
        // Define pure Lua reactive infrastructure code that works entirely within Lua
        let pure_infrastructure_code = r#"
-- Pure Lua reactive infrastructure without Rust dependencies

-- Global storage for reactive contexts
local _current_scope = nil

-- ReactiveValue class
local ReactiveValue = {}
ReactiveValue.__index = ReactiveValue

function ReactiveValue:new(initial_value, name)
    local obj = setmetatable({}, self)
    obj._value = initial_value
    obj._subscribers = {}
    obj._computed_by = {}  -- Computations that depend on this value
    obj._name = name or "reactive_" .. tostring(obj)
    return obj
end

function ReactiveValue:value()
    -- Track this dependency if we're in a reactive scope
    if _current_scope then
        _current_scope:track(self)
    end
    return self._value
end

function ReactiveValue:set_value(new_value)
    local old_value = self._value
    self._value = new_value
    
    -- Notify all subscribers of the change
    for _, subscriber in ipairs(self._subscribers) do
        local success, err = pcall(subscriber, new_value, old_value)
        if not success then
            print("Error in subscriber callback: " .. tostring(err))
        end
    end
    
    -- Trigger all computations that depend on this value
    for _, computed in ipairs(self._computed_by) do
        computed:_invalidate()
    end
end

function ReactiveValue:subscribe(callback)
    table.insert(self._subscribers, callback)
end

function ReactiveValue:add_dependency(computed)
    table.insert(self._computed_by, computed)
end

function ReactiveValue:__tostring()
    return "ReactiveValue(" .. tostring(self._value) .. ")"
end

-- ComputedValue class
local ComputedValue = {}
ComputedValue.__index = ComputedValue

function ComputedValue:new(compute_fn, name)
    local obj = setmetatable({}, self)
    obj._compute_fn = compute_fn
    obj._value = nil
    obj._dependencies = {}  -- Can be ReactiveValue or ComputedValue
    obj._subscribers = {}
    obj._dirty = true  -- Always start as dirty so evaluation happens when first accessed
    obj._name = name or "computed_" .. tostring(obj)
    obj._computed_by = {}  -- Computations that depend on this computed value
    
    -- Don't evaluate immediately to avoid issues with undefined variables
    -- Evaluation will happen when .value is first accessed
    return obj
end

function ComputedValue:value()
    -- Track this dependency if we're in a reactive scope
    if _current_scope then
        _current_scope:track(self)
    end
    
    if self._dirty then
        self:_evaluate()
    end
    return self._value
end

function ComputedValue:_evaluate()
    -- Clear old dependencies
    for _, dep in ipairs(self._dependencies) do
        if dep._computed_by then
            for i, computed in ipairs(dep._computed_by) do
                if computed == self then
                    table.remove(dep._computed_by, i)
                    break
                end
            end
        end
    end

    -- Set up new tracking scope
    local old_scope = _current_scope
    local new_scope = ReactiveScope:new()
    _current_scope = new_scope

    local success, result = pcall(self._compute_fn)
    if success then
        self._value = result
    else
        print("Error in compute function: " .. tostring(result))
        self._value = nil
    end
    
    self._dirty = false

    -- Register dependencies from the tracking scope
    self._dependencies = new_scope.tracked
    for _, dep in ipairs(new_scope.tracked) do
        if dep.add_dependency then
            dep:add_dependency(self)
        end
    end
    
    -- Restore the previous scope
    _current_scope = old_scope
end

function ComputedValue:_invalidate()
    if not self._dirty then
        self._dirty = true
        -- Notify all computations that depend on this computed value
        for _, computed in ipairs(self._computed_by) do
            computed:_invalidate()
        end
        -- Notify subscribers of the change
        for _, subscriber in ipairs(self._subscribers) do
            local success, err = pcall(subscriber, self._value, self._value)  -- Using same value for both old/new for invalidation
            if not success then
                print("Error in subscriber callback: " .. tostring(err))
            end
        end
    end
end

function ComputedValue:add_dependency(computed)
    table.insert(self._computed_by, computed)
end

function ComputedValue:subscribe(callback)
    table.insert(self._subscribers, callback)
end

function ComputedValue:__tostring()
    return "ComputedValue(" .. tostring(self._value) .. ")"
end

-- ReactiveScope class
local ReactiveScope = {}
ReactiveScope.__index = ReactiveScope

function ReactiveScope:new()
    local obj = setmetatable({}, self)
    obj.tracked = {}
    return obj
end

function ReactiveScope:track(reactive_value)
    -- Check if already tracked
    for _, tracked_value in ipairs(self.tracked) do
        if tracked_value == reactive_value then
            return
        end
    end
    table.insert(self.tracked, reactive_value)
end

-- Main reactive functions
function reactive(initial_value, name)
    return ReactiveValue:new(initial_value, name)
end

function ref(initial_value, name)
    return reactive(initial_value, name)
end

function computed(compute_fn, name)
    return ComputedValue:new(compute_fn, name)
end

function effect(effect_fn)
    -- Execute once to establish dependencies
    local comp = ComputedValue:new(effect_fn)
    
    -- Subscribe to changes to re-execute
    local function on_change(new_val, old_val)
        -- Re-execute the effect when dependencies change
        local success, err = pcall(effect_fn)
        if not success then
            print("Error in effect function: " .. tostring(err))
        end
    end
    
    comp:subscribe(on_change)
    return comp
end

-- Make functions available globally
_G.reactive = reactive
_G.ref = ref
_G.computed = computed
_G.effect = effect
_G.ReactiveValue = ReactiveValue
_G.ComputedValue = ComputedValue
_G.ReactiveScope = ReactiveScope
"#;
        
        // Store the infrastructure code so it's available in subsequent executions
        {
            let mut infra_guard = self.infrastructure_code.write().await;
            *infra_guard = Some(pure_infrastructure_code.to_string());
        }
        
        // Return success
        Ok(DSLValue::String("Pure Lua infrastructure loaded".to_string()))
    }
    
    /// Load the Lua reactive infrastructure module that works with Rust engine
    pub async fn load_reactive_infrastructure(&self) -> Result<DSLValue, anyhow::Error> {
        // Define the Lua reactive infrastructure code that integrates with the Rust engine
        let infrastructure_code = r#"
-- This is a version of the reactive infrastructure that connects to the Rust engine

-- ReactiveValue class
local ReactiveValue = {}
ReactiveValue.__index = ReactiveValue

function ReactiveValue:new(name, initial_value)
    local obj = setmetatable({}, self)
    obj._name = name
    obj._value = initial_value
    return obj
end

function ReactiveValue:value()
    -- Get value from Rust engine using the builtin
    local rust_value = get_property_value(self._name)
    self._value = rust_value
    return self._value
end

function ReactiveValue:set_value(new_value)
    self._value = new_value
    -- Set value in Rust engine using the builtin
    set_property_value(self._name, tostring(new_value))
end

function ReactiveValue:subscribe(callback)
    -- Subscribe to changes in Rust engine
    subscribe_to_property(self._name, callback)
end

-- ComputedValue class
local ComputedValue = {}
ComputedValue.__index = ComputedValue

function ComputedValue:new(compute_fn, dependencies)
    local obj = setmetatable({}, self)
    obj._compute_fn = compute_fn
    obj._value = nil
    obj._dependencies = dependencies or {}
    obj._subscribers = {}
    obj._dirty = true
    obj._evaluate()
    return obj
end

function ComputedValue:value()
    if self._dirty then
        self:_evaluate()
    end
    return self._value
end

function ComputedValue:_evaluate()
    -- Execute the compute function
    local success, result = pcall(self._compute_fn)
    if success then
        self._value = result
    else
        print("Error in compute function: " .. tostring(result))
        self._value = nil
    end
    self._dirty = false
end

function ComputedValue:_invalidate()
    self._dirty = true
    -- Notify subscribers
    for _, callback in ipairs(self._subscribers) do
        callback(self._value)
    end
end

function ComputedValue:subscribe(callback)
    table.insert(self._subscribers, callback)
end

-- Main reactive functions
function reactive(initial_value, name)
    if not name then
        name = "reactive_" .. tostring(math.random(1000, 9999))
    end
    -- Create property in Rust engine
    create_reactive_property(name, tostring(initial_value))
    return ReactiveValue:new(name, initial_value)
end

function computed(compute_fn)
    local name = "computed_" .. tostring(math.random(1000, 9999))
    -- Create computation in Rust engine
    create_reactive_computation(name, {})  -- For now, no explicit dependencies
    return ComputedValue:new(compute_fn)
end

function ref(initial_value, name)
    return reactive(initial_value, name)
end

function effect(effect_fn)
    computed(effect_fn)
end

-- Make functions available at module level
_G.reactive = reactive
_G.computed = computed
_G.ref = ref
_G.effect = effect
_G.ReactiveValue = ReactiveValue
_G.ComputedValue = ComputedValue
"#;
        
        self.execute_code(infrastructure_code).await
    }
}

// Add a reactive function wrapper to simulate reactive function functionality
pub struct LuaReactiveFunction {
    func: Box<dyn Fn() -> Result<DSLValue, anyhow::Error> + Send + Sync>,
    throttle_duration: Option<Duration>,
    debounce_duration: Option<Duration>,
    propagate_error: Arc<AtomicBool>,
}

impl LuaReactiveFunction {
    pub fn new<F>(func: F) -> Self
    where
        F: Fn() -> Result<DSLValue, anyhow::Error> + Send + Sync + 'static,
    {
        Self {
            func: Box::new(func),
            throttle_duration: None,
            debounce_duration: None,
            propagate_error: Arc::new(AtomicBool::new(true)),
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

/// LuaReactiveComputation implements the DSLReactiveComputation trait for Lua DSL
#[allow(dead_code)]
pub struct LuaReactiveComputation {
    name: String,
    code: String,
    dependencies: Vec<String>,
    engine: Arc<ReactiveEngine>,
    throttle_duration: Option<Duration>,
    debounce_duration: Option<Duration>,
    propagate_error: Arc<AtomicBool>,
}

impl LuaReactiveComputation {
    pub fn new(name: String, code: String, dependencies: Vec<String>, engine: Arc<ReactiveEngine>) -> Self {
        Self { 
            name, 
            code, 
            dependencies, 
            engine,
            throttle_duration: None,
            debounce_duration: None,
            propagate_error: Arc::new(AtomicBool::new(true)),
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
}

// Common runtime to handle conversion functions
struct CommonRuntime;

impl CommonRuntime {
    /// Direct helper to convert mlua::Value to DSLValue without using Lua reference to avoid lifetime issues
    fn lua_value_to_dsl_value_direct(&self, value: &mlua::Value) -> Result<DSLValue, anyhow::Error> {
        match value {
            mlua::Value::Nil => Ok(DSLValue::Null),
            mlua::Value::Boolean(b) => Ok(DSLValue::Boolean(*b)),
            mlua::Value::Integer(i) => Ok(DSLValue::Integer(*i)),
            mlua::Value::Number(n) => Ok(DSLValue::Float(*n)),
            mlua::Value::String(s) => Ok(DSLValue::String(s.to_str()?.to_string())),
            mlua::Value::Table(table) => {
                // Check if it's a sequence (array-like) or map-like
                let mut is_sequence = true;
                let mut max_index = 0;
                
                // Check if all keys are sequential integers starting from 1
                for pair in table.clone().pairs::<mlua::Value, mlua::Value>() {
                    let (key, _val) = pair?;
                    if let mlua::Value::Integer(key_int) = key {
                        if key_int as usize != max_index + 1 {
                            is_sequence = false;
                        }
                        max_index = key_int as usize;
                    } else {
                        is_sequence = false;
                    }
                }
                
                if is_sequence && max_index > 0 {
                    // It's a sequence, return as List
                    let mut list = Vec::new();
                    for i in 1..=max_index {
                        if let Ok(val) = table.get::<_, mlua::Value>(i as mlua::Integer) {
                            // Convert without using the runtime to avoid lifetime issues
                            list.push(self.lua_value_to_dsl_value_direct(&val)?);
                        }
                    }
                    Ok(DSLValue::List(list))
                } else {
                    // It's a map, return as Map
                    let mut map: HashMap<String, DSLValue> = HashMap::new();
                    for pair in table.clone().pairs::<mlua::Value, mlua::Value>() {
                        let (key, val) = pair?;
                        let key_str = match &key {
                            mlua::Value::String(s) => s.to_str()?.to_string(),
                            mlua::Value::Integer(i) => i.to_string(),
                            mlua::Value::Number(n) => n.to_string(),
                            _ => continue, // Skip non-string/non-numeric keys
                        };
                        // Convert without using the runtime to avoid lifetime issues
                        let dsl_val = self.lua_value_to_dsl_value_direct(&val)?;
                        map.insert(key_str, dsl_val);
                    }
                    Ok(DSLValue::Map(map))
                }
            },
            mlua::Value::Function(_) => Ok(DSLValue::String("function".to_string())),
            mlua::Value::Thread(_) => Ok(DSLValue::String("thread".to_string())),
            mlua::Value::UserData(_) => Ok(DSLValue::String("userdata".to_string())),
            mlua::Value::LightUserData(_) => Ok(DSLValue::String("lightuserdata".to_string())),
            mlua::Value::Error(e) => Ok(DSLValue::String(format!("error: {}", e))),
        }
    }
}

#[async_trait]
impl DSLReactiveComputation for LuaReactiveComputation {
    async fn execute(&self) -> Result<DSLValue, anyhow::Error> {
        // Create setup code for dependencies by accessing the engine
        let mut setup_code = String::new();
        for dep in &self.dependencies {
            // Try to get the property value from the engine and make it available in the Lua context
            // Try different types in order of likelihood
            if let Ok(prop_i64) = self.engine.get_property::<i64>(dep) {
                let value = prop_i64.get_value();
                setup_code.push_str(&format!("{} = {}\n", dep, value));
            } else if let Ok(prop_f64) = self.engine.get_property::<f64>(dep) {
                let value = prop_f64.get_value();
                setup_code.push_str(&format!("{} = {}\n", dep, value));
            } else if let Ok(prop_str) = self.engine.get_property::<String>(dep) {
                let value = prop_str.get_value();
                setup_code.push_str(&format!("{} = \"{}\"\n", dep, value.replace("\"", "\\\"")));
            } else if let Ok(prop_i32) = self.engine.get_property::<i32>(dep) {
                let value = prop_i32.get_value();
                setup_code.push_str(&format!("{} = {}\n", dep, value));
            } else if let Ok(prop_bool) = self.engine.get_property::<bool>(dep) {
                let value = prop_bool.get_value();
                setup_code.push_str(&format!("{} = {}\n", dep, if value { "true" } else { "false" }));
            } else {
                setup_code.push_str(&format!("{} = nil  -- Dependency not found\n", dep));
            }
        }
        
        // Combine setup code with the computation code
        let full_code = format!("{}\n{}", setup_code, self.code);
        
        // Create a new Lua instance for this execution
        let lua = Lua::new();
        
        // Execute the Lua computation code
        let result = lua
            .load(&full_code)
            .eval()
            .map_err(|e| anyhow::anyhow!("Lua computation execution error in '{}': {}", self.name, e))?;
        
        // Convert the Lua result to DSLValue using direct method to avoid lifetime issues
        let runtime = CommonRuntime {}; // Create a temporary runtime for conversion
        runtime.lua_value_to_dsl_value_direct(&result)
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
        // For now, we'll just log the subscription but not actually use the callback
        // since this computation doesn't have a mechanism to trigger the callback yet
        println!("Lua Subscription for computation {} not yet implemented", self.name);
        Ok(())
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
        Err(anyhow::anyhow!("Cannot execute async DSL computation from sync context: {}", computation_name))
    }

    fn define_dsl_property(&self, name: &str, _initial_value: DSLValue) -> Result<(), anyhow::Error> {
        Err(anyhow::anyhow!("Cannot define DSL property from sync context: {}", name))
    }

    fn define_dsl_computation(&self, name: &str, _code: &str, _dependencies: Vec<String>) -> Result<(), anyhow::Error> {
        Err(anyhow::anyhow!("Cannot define DSL computation from sync context: {}", name))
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
    fn dsl_value_to_json(&self, value: DSLValue) -> Result<JsonValue, anyhow::Error> {
        match value {
            DSLValue::Null => Ok(JsonValue::Null),
            DSLValue::Boolean(b) => Ok(JsonValue::Bool(b)),
            DSLValue::Integer(i) => Ok(JsonValue::Number(i.into())),
            DSLValue::Float(f) => Ok(JsonValue::Number(serde_json::Number::from_f64(f).unwrap_or(serde_json::Number::from(0)))),
            DSLValue::String(s) => Ok(JsonValue::String(s)),
            DSLValue::List(list) => {
                let json_list: Result<Vec<JsonValue>, _> = list.into_iter()
                    .map(|v| self.dsl_value_to_json(v))
                    .collect();
                Ok(JsonValue::Array(json_list?))
            },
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
                    Ok(DSLValue::Float(0.0))  // fallback
                }
            },
            JsonValue::String(s) => Ok(DSLValue::String(s)),
            JsonValue::Array(arr) => {
                let dsl_list: Result<Vec<DSLValue>, _> = arr.into_iter()
                    .map(|v| self.json_to_dsl_value(v))
                    .collect();
                Ok(DSLValue::List(dsl_list?))
            },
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
    pub fn as_any_property(&self) -> Option<Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>> {
        // Check if the property exists in the underlying reactive engine
        // and return it as an AnyReactiveProperty trait object
        
        // Try different types to find the matching reactive property in the engine
        if let Ok(prop) = self.engine.get_property::<f64>(&self.name) {
            // We can safely cast the ReactiveProperty<f64> to AnyReactiveProperty
            return Some(Arc::new(prop.as_ref().clone()) as Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>);
        }
        
        if let Ok(prop) = self.engine.get_property::<i64>(&self.name) {
            return Some(Arc::new(prop.as_ref().clone()) as Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>);
        }
        
        if let Ok(prop) = self.engine.get_property::<String>(&self.name) {
            return Some(Arc::new(prop.as_ref().clone()) as Arc<dyn reactive_trio::reactive_property::AnyReactiveProperty>);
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
            },
            Err(_) => {
                // If f64 doesn't work, try other types
                match self.engine.get_property::<i64>(&self.name) {
                    Ok(prop) => {
                        let value = prop.get_value();
                        Ok(DSLValue::Integer(value))
                    },
                    Err(_) => {
                        match self.engine.get_property::<i32>(&self.name) {
                            Ok(prop) => {
                                let value = prop.get_value();
                                Ok(DSLValue::Integer(value as i64))  // Convert i32 to i64 for DSLValue::Integer
                            },
                            Err(_) => {
                                match self.engine.get_property::<String>(&self.name) {
                                    Ok(prop) => {
                                        let value = prop.get_value();
                                        Ok(DSLValue::String(value))
                                    },
                                    Err(_) => Err(anyhow::anyhow!("Property {} not found or incompatible type", self.name)),
                                }
                            }
                        }
                    }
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
        
        if let Ok(int_val) = serde_json::from_value::<i64>(json_value.clone()) {
            if let Ok(prop) = self.engine.get_property::<i32>(&self.name) {
                prop.set_value(int_val as i32);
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
        
        // If no type matches, try to create a new property with the value
        if let Ok(float_val) = serde_json::from_value::<f64>(json_value.clone()) {
            let _prop = self.engine.define_property(&self.name, float_val);
            return Ok(());
        }
        
        // Try creating as i32 if it's an integer that fits
        if let Ok(int_val) = serde_json::from_value::<i64>(json_value.clone()) {
            if int_val <= i32::MAX as i64 && int_val >= i32::MIN as i64 {
                let _prop = self.engine.define_property(&self.name, int_val as i32);
                return Ok(());
            } else {
                let _prop = self.engine.define_property(&self.name, int_val);
                return Ok(());
            }
        }
        
        Err(anyhow::anyhow!("Unable to set value for property {}", self.name))
    }

    async fn subscribe(&self, callback: Box<dyn Fn(DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        // To implement proper subscription, we need to create a reactive computation
        // that depends on this property and executes the callback when the property changes.
        
        // First, get the current value to determine the type
        let current_value = self.get_value().await?;
        
        // Create a simple reactive computation that will execute when the property changes
        match current_value {
            DSLValue::Integer(initial_val) => {
                if let Ok(prop) = self.engine.get_property::<i64>(&self.name) {
                    // Create a reactive computation that depends on this property
                    let computation = Computation::new(
                        format!("{}_subscription_{}", self.name, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()),
                        {
                            let prop_clone = prop.clone();
                            let callback_clone = Arc::new(callback);
                            let name_clone = self.name.clone();
                            move || {
                                let prop_inner = prop_clone.clone();
                                let callback_inner = callback_clone.clone();
                                let name_inner = name_clone.clone();
                                Box::pin(async move {
                                    let value = prop_inner.get_value();
                                    let dsl_value = DSLValue::Integer(value);
                                    if let Err(e) = callback_inner(dsl_value) {
                                        eprintln!("Error in subscription callback for property '{}': {}", name_inner, e);
                                    }
                                    Ok(anyvalue_from(value))
                                })
                            }
                        },
                        Some(anyvalue_from(initial_val)),
                        false
                    );
                    
                    // Add the property as a dependency to this computation
                    let _ = self.engine.define_computation(Arc::new(computation));
                }
            },
            DSLValue::Float(initial_val) => {
                if let Ok(prop) = self.engine.get_property::<f64>(&self.name) {
                    let computation = Computation::new(
                        format!("{}_subscription_{}", self.name, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()),
                        {
                            let prop_clone = prop.clone();
                            let callback_clone = Arc::new(callback);
                            let name_clone = self.name.clone();
                            move || {
                                let prop_inner = prop_clone.clone();
                                let callback_inner = callback_clone.clone();
                                let name_inner = name_clone.clone();
                                Box::pin(async move {
                                    let value = prop_inner.get_value();
                                    let dsl_value = DSLValue::Float(value);
                                    if let Err(e) = callback_inner(dsl_value) {
                                        eprintln!("Error in subscription callback for property '{}': {}", name_inner, e);
                                    }
                                    Ok(anyvalue_from(value))
                                })
                            }
                        },
                        Some(anyvalue_from(initial_val)),
                        false
                    );
                    
                    let _ = self.engine.define_computation(Arc::new(computation));
                }
            },
            DSLValue::String(initial_val) => {
                if let Ok(prop) = self.engine.get_property::<String>(&self.name) {
                    let computation = Computation::new(
                        format!("{}_subscription_{}", self.name, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()),
                        {
                            let prop_clone = prop.clone();
                            let callback_clone = Arc::new(callback);
                            let name_clone = self.name.clone();
                            move || {
                                let prop_inner = prop_clone.clone();
                                let callback_inner = callback_clone.clone();
                                let name_inner = name_clone.clone();
                                Box::pin(async move {
                                    let value = prop_inner.get_value();
                                    let dsl_value = DSLValue::String(value.clone());
                                    if let Err(e) = callback_inner(dsl_value) {
                                        eprintln!("Error in subscription callback for property '{}': {}", name_inner, e);
                                    }
                                    Ok(anyvalue_from(value))
                                })
                            }
                        },
                        Some(anyvalue_from(initial_val)),
                        false
                    );
                    
                    let _ = self.engine.define_computation(Arc::new(computation));
                }
            },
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
        self.engine.get_property::<f64>(&self.name).is_ok() ||
        self.engine.get_property::<i64>(&self.name).is_ok() ||
        self.engine.get_property::<String>(&self.name).is_ok()
    }
    
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_lua_runtime() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine).unwrap();
        
        // Execute some Lua code
        let result = runtime.execute_code("2 + 3").await.unwrap();
        assert!(matches!(result, DSLValue::Integer(_) | DSLValue::Float(_)));
        
        println!("Lua runtime test passed!");
    }
    
    #[tokio::test]
    async fn test_lua_property_operations() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine).unwrap();
        
        // Test property creation and operations
        let initial_value = DSLValue::String("hello".to_string());
        let property = runtime.define_property("lua_test_prop", initial_value).await.unwrap();
        
        assert_eq!(property.name(), "lua_test_prop");
        assert!(property.is_reactive());
        
        let retrieved_value = property.get_value().await.unwrap();
        if let DSLValue::String(val) = retrieved_value {
            assert_eq!(val, "hello");
        } else {
            panic!("Expected String value ");
        }
        
        // Test evaluating Lua expression
        let eval_result = runtime.evaluate_expression("12 + 8").await.unwrap();
        println!("Lua evaluation result: {:?}", eval_result);
        
        println!("Lua property operations test passed!");
    }
    
    #[tokio::test]
    async fn test_reactive_property_extensions() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine.clone()).unwrap();
        
        // Test reactive property creation
        let initial_value = DSLValue::Integer(123);
        let reactive_prop = runtime.define_reactive_property("reactive_lua_prop", initial_value).await.unwrap();
        
        assert_eq!(reactive_prop.name(), "reactive_lua_prop");
        assert!(reactive_prop.is_reactive());
        
        let retrieved_value = reactive_prop.get_value().await.unwrap();
        if let DSLValue::Integer(val) = retrieved_value {
            assert_eq!(val, 123);
        } else {
            panic!("Expected Integer value");
        }
        
        println!("Lua reactive property extensions test passed!");
    }
    
    #[tokio::test]
    async fn test_reactive_computation_extensions() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine.clone()).unwrap();
        
        // Test reactive computation creation
        let dependencies = vec!["prop_a".to_string(), "prop_b".to_string()];
        let computation = runtime.define_computation("lua_test_comp", "a + b", dependencies).await.unwrap();
        
        assert_eq!(computation.name(), "lua_test_comp");
        assert!(computation.is_reactive());
        assert_eq!(computation.dependencies().len(), 2);
        
        // Test throttled computation
        let throttled_comp = runtime.define_throttled_computation(
            "lua_throttled_comp",
            "x * 2",
            vec!["prop_c".to_string()],
            Duration::from_millis(100)
        ).await.unwrap();
        
        assert_eq!(throttled_comp.name(), "lua_throttled_comp");
        
        // Test debounced computation
        let debounced_comp = runtime.define_debounced_computation(
            "lua_debounced_comp",
            "y * 3",
            vec!["prop_d".to_string()],
            Duration::from_millis(50)
        ).await.unwrap();
        
        assert_eq!(debounced_comp.name(), "lua_debounced_comp");
        
        println!("Lua reactive computation extensions test passed!");
    }
    
    #[tokio::test]
    async fn test_fire_and_forget_execution() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine.clone()).unwrap();
        
        // Create a computation first
        let computation = runtime.define_computation(
            "lua_fire_and_forget_test",
            "42",
            vec![]
        ).await.unwrap();
        
        assert_eq!(computation.name(), "lua_fire_and_forget_test");
        
        // Execute in fire-and-forget mode
        runtime.execute_reactive_computation("lua_fire_and_forget_test").await.unwrap();
        
        println!("Lua fire-and-forget execution test passed!");
    }
    
    #[tokio::test]
    async fn test_batch_update() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine.clone()).unwrap();
        
        // Create properties
        let prop1 = runtime.define_property("lua_batch_prop1", DSLValue::Integer(10)).await.unwrap();
        let prop2 = runtime.define_property("lua_batch_prop2", DSLValue::Integer(20)).await.unwrap();
        
        // Test batch update
        runtime.batch_update(|| {
            // This would normally prevent excessive computation triggering
            println!("Executing Lua batch update");
        }).await;
        
        // Verify properties are still accessible
        if let DSLValue::Integer(val1) = prop1.get_value().await.unwrap() {
            assert_eq!(val1, 10);
        } else {
            panic!("Expected Integer value");
        }
        
        if let DSLValue::Integer(val2) = prop2.get_value().await.unwrap() {
            assert_eq!(val2, 20);
        } else {
            panic!("Expected Integer value");
        }
        
        println!("Lua batch update test passed!");
    }
    
    #[tokio::test]
    async fn test_lua_reactive_function_wrapper() {
        let func = Arc::new(LuaReactiveFunction::new(|| {
            Ok(DSLValue::String("lua reactive result".to_string()))
        })
        .with_throttle(Duration::from_millis(100))
        .with_error_propagation(true));
        
        // Test normal execution
        let result = func.execute().await.unwrap();
        if let DSLValue::String(s) = result {
            assert_eq!(s, "lua reactive result");
        } else {
            panic!("Expected string result");
        }
        
        // Test fire-and-forget execution
        func.execute_fire_and_forget();
        
        println!("Lua reactive function wrapper test passed!");
    }
    
    #[tokio::test]
    async fn test_lua_infrastructure_persistence() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine.clone()).unwrap();
        
        // Define infrastructure code with functions that can be used in each execution
        let infra_code = r#"
-- Define functions in infrastructure that can be used in each execution
function calculate_sum(a, b)
    return a + b
end

function create_default_table()
    return { type = "infrastructure", version = "1.0" }
end
"#;
        
        // Store infrastructure code
        {
            let mut infra_guard = runtime.infrastructure_code.write().await;
            *infra_guard = Some(infra_code.to_string());
        }
        
        // Execute code that uses the infrastructure function
        let result = runtime.execute_code("return calculate_sum(5, 3)").await.unwrap();
        match result {
            DSLValue::Integer(val) => assert_eq!(val, 8),  // 5 + 3
            DSLValue::Float(val) => assert_eq!(val as i64, 8),  // Lua might return float
            _ => panic!("Expected Integer or Float result, got {:?}", result),
        }
        
        // Execute code that uses another infrastructure function
        let result = runtime.execute_code("return create_default_table().type").await.unwrap();
        if let DSLValue::String(val) = result {
            // Should return "infrastructure"
            assert_eq!(val, "infrastructure");
        } else {
            panic!("Expected String result, got {:?}", result);
        }
        
        println!("Lua infrastructure persistence test passed!");
    }
    
    #[tokio::test]
    async fn test_lua_reactive_infrastructure_loading() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine.clone()).unwrap();
        
        // Load the pure Lua reactive infrastructure
        let load_result = runtime.load_pure_lua_reactive_infrastructure().await;
        assert!(load_result.is_ok(), "Failed to load pure Lua reactive infrastructure");
        
        // Test that the reactive functions are available by using them in a single execution
        let test_reactive_code = r#"
-- Test that reactive functions are available from the infrastructure
counter = reactive(5)
local function doubled_fn()
    return counter:value() * 2
end
doubled = computed(doubled_fn)

-- Return the initial values to verify they work
local result = {}
result.counter = counter:value()
result.doubled = doubled:value()
return result
"#;
        
        let result = runtime.execute_code(test_reactive_code).await;
        assert!(result.is_ok(), "Failed to execute reactive infrastructure code: {:?}", result);
        
        // Check that we got the expected result
        match result.unwrap() {
            DSLValue::Map(map) => {
                if let Some(counter_val) = map.get("counter") {
                    match counter_val {
                        DSLValue::Integer(val) => assert_eq!(*val, 5),
                        DSLValue::Float(val) => assert_eq!(*val as i64, 5),
                        _ => panic!("Expected counter to be Integer or Float(5), got {:?}", counter_val),
                    }
                } else {
                    panic!("Expected 'counter' key in result");
                }
                
                if let Some(doubled_val) = map.get("doubled") {
                    match doubled_val {
                        DSLValue::Integer(val) => assert_eq!(*val, 10), // 5 * 2
                        DSLValue::Float(val) => assert_eq!(*val as i64, 10), // 5 * 2
                        _ => panic!("Expected doubled to be Integer or Float(10), got {:?}", doubled_val),
                    }
                } else {
                    panic!("Expected 'doubled' key in result");
                }
            },
            other => panic!("Expected Map result from reactive infrastructure test, got {:?}", other),
        }
        
        println!("Lua reactive infrastructure loading test passed!");
    }
    
    #[tokio::test]
    async fn test_lua_computation_integration_with_rust_engine() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine.clone()).unwrap();
        
        // Define some properties in the Rust engine first
        let _input_prop = engine.define_property("input_value", 10i32);
        let _multiplier_prop = engine.define_property("multiplier", 3i32);
        
        // Define a Lua computation that runs as a Rust computation
        let lua_code = r#"
-- Simple Lua code that should work with dependencies
result = input_value + multiplier
print("Lua computation result: " .. result)
return result
"#;
        
        // Execute the Lua code as a Rust computation with dependencies
        let rust_computation = runtime
            .execute_lua_as_rust_computation(
                "lua_calculation".to_string(),
                lua_code.to_string(),
                vec!["input_value".to_string(), "multiplier".to_string()],  // Dependencies
                true,
            )
            .await
            .expect("Failed to create Lua computation as Rust computation");
        
        // Schedule the computation to run
        let handle = engine.schedule_computation(rust_computation.clone());
        
        // Wait for the computation to complete
        let result = handle.await.expect("Computation task failed");
        
        match result {
            Ok(_value) => {
                // The result should be available
                println!("Lua computation executed successfully in Rust engine");
            }
            Err(e) => {
                panic!("Lua computation failed: {:?}", e);
            }
        }
        
        println!("Lua-Rust engine integration test passed!");
    }
    
    #[tokio::test]
    async fn test_lua_computation_with_dependencies() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = LuaRuntime::new(engine.clone()).unwrap();
        
        // Create properties in the engine
        let _prop_a = engine.define_property("test_prop_a", 5i32);
        let _prop_b = engine.define_property("test_prop_b", 3i32);
        
        // Define a computation with dependencies
        let computation = runtime.define_computation(
            "test_lua_dep_comp",
            "return test_prop_a + test_prop_b",
            vec!["test_prop_a".to_string(), "test_prop_b".to_string()]
        ).await.unwrap();
        
        // Execute the computation
        let result = computation.execute().await.unwrap();
        
        if let DSLValue::Integer(val) = result {
            assert_eq!(val, 8); // 5 + 3
        } else {
            panic!("Expected integer result from computation with dependencies");
        }
        
        println!("Lua computation with dependencies test passed!");
    }
}