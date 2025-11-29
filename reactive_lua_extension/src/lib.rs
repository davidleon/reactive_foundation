//! Reactive Lua Extension crate
//! Provides native mlua integration with the reactive engine
//! Allows Lua code to access reactive properties using R and RAPI objects

use std::sync::Arc;
use mlua::prelude::*;
use reactive_dsl_traits::{DSLValue, DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use tokio::runtime::Runtime;

// Thread-local storage for runtime reference
std::thread_local! {
    static RUNTIME_REF: std::cell::RefCell<Option<DSLRuntimeRef>> = std::cell::RefCell::new(None);
    static TOKIO_RT: std::cell::RefCell<Option<Runtime>> = std::cell::RefCell::new(Some(Runtime::new().unwrap()));
    static REACTIVE_DICT_REGISTRY: std::cell::RefCell<std::collections::HashMap<String, LuaTable>> = std::cell::RefCell::new(std::collections::HashMap::new());
}

/// Set the runtime reference for use by Lua functions
pub fn set_runtime_ref(runtime: DSLRuntimeRef) {
    RUNTIME_REF.with(|r| {
        *r.borrow_mut() = Some(runtime);
    });
}

/// Clear the runtime reference
pub fn clear_runtime_ref() {
    RUNTIME_REF.with(|r| {
        *r.borrow_mut() = None;
    });
}

// Internal helper functions
fn get_property_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    // First check if this is a registered ReactiveDict
    if let Some(_table) = REACTIVE_DICT_REGISTRY.with(|registry| {
        registry.borrow().get(&name).cloned()
    }) {
        // Return a special marker that will be handled in __index
        return Ok(DSLValue::String("__reactivedict__".to_string()));
    }
    
    let runtime = RUNTIME_REF.with(|r| {
        r.borrow().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(anyhow::anyhow!("Runtime not initialized")),
    };
    
    // Execute async operation synchronously using the tokio runtime
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.borrow();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.get_property(&name).await?.get_value().await
        })
    });
    
    result
}

fn set_property_impl(name: String, value: LuaValue) -> Result<bool, anyhow::Error> {
    let runtime = RUNTIME_REF.with(|r| {
        r.borrow().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(anyhow::anyhow!("Runtime not initialized")),
    };
    
    // Convert LuaValue to DSLValue first
    let dsl_value = lua_value_to_dsl_value(value.clone())
        .map_err(|e| anyhow::anyhow!("Failed to convert value for property '{}': {}", name, e))?;
    
    // Check if this is a ReactiveDict (table with metatable) and register it
    if let LuaValue::Table(table) = &value {
        if table.metatable().is_some() {
            REACTIVE_DICT_REGISTRY.with(|registry| {
                registry.borrow_mut().insert(name.clone(), table.clone());
            });
        }
    }
    
    // Execute async operation synchronously
    TOKIO_RT.with(|rt| {
        let rt = rt.borrow();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            match runtime.get_property(&name).await {
                Ok(prop_ref) => prop_ref.set_value(dsl_value).await,
                Err(_) => runtime.define_property(&name, dsl_value).await.map(|_| ()),
            }
        })
    }).map(|_| true)
}

fn define_property_impl(name: String, value: LuaValue) -> Result<bool, anyhow::Error> {
    let runtime = RUNTIME_REF.with(|r| {
        r.borrow().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(anyhow::anyhow!("Runtime not initialized")),
    };
    
    // Convert LuaValue to DSLValue
    let dsl_value = lua_value_to_dsl_value(value)?;
    
    // Execute async operation synchronously
    TOKIO_RT.with(|rt| {
        let rt = rt.borrow();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.define_property(&name, dsl_value).await.map(|_| ())
        })
    }).map(|_| true)
}

// Convert LuaValue to DSLValue
fn lua_value_to_dsl_value(value: LuaValue) -> Result<DSLValue, anyhow::Error> {
    match value {
        LuaValue::Nil => Ok(DSLValue::Null),
        LuaValue::Boolean(b) => Ok(DSLValue::Boolean(b)),
        LuaValue::Integer(i) => Ok(DSLValue::Integer(i)),
        LuaValue::Number(n) => Ok(DSLValue::Float(n)),
        LuaValue::String(s) => {
            let str_val = s.to_str()
                .map_err(|e| anyhow::anyhow!("String conversion error: {}", e))?
                .to_string();
            Ok(DSLValue::String(str_val))
        },
        LuaValue::Table(t) => {
            // Regular table conversion - iterate through all key-value pairs
            let mut map_values = std::collections::HashMap::new();
            let pairs: Result<Vec<_>, _> = t.pairs::<LuaValue, LuaValue>().collect();
            let pairs = pairs.map_err(|e| anyhow::anyhow!("Table iteration error: {}", e))?;
            
            for (key, val) in pairs {
                if let LuaValue::String(key_str) = key {
                    let key = key_str.to_str()
                        .map_err(|e| anyhow::anyhow!("String conversion error: {}", e))?
                        .to_string();
                    let value = lua_value_to_dsl_value(val)?;
                    map_values.insert(key, value);
                }
            }
            Ok(DSLValue::Map(map_values))
        },
        LuaValue::UserData(_) => Err(anyhow::anyhow!("UserData conversion not supported")),
        _ => Ok(DSLValue::String(format!("{:?}", value))),
    }
}

// Convert DSLValue to LuaValue
fn dsl_value_to_lua_value(lua: &Lua, value: DSLValue) -> Result<LuaValue, anyhow::Error> {
    match value {
        DSLValue::Null => Ok(LuaValue::Nil),
        DSLValue::Boolean(b) => Ok(LuaValue::Boolean(b)),
        DSLValue::Integer(i) => Ok(LuaValue::Integer(i)),
        DSLValue::Float(f) => Ok(LuaValue::Number(f)),
        DSLValue::String(s) => {
            let lua_str = lua.create_string(&s)
                .map_err(|e| anyhow::anyhow!("String creation error: {}", e))?;
            Ok(LuaValue::String(lua_str))
        },
        DSLValue::List(list) => {
            let table = lua.create_table()
                .map_err(|e| anyhow::anyhow!("Table creation error: {}", e))?;
            for (i, item) in list.into_iter().enumerate() {
                let lua_item = dsl_value_to_lua_value(lua, item)?;
                table.set(i + 1, lua_item)
                    .map_err(|e| anyhow::anyhow!("Table set error: {}", e))?;
            }
            Ok(LuaValue::Table(table))
        },
        DSLValue::Map(map) => {
            let table = lua.create_table()
                .map_err(|e| anyhow::anyhow!("Table creation error: {}", e))?;
            for (key, value) in map {
                let lua_value = dsl_value_to_lua_value(lua, value)?;
                table.set(key.as_str(), lua_value)
                    .map_err(|e| anyhow::anyhow!("Table set error: {}", e))?;
            }
            Ok(LuaValue::Table(table))
        },
    }
}

// Helper function to extract nested values from JSON
fn extract_nested_json_value(json_val: serde_json::Value, path_parts: &[&str]) -> DSLValue {
    let mut current_value = json_val;
    
    for &part in path_parts {
        let next_value = match current_value {
            serde_json::Value::Object(map) => {
                match map.get(part) {
                    Some(val) => val.clone(),
                    None => return DSLValue::Null,
                }
            }
            _ => return DSLValue::Null,
        };
        
        current_value = next_value;
    }
    
    // Convert JSON value back to DSLValue
    json_to_dsl_value(current_value)
}

// Helper function to set nested values in DSLValue::Map
fn set_nested_dsl_value(dsl_value: DSLValue, path: &str, new_value: DSLValue) -> DSLValue {
    let path_parts: Vec<&str> = path.split('.').collect();
    
    match dsl_value {
        DSLValue::Map(mut map) => {
            if path_parts.len() == 1 {
                // Direct property update
                map.insert(path_parts[0].to_string(), new_value);
                DSLValue::Map(map)
            } else {
                // Handle nested property update
                let first_part = path_parts[0];
                let remaining_path = path_parts[1..].join(".");
                
                // Get the sub-object or create an empty map
                let sub_obj = map.remove(first_part).unwrap_or(DSLValue::Map(std::collections::HashMap::new()));
                
                // Recursively set the value in the sub-object
                let updated_sub_obj = set_nested_dsl_value(sub_obj, &remaining_path, new_value);
                
                // Put the updated sub-object back
                map.insert(first_part.to_string(), updated_sub_obj);
                
                DSLValue::Map(map)
            }
        }
        DSLValue::String(ref s) => {
            // Try to parse the string as JSON first
            match serde_json::from_str::<serde_json::Value>(s) {
                Ok(json_val) => {
                    // Convert JSON to DSLValue and update the nested property
                    let dsl_from_json = json_to_dsl_value(json_val);
                    // Use the original path to update the property in the parsed object
                    let updated_dsl = set_nested_dsl_value(dsl_from_json, path, new_value.clone());
                    
                    // Convert back to JSON string
                    match updated_dsl {
                        DSLValue::Map(updated_map) => {
                            // Convert map back to JSON string
                            let json_val = dsl_value_to_json_value(DSLValue::Map(updated_map));
                            DSLValue::String(json_val.to_string())
                        }
                        _ => DSLValue::String(serde_json::to_string(&new_value).unwrap_or_else(|_| "null".to_string()))
                    }
                }
                Err(_) => {
                    // If it's not valid JSON, treat as a simple string case
                    if path_parts.len() == 1 {
                        // Direct property update - just return the new value
                        new_value
                    } else {
                        // Create a nested structure
                        let mut current = new_value;
                        for part in path_parts.iter().rev() {
                            let mut map = std::collections::HashMap::new();
                            map.insert(part.to_string(), current);
                            current = DSLValue::Map(map);
                        }
                        current
                    }
                }
            }
        }
        _ => {
            // If the current value is not a map, we need to create a nested structure
            if path_parts.len() == 1 {
                // Direct property update - just return the new value
                new_value
            } else {
                // Create a nested structure
                let mut current = new_value;
                for part in path_parts.iter().rev() {
                    let mut map = std::collections::HashMap::new();
                    map.insert(part.to_string(), current);
                    current = DSLValue::Map(map);
                }
                current
            }
        }
    }
}

// Convert serde_json::Value to DSLValue
fn json_to_dsl_value(json_val: serde_json::Value) -> DSLValue {
    match json_val {
        serde_json::Value::Null => DSLValue::Null,
        serde_json::Value::Bool(b) => DSLValue::Boolean(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                DSLValue::Integer(i)
            } else if let Some(f) = n.as_f64() {
                DSLValue::Float(f)
            } else {
                DSLValue::Float(0.0)
            }
        },
        serde_json::Value::String(s) => DSLValue::String(s),
        serde_json::Value::Array(arr) => {
            let dsl_list: Vec<DSLValue> = arr.into_iter()
                .map(json_to_dsl_value)
                .collect();
            DSLValue::List(dsl_list)
        },
        serde_json::Value::Object(obj) => {
            let mut dsl_map = std::collections::HashMap::new();
            for (k, v) in obj {
                dsl_map.insert(k, json_to_dsl_value(v));
            }
            DSLValue::Map(dsl_map)
        },
    }
}

// Convert DSLValue to serde_json::Value
fn dsl_value_to_json_value(dsl_value: DSLValue) -> serde_json::Value {
    match dsl_value {
        DSLValue::Null => serde_json::Value::Null,
        DSLValue::Boolean(b) => serde_json::Value::Bool(b),
        DSLValue::Integer(i) => serde_json::Value::Number(serde_json::Number::from(i)),
        DSLValue::Float(f) => serde_json::Value::Number(serde_json::Number::from_f64(f).unwrap_or_else(|| serde_json::Number::from(0))),
        DSLValue::String(s) => serde_json::Value::String(s),
        DSLValue::List(list) => {
            let json_list: Vec<serde_json::Value> = list.into_iter()
                .map(dsl_value_to_json_value)
                .collect();
            serde_json::Value::Array(json_list)
        },
        DSLValue::Map(map) => {
            let mut json_obj = serde_json::Map::new();
            for (k, v) in map {
                json_obj.insert(k, dsl_value_to_json_value(v));
            }
            serde_json::Value::Object(json_obj)
        },
    }
}

// Lua API registration function for embedded Lua
/// Create the RAPI table with all reactive API functions
fn create_rapi_table(lua: &Lua) -> LuaResult<LuaTable> {
    let rapi = lua.create_table()?;
    
    // Property Management
    rapi.set("defineProperty", lua.create_function(lua_rapi_define_property)?)?;
    rapi.set("getProperty", lua.create_function(lua_rapi_get_property)?)?;
    rapi.set("setProperty", lua.create_function(lua_rapi_set_property)?)?;
    rapi.set("getAllProperties", lua.create_function(lua_rapi_get_all_properties)?)?;
    rapi.set("deleteProperty", lua.create_function(lua_rapi_delete_property)?)?;
    rapi.set("subscribeToProperty", lua.create_function(lua_rapi_subscribe_to_property)?)?;
    
    // Computation Management
    rapi.set("defineComputation", lua.create_function(lua_rapi_define_computation)?)?;
    rapi.set("getComputation", lua.create_function(lua_rapi_get_computation)?)?;
    rapi.set("markComputationDirty", lua.create_function(lua_rapi_mark_computation_dirty)?)?;
    rapi.set("isComputationDirty", lua.create_function(lua_rapi_is_computation_dirty)?)?;
    rapi.set("executeComputation", lua.create_function(lua_rapi_execute_computation)?)?;
    rapi.set("getComputationResult", lua.create_function(lua_rapi_get_computation_result)?)?;
    rapi.set("getComputationException", lua.create_function(lua_rapi_get_computation_exception)?)?;
    rapi.set("cancelComputation", lua.create_function(lua_rapi_cancel_computation)?)?;
    rapi.set("getExecutionStats", lua.create_function(lua_rapi_get_execution_stats)?)?;
    
    // Lifecycle Management
    rapi.set("getComputationChain", lua.create_function(lua_rapi_get_computation_chain)?)?;
    rapi.set("getAllComputations", lua.create_function(lua_rapi_get_all_computations)?)?;
    rapi.set("getComputationDependencies", lua.create_function(lua_rapi_get_computation_dependencies)?)?;
    rapi.set("getPropertyDependents", lua.create_function(lua_rapi_get_property_dependents)?)?;
    rapi.set("swapDependencies", lua.create_function(lua_rapi_swap_dependencies)?)?;
    rapi.set("rebindComputation", lua.create_function(lua_rapi_rebind_computation)?)?;
    
    // Performance & Resource Management
    rapi.set("throttleComputation", lua.create_function(lua_rapi_throttle_computation)?)?;
    rapi.set("debounceComputation", lua.create_function(lua_rapi_debounce_computation)?)?;
    rapi.set("setConcurrencyLimit", lua.create_function(lua_rapi_set_concurrency_limit)?)?;
    rapi.set("setHangTimeout", lua.create_function(lua_rapi_set_hang_timeout)?)?;
    rapi.set("checkHang", lua.create_function(lua_rapi_check_hang)?)?;
    rapi.set("setResourceLimit", lua.create_function(lua_rapi_set_resource_limit)?)?;
    
    // Snapshot & State Management
    rapi.set("createSnapshot", lua.create_function(lua_rapi_create_snapshot)?)?;
    rapi.set("loadSnapshot", lua.create_function(lua_rapi_load_snapshot)?)?;
    rapi.set("exportSnapshot", lua.create_function(lua_rapi_export_snapshot)?)?;
    rapi.set("importSnapshot", lua.create_function(lua_rapi_import_snapshot)?)?;
    rapi.set("getPromiseState", lua.create_function(lua_rapi_get_promise_state)?)?;
    rapi.set("getContextState", lua.create_function(lua_rapi_get_context_state)?)?;
    rapi.set("setContextState", lua.create_function(lua_rapi_set_context_state)?)?;
    
    // Error Handling & Recovery
    rapi.set("defineComputationWithFallback", lua.create_function(lua_rapi_define_computation_with_fallback)?)?;
    rapi.set("setErrorHandler", lua.create_function(lua_rapi_set_error_handler)?)?;
    rapi.set("setErrorPropagation", lua.create_function(lua_rapi_set_error_propagation)?)?;
    rapi.set("setRecoveryStrategy", lua.create_function(lua_rapi_set_recovery_strategy)?)?;
    rapi.set("handleExceptionGroup", lua.create_function(lua_rapi_handle_exception_group)?)?;
    rapi.set("getHangReport", lua.create_function(lua_rapi_get_hang_report)?)?;
    
    // Advanced Reactive Patterns
    rapi.set("pipe", lua.create_function(lua_rapi_pipe)?)?;
    rapi.set("effect", lua.create_function(lua_rapi_effect)?)?;
    rapi.set("watch", lua.create_function(lua_rapi_watch)?)?;
    rapi.set("combine", lua.create_function(lua_rapi_combine)?)?;
    rapi.set("conditionalCompute", lua.create_function(lua_rapi_conditional_compute)?)?;
    rapi.set("fireAndForget", lua.create_function(lua_rapi_fire_and_forget)?)?;
    
    // Batch & Transaction Operations
    rapi.set("batchUpdate", lua.create_function(lua_rapi_batch_update)?)?;
    rapi.set("startTransaction", lua.create_function(lua_rapi_start_transaction)?)?;
    rapi.set("commitTransaction", lua.create_function(lua_rapi_commit_transaction)?)?;
    rapi.set("rollbackTransaction", lua.create_function(lua_rapi_rollback_transaction)?)?;
    rapi.set("atomicSwap", lua.create_function(lua_rapi_atomic_swap)?)?;
    
    Ok(rapi)
}

pub fn register_reactive_api(lua: &Lua) -> LuaResult<LuaTable> {
    // Create the exports table
    let exports = lua.create_table()?;

    // Register the functions
    // exports.set("get_property", lua_get_property)?;
    // exports.set("set_property", lua_set_property)?;
    // exports.set("execute_code", lua_execute_code)?;
    // exports.set("create_reactive_dict", lua_create_reactive_dict)?;
    // exports.set("get_reactive_dict", lua_get_reactive_dict)?;
    
    // Register RAPI functions
    let rapi = create_rapi_table(lua)?;
    exports.set("RAPI", rapi)?;
    
    // Register the R (ReactiveObject) equivalent
    let reactive_obj = lua.create_table()?;
    
    // Implement __index metamethod for getting properties with support for nested access
    let get_prop_func = lua.create_function(|_lua, (_table, name): (LuaValue, String)| -> LuaResult<LuaValue> {
        let name_clone = name.clone();
        
        // Check if this is a nested property access like "obj.nested.value"
        if name.contains('.') {
            let parts: Vec<&str> = name.split('.').collect();
            let base_name = parts[0];
            
            match get_property_impl(base_name.to_string()) {
                Ok(mut dsl_value) => {
                    // Navigate through nested properties
                    for part in &parts[1..] {
                        match dsl_value {
                            DSLValue::Map(ref map) => {
                                match map.get(*part) {
                                    Some(nested_value) => dsl_value = nested_value.clone(),
                                    None => return Ok(LuaValue::Nil),
                                }
                            }
                            DSLValue::String(ref s) => {
                                // Try to parse as JSON to access nested properties
                                match serde_json::from_str::<serde_json::Value>(s) {
                                    Ok(json_val) => {
                                        let nested_val = extract_nested_json_value(json_val, &parts[1..]);
                                        return dsl_value_to_lua_value(_lua, nested_val)
                                            .map_err(|e| LuaError::external(format!("Failed to convert DSL value: {}", e)));
                                    }
                                    Err(_) => return Ok(LuaValue::Nil),
                                }
                            }
                            _ => return Ok(LuaValue::Nil),
                        }
                    }
                    // If the final value is a Map, wrap it in a ReactiveDict table
                    if let DSLValue::Map(_) = &dsl_value {
                        let dict = _lua.create_table()?;
                        
                        // Convert the DSL map to Lua table
                        if let DSLValue::Map(map) = dsl_value {
                            for (key, value) in map {
                                if let Ok(lua_val) = dsl_value_to_lua_value(_lua, value) {
                                    let _ = dict.set(_lua.create_string(&key)?, lua_val);
                                }
                            }
                        }
                        
                        // Set metatable for reactive behavior
                        let meta = _lua.create_table()?;
                        meta.set("__index", _lua.create_function(|_lua_inner, (dict_inner, key): (LuaTable, LuaValue)| -> LuaResult<LuaValue> {
                            match dict_inner.get(key.clone()) {
                                Ok(value) => Ok(value),
                                Err(_) => {
                                    // If the key is not in the table, return nil
                                    Ok(LuaValue::Nil)
                                }
                            }
                        })?)?;
                        meta.set("__newindex", _lua.create_function(|_lua_inner, (dict_inner, key, value): (LuaTable, LuaValue, LuaValue)| -> LuaResult<()> {
                            dict_inner.set(key, value)?;
                            Ok(())
                        })?)?;
                        dict.set_metatable(Some(meta));
                        
                        Ok(LuaValue::Table(dict))
                    } else {
                        dsl_value_to_lua_value(_lua, dsl_value)
                            .map_err(|e| LuaError::external(format!("Failed to convert DSL value: {}", e)))
                    }
                }
                Err(e) => Err(LuaError::external(format!("Failed to get property: {}", e))),
            }
        } else {
            // First, check if this property name has been registered as a ReactiveDict
            if let Some(dict_table) = REACTIVE_DICT_REGISTRY.with(|registry| {
                registry.borrow().get(&name_clone).cloned()
            }) {
                // If it's in the registry, return the registered table directly
                return Ok(LuaValue::Table(dict_table));
            }
            
            // Otherwise, get it from the reactive system
            match get_property_impl(name) {
                Ok(dsl_value) => {
                    // For other values, convert normally
                    // If the value is a Map, wrap it in a ReactiveDict table
                    if let DSLValue::Map(_) = &dsl_value {
                        let dict = _lua.create_table()?;
                        
                        // Convert the DSL map to Lua table
                        if let DSLValue::Map(map) = dsl_value {
                            for (key, value) in map {
                                if let Ok(lua_val) = dsl_value_to_lua_value(_lua, value) {
                                    let _ = dict.set(_lua.create_string(&key)?, lua_val);
                                }
                            }
                        }
                        
                        // Set metatable for reactive behavior
                        let meta = _lua.create_table()?;
                        meta.set("__index", _lua.create_function(|_lua_inner, (dict_inner, key): (LuaTable, LuaValue)| -> LuaResult<LuaValue> {
                            match dict_inner.get(key.clone()) {
                                Ok(value) => Ok(value),
                                Err(_) => {
                                    // If the key is not in the table, return nil
                                    Ok(LuaValue::Nil)
                                }
                            }
                        })?)?;
                        meta.set("__newindex", _lua.create_function(|_lua_inner, (dict_inner, key, value): (LuaTable, LuaValue, LuaValue)| -> LuaResult<()> {
                            dict_inner.set(key, value)?;
                            Ok(())
                        })?)?;
                        dict.set_metatable(Some(meta));
                        
                        Ok(LuaValue::Table(dict))
                    } else {
                        dsl_value_to_lua_value(_lua, dsl_value)
                            .map_err(|e| LuaError::external(format!("Failed to convert DSL value: {}", e)))
                    }
                },
                Err(e) => Err(LuaError::external(format!("Failed to get property: {}", e))),
            }
        }
    })?;
    
    // Implement __newindex metamethod for setting properties with support for nested access
    let set_prop_func = lua.create_function(|_lua, (_table, name, value): (LuaValue, String, LuaValue)| -> LuaResult<()> {
        // Check if this is a nested property access like "obj.nested.value"
        if name.contains('.') {
            let parts: Vec<&str> = name.split('.').collect();
            let base_name = parts[0];
            let nested_path = parts[1..].join(".");
            
            // Get the base object
            match get_property_impl(base_name.to_string()) {
                Ok(dsl_value) => {
                    // Convert the new value to DSLValue
                    let new_dsl_value = lua_value_to_dsl_value(value)
                        .map_err(|e| LuaError::external(format!("Failed to convert value: {}", e)))?;
                    
                    // Set the nested value in the existing object
                    let updated_dsl_value = set_nested_dsl_value(dsl_value, &nested_path, new_dsl_value);
                    
                    // Save the updated object back to the reactive system
                    match set_property_impl(base_name.to_string(), dsl_value_to_lua_value(_lua, updated_dsl_value).unwrap()) {
                        Ok(_) => Ok(()),
                        Err(e) => Err(LuaError::external(format!("Failed to set property: {}", e))),
                    }
                }
                Err(_) => {
                    // If the base object doesn't exist, create it as a nested structure
                    let new_dsl_value = lua_value_to_dsl_value(value)
                        .map_err(|e| LuaError::external(format!("Failed to convert value: {}", e)))?;
                    
                    let mut nested_obj = new_dsl_value;
                    for part in parts.iter().rev() {
                        if *part != base_name {
                            let mut map = std::collections::HashMap::new();
                            map.insert(part.to_string(), nested_obj);
                            nested_obj = DSLValue::Map(map);
                        }
                    }
                    
                    match set_property_impl(base_name.to_string(), dsl_value_to_lua_value(_lua, nested_obj).unwrap()) {
                        Ok(_) => Ok(()),
                        Err(e) => Err(LuaError::external(format!("Failed to set property: {}", e))),
                    }
                }
            }
        } else {
            match set_property_impl(name, value) {
                Ok(_) => Ok(()),
                Err(e) => Err(LuaError::external(format!("Failed to set property: {}", e))),
            }
        }
    })?;
    
    reactive_obj.set_metatable(Some(lua.create_table_from([
        ("__index", get_prop_func),
        ("__newindex", set_prop_func),
    ])?));
    
    // Register RAPI (Reactive API Object) equivalent
    let rapi_obj = lua.create_table()?;
    
    // Add get_property function to RAPI with support for nested access (like "obj.nested.value")
    rapi_obj.set("get_property", lua.create_function(|lua, name: String| -> LuaResult<LuaValue> {
        let name_clone = name.clone();
        
        // Check if this is a nested property access like "obj.nested.value"
        if name.contains('.') {
            let parts: Vec<&str> = name.split('.').collect();
            let base_name = parts[0];
            
            match get_property_impl(base_name.to_string()) {
                Ok(mut dsl_value) => {
                    // Navigate through nested properties
                    for part in &parts[1..] {
                        match dsl_value {
                            DSLValue::Map(ref map) => {
                                match map.get(*part) {
                                    Some(nested_value) => dsl_value = nested_value.clone(),
                                    None => return Ok(LuaValue::Nil),
                                }
                            }
                            DSLValue::String(ref s) => {
                                // Try to parse as JSON to access nested properties
                                match serde_json::from_str::<serde_json::Value>(s) {
                                    Ok(json_val) => {
                                        let nested_val = extract_nested_json_value(json_val, &parts[1..]);
                                        return dsl_value_to_lua_value(lua, nested_val)
                                            .map_err(|e| LuaError::external(format!("Failed to convert DSL value: {}", e)));
                                    }
                                    Err(_) => return Ok(LuaValue::Nil),
                                }
                            }
                            _ => return Ok(LuaValue::Nil),
                        }
                    }
                    // If the final value is a Map, wrap it in a ReactiveDict table
                    if let DSLValue::Map(_) = &dsl_value {
                        let dict = lua.create_table()?;
                        
                        // Convert the DSL map to Lua table
                        if let DSLValue::Map(map) = dsl_value {
                            for (key, value) in map {
                                if let Ok(lua_val) = dsl_value_to_lua_value(lua, value) {
                                    let _ = dict.set(lua.create_string(&key)?, lua_val);
                                }
                            }
                        }
                        
                        // Set metatable for reactive behavior
                        let meta = lua.create_table()?;
                        meta.set("__index", lua.create_function(|_lua_inner, (dict_inner, key): (LuaTable, LuaValue)| -> LuaResult<LuaValue> {
                            match dict_inner.get(key.clone()) {
                                Ok(value) => Ok(value),
                                Err(_) => {
                                    // If the key is not in the table, return nil
                                    Ok(LuaValue::Nil)
                                }
                            }
                        })?)?;
                        meta.set("__newindex", lua.create_function(|_lua_inner, (dict_inner, key, value): (LuaTable, LuaValue, LuaValue)| -> LuaResult<()> {
                            dict_inner.set(key, value)?;
                            Ok(())
                        })?)?;
                        dict.set_metatable(Some(meta));
                        
                        Ok(LuaValue::Table(dict))
                    } else {
                        dsl_value_to_lua_value(lua, dsl_value)
                            .map_err(|e| LuaError::external(format!("Failed to convert DSL value: {}", e)))
                    }
                }
                Err(e) => Err(LuaError::external(format!("Failed to get property: {}", e))),
            }
        } else {
            // First, check if this property name has been registered as a ReactiveDict
            if let Some(dict_table) = REACTIVE_DICT_REGISTRY.with(|registry| {
                registry.borrow().get(&name_clone).cloned()
            }) {
                // If it's in the registry, return the registered table directly
                return Ok(LuaValue::Table(dict_table));
            }
            
            // Otherwise, get it from the reactive system
            match get_property_impl(name.clone()) {
                Ok(dsl_value) => {
                    // If the value is a Map (like a ReactiveDict), we might want to wrap it specially
                    if let DSLValue::Map(_) = &dsl_value {
                        // Create a ReactiveDict for map values to enable nested access
                        let dict = lua.create_table()?;
                        
                        // Convert the DSL map to Lua table
                        if let DSLValue::Map(map) = dsl_value {
                            for (key, value) in map {
                                if let Ok(lua_val) = dsl_value_to_lua_value(lua, value) {
                                    let _ = dict.set(lua.create_string(&key)?, lua_val);
                                }
                            }
                        }
                        
                        // Set metatable for reactive behavior
                        let meta = lua.create_table()?;
                        meta.set("__index", lua.create_function(|_lua_inner, (dict_inner, key): (LuaTable, LuaValue)| -> LuaResult<LuaValue> {
                            match dict_inner.get(key.clone()) {
                                Ok(value) => Ok(value),
                                Err(_) => {
                                    // If the key is not in the table, return nil
                                    Ok(LuaValue::Nil)
                                }
                            }
                        })?)?;
                        meta.set("__newindex", lua.create_function(|_lua_inner, (dict_inner, key, value): (LuaTable, LuaValue, LuaValue)| -> LuaResult<()> {
                            dict_inner.set(key, value)?;
                            Ok(())
                        })?)?;
                        dict.set_metatable(Some(meta));
                        
                        Ok(LuaValue::Table(dict))
                    } else {
                        dsl_value_to_lua_value(lua, dsl_value)
                            .map_err(|e| LuaError::external(format!("Failed to convert DSL value: {}", e)))
                    }
                },
                Err(e) => Err(LuaError::external(format!("Failed to get property: {}", e))),
            }
        }
    })?)?;
    
    // Add set_property function to RAPI with support for nested access (like "obj.nested.value")
    rapi_obj.set("set_property", lua.create_function(|_lua, (name, value): (String, LuaValue)| -> LuaResult<()> {
        // Check if this is a nested property access like "obj.nested.value"
        if name.contains('.') {
            let parts: Vec<&str> = name.split('.').collect();
            let base_name = parts[0];
            let nested_path = parts[1..].join(".");
            
            // Get the base object
            match get_property_impl(base_name.to_string()) {
                Ok(dsl_value) => {
                    // Convert the new value to DSLValue
                    let new_dsl_value = lua_value_to_dsl_value(value)
                        .map_err(|e| LuaError::external(format!("Failed to convert value: {}", e)))?;
                    
                    // Set the nested value in the existing object
                    let updated_dsl_value = set_nested_dsl_value(dsl_value, &nested_path, new_dsl_value);
                    
                    // Save the updated object back to the reactive system
                    match set_property_impl(base_name.to_string(), dsl_value_to_lua_value(_lua, updated_dsl_value).unwrap()) {
                        Ok(_) => Ok(()),
                        Err(e) => Err(LuaError::external(format!("Failed to set property: {}", e))),
                    }
                }
                Err(_) => {
                    // If the base object doesn't exist, create it as a nested structure
                    let new_dsl_value = lua_value_to_dsl_value(value)
                        .map_err(|e| LuaError::external(format!("Failed to convert value: {}", e)))?;
                    
                    let mut nested_obj = new_dsl_value;
                    for part in parts.iter().rev() {
                        if *part != base_name {
                            let mut map = std::collections::HashMap::new();
                            map.insert(part.to_string(), nested_obj);
                            nested_obj = DSLValue::Map(map);
                        }
                    }
                    
                    match set_property_impl(base_name.to_string(), dsl_value_to_lua_value(_lua, nested_obj).unwrap()) {
                        Ok(_) => Ok(()),
                        Err(e) => Err(LuaError::external(format!("Failed to set property: {}", e))),
                    }
                }
            }
        } else {
            match set_property_impl(name, value) {
                Ok(_) => Ok(()),
                Err(e) => Err(LuaError::external(format!("Failed to set property: {}", e))),
            }
        }
    })?)?;
    
    // Add define_property function to RAPI
    rapi_obj.set("define_property", lua.create_function(|_lua, (name, value): (String, LuaValue)| -> LuaResult<()> {
        match define_property_impl(name, value) {
            Ok(_) => Ok(()),
            Err(e) => Err(LuaError::external(format!("Failed to define property: {}", e))),
        }
    })?)?;
    
    // Create ReactiveDict constructor function
    let reactive_dict = lua.create_function(|lua, initial_value: Option<LuaTable>| -> LuaResult<LuaTable> {
        let dict = lua.create_table()?;
        
        // Copy initial values if provided
        if let Some(initial) = initial_value {
            for pair in initial.pairs::<LuaValue, LuaValue>() {
                let (key, value) = pair?;
                dict.set(key, value)?;
            }
        }
        
        // Set metatable for reactive behavior
        let meta = lua.create_table()?;
        meta.set("__index", lua.create_function(|_lua, (dict, key): (LuaTable, LuaValue)| -> LuaResult<LuaValue> {
            // Try to get the key from the table first
            match dict.get(key.clone()) {
                Ok(value) => Ok(value),
                Err(_) => {
                    // If the key is not in the table, return nil
                    Ok(LuaValue::Nil)
                }
            }
        })?)?;
        meta.set("__newindex", lua.create_function(|_lua, (dict, key, value): (LuaTable, LuaValue, LuaValue)| -> LuaResult<()> {
            // Set the value in the table
            dict.set(key, value.clone())?;
            Ok(())
        })?)?;
        dict.set_metatable(Some(meta));
        
        Ok(dict)
    })?;
    
    rapi_obj.set("ReactiveDict", reactive_dict)?;
    
    // Add the objects to exports
    exports.set("R", reactive_obj)?;
    exports.set("RAPI", rapi_obj)?;
    
    Ok(exports)
}

/// The main ReactiveLuaExtension struct that interfaces with the reactive engine
pub struct ReactiveLuaExtension {
    #[allow(dead_code)]
    engine: Arc<ReactiveEngine>,
    runtime: DSLRuntimeRef,
}

impl ReactiveLuaExtension {
    pub fn new(engine: Arc<ReactiveEngine>, runtime: DSLRuntimeRef) -> Self {
        Self { engine, runtime }
    }
    
    /// Execute Lua code with reactive objects available using the provided runtime
    pub async fn execute_with_reactive_objects_async(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
        let code_str = code.to_string();
        let runtime = self.runtime.clone();
        
        // Execute in a blocking task to avoid issues with async context
        let result = tokio::task::spawn_blocking(move || {
            // Set the runtime reference for use by Lua functions in this thread
            set_runtime_ref(runtime.clone());
            let lua = Lua::new();
            
            // Register the reactive API directly
            let exports = register_reactive_api(&lua)
                .map_err(|e| anyhow::anyhow!("Failed to register reactive API: {}", e))?;
            
            // Debug: check if RAPI exists
            match exports.get::<LuaTable>("RAPI") {
                Ok(rapi_table) => {
                    println!("RAPI table found in exports");
                    let _ = rapi_table; // Suppress unused warning
                }
                Err(_) => {
                    println!("RAPI table NOT found in exports");
                }
            }
            
            // Set global R and RAPI objects
            lua.globals().set("R", exports.get("R").unwrap_or_else(|_| lua.create_table().unwrap()))
                .map_err(|e| anyhow::anyhow!("Failed to set R: {}", e))?;
            lua.globals().set("RAPI", exports.get("RAPI").unwrap_or_else(|_| lua.create_table().unwrap()))
                .map_err(|e| anyhow::anyhow!("Failed to set RAPI: {}", e))?;
            
            // Execute the provided code
            match lua.load(&code_str).exec() {
                Ok(_) => Ok(DSLValue::String("Lua execution completed".to_string())),
                Err(e) => Err(anyhow::anyhow!("Lua execution error: {}", e)),
            }
        }).await
        .map_err(|e| anyhow::anyhow!("Task execution error: {}", e))?
        .map_err(|e| anyhow::anyhow!("Lua error: {}", e));

        // Clear the runtime reference
        clear_runtime_ref();
        
        result
    }
    
    /// Execute Lua code with reactive objects available using the provided runtime (sync wrapper)
    pub fn execute_with_reactive_objects(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
        // Check if we're already in a tokio runtime
        if tokio::runtime::Handle::try_current().is_ok() {
            // We're in a runtime, use block_in_place
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    self.execute_with_reactive_objects_async(code).await
                })
            })
        } else {
            // Not in a runtime, create a new one
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                self.execute_with_reactive_objects_async(code).await
            })
        }
    }
}

// Helper functions for future use
#[allow(dead_code)]
pub fn dsl_value_to_lua_value_helper(lua: &Lua, value: DSLValue) -> Result<LuaValue, anyhow::Error> {
    dsl_value_to_lua_value(lua, value)
}

#[allow(dead_code)]
pub fn lua_value_to_dsl_value_helper(value: LuaValue) -> Result<DSLValue, anyhow::Error> {
    lua_value_to_dsl_value(value)
}

// ==================== RAPI Property Management Functions ====================

fn lua_rapi_define_property(lua: &Lua, (name, value): (String, LuaValue)) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    let dsl_value = lua_value_to_dsl_value(value)
        .map_err(|e| LuaError::external(format!("Failed to convert Lua value: {}", e)))?;
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                runtime.define_property(&name, dsl_value).await
                    .map_err(|e| LuaError::external(format!("Failed to define property: {}", e)))?;
                Ok(true)
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

fn lua_rapi_get_property(lua: &Lua, name: String) -> LuaResult<LuaValue> {
    let dsl_value = get_property_impl(name)
        .map_err(|e| LuaError::external(format!("Failed to get property: {}", e)))?;
    dsl_value_to_lua_value(lua, dsl_value)
        .map_err(|e| LuaError::external(format!("Failed to convert DSL value: {}", e)))
}

fn lua_rapi_set_property(lua: &Lua, (name, value): (String, LuaValue)) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    let dsl_value = lua_value_to_dsl_value(value)
        .map_err(|e| LuaError::external(format!("Failed to convert Lua value: {}", e)))?;
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let prop = runtime.get_property(&name).await
                    .map_err(|e| LuaError::external(format!("Property not found: {}", e)))?;
                prop.set_value(dsl_value).await
                    .map_err(|e| LuaError::external(format!("Failed to set property: {}", e)))?;
                Ok(true)
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

fn lua_rapi_get_all_properties(lua: &Lua, _: ()) -> LuaResult<LuaTable> {
    let runtime = get_runtime_from_lua(lua)?;
    let properties = TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                runtime.get_all_properties().await
                    .map_err(|e| LuaError::external(format!("Failed to get properties: {}", e)))
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })?;
    
    let result = lua.create_table()?;
    for (name, _prop) in properties {
        let value = get_property_impl(name.clone())
            .map_err(|e| LuaError::external(format!("Failed to get property value: {}", e)))?;
        let lua_value = dsl_value_to_lua_value(lua, value)
            .map_err(|e| LuaError::external(format!("Failed to convert DSL value: {}", e)))?;
        result.set(name, lua_value)?;
    }
    Ok(result)
}

fn lua_rapi_delete_property(_lua: &Lua, name: String) -> LuaResult<bool> {
    // For now, return a placeholder implementation
    // In a full implementation, this would remove the property from the engine
    println!("RAPI.deleteProperty('{}') - not fully implemented", name);
    Ok(true)
}

fn lua_rapi_subscribe_to_property(_lua: &Lua, (name, _callback): (String, LuaFunction)) -> LuaResult<bool> {
    // Note: LuaFunction is not Send + Sync, so we can't use it in async callbacks
    // For now, we'll just log the subscription
    println!("RAPI.subscribeToProperty('{}') - subscription mechanism not fully implemented due to Lua thread safety", name);
    Ok(true)
}

// ==================== RAPI Computation Management Functions ====================

fn lua_rapi_define_computation(lua: &Lua, (name, code, dependencies, _options): (String, String, Option<Vec<String>>, Option<LuaTable>)) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    let deps = dependencies.unwrap_or_default();
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                runtime.define_computation(&name, &code, deps).await
                    .map_err(|e| LuaError::external(format!("Failed to define computation: {}", e)))?;
                Ok(true)
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

fn lua_rapi_get_computation(lua: &Lua, name: String) -> LuaResult<LuaTable> {
    let runtime = get_runtime_from_lua(lua)?;
    let _computation = TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })?;
    
    // Return a proxy table representing the computation
    let proxy = lua.create_table()?;
    proxy.set("name", name.clone())?;
    let name_clone = name.clone();
    proxy.set("execute", lua.create_function(move |lua, _: ()| -> LuaResult<LuaValue> {
        lua_rapi_execute_computation(lua, name_clone.clone())
    })?)?;
    Ok(proxy)
}

fn lua_rapi_mark_computation_dirty(lua: &Lua, name: String) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                runtime.mark_computation_dirty(&name).await
                    .map_err(|e| LuaError::external(format!("Failed to mark computation dirty: {}", e)))?;
                Ok(true)
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

fn lua_rapi_is_computation_dirty(lua: &Lua, name: String) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    let is_dirty = runtime.is_computation_dirty(&name);
    Ok(is_dirty)
}

fn lua_rapi_execute_computation(lua: &Lua, name: String) -> LuaResult<LuaValue> {
    let runtime = get_runtime_from_lua(lua)?;
    
    let result = TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let computation = runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))?;
                computation.execute().await
                    .map_err(|e| LuaError::external(format!("Failed to execute computation: {}", e)))
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })?;
    
    dsl_value_to_lua_value(lua, result)
        .map_err(|e| LuaError::external(format!("Failed to convert result: {}", e)))
}

fn lua_rapi_get_computation_result(lua: &Lua, name: String) -> LuaResult<LuaValue> {
    let runtime = get_runtime_from_lua(lua)?;
    
    let result = TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let computation = runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))?;
                computation.get_result()
                    .map_err(|e| LuaError::external(format!("Failed to get result: {}", e)))
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })?;
    
    dsl_value_to_lua_value(lua, result)
        .map_err(|e| LuaError::external(format!("Failed to convert result: {}", e)))
}

fn lua_rapi_get_computation_exception(lua: &Lua, name: String) -> LuaResult<Option<String>> {
    let runtime = get_runtime_from_lua(lua)?;
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let computation = runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))?;
                computation.get_exception()
                    .map_err(|e| LuaError::external(format!("Failed to get exception: {}", e)))
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

fn lua_rapi_cancel_computation(lua: &Lua, name: String) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let computation = runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))?;
                computation.cancel().await
                    .map_err(|e| LuaError::external(format!("Failed to cancel computation: {}", e)))?;
                Ok(true)
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

fn lua_rapi_get_execution_stats(lua: &Lua, name: String) -> LuaResult<LuaTable> {
    let runtime = get_runtime_from_lua(lua)?;
    
    let stats = TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let computation = runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))?;
                Ok(computation.execution_stats())
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })?;
    
    let result = lua.create_table()?;
    result.set("execution_count", stats.execution_count)?;
    if let Some(time) = stats.last_execution_time {
        result.set("last_execution_time", time.as_millis())?;
    }
    if let Some(avg) = stats.average_execution_time {
        result.set("average_execution_time", avg.as_millis())?;
    }
    if let Some(error) = &stats.last_error {
        result.set("last_error", error.clone())?;
    }
    result.set("consecutive_error_count", stats.consecutive_error_count)?;
    Ok(result)
}

// ==================== RAPI Lifecycle Management Functions ====================

fn lua_rapi_get_computation_chain(lua: &Lua, name: String) -> LuaResult<LuaTable> {
    let runtime = get_runtime_from_lua(lua)?;
    
    let chain = TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let computation = runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))?;
                Ok(computation.get_dependents())
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })?;
    
    let result = lua.create_table()?;
    for (i, dep) in chain.iter().enumerate() {
        result.set(i + 1, dep.clone())?;
    }
    Ok(result)
}

fn lua_rapi_get_all_computations(lua: &Lua, _: ()) -> LuaResult<LuaTable> {
    let runtime = get_runtime_from_lua(lua)?;
    
    let computations = TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                runtime.get_all_computations().await
                    .map_err(|e| LuaError::external(format!("Failed to get computations: {}", e)))
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })?;
    
    let result = lua.create_table()?;
    for (name, _comp) in computations {
        result.set(name, true)?;
    }
    Ok(result)
}

fn lua_rapi_get_computation_dependencies(lua: &Lua, name: String) -> LuaResult<LuaTable> {
    let runtime = get_runtime_from_lua(lua)?;
    
    let dependencies = TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let computation = runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))?;
                Ok(computation.dependencies())
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })?;
    
    let result = lua.create_table()?;
    for (i, dep) in dependencies.iter().enumerate() {
        result.set(i + 1, dep.clone())?;
    }
    Ok(result)
}

fn lua_rapi_get_property_dependents(lua: &Lua, name: String) -> LuaResult<LuaTable> {
    // Placeholder implementation
    let result = lua.create_table()?;
    println!("RAPI.getPropertyDependents('{}') - not fully implemented", name);
    Ok(result)
}

fn lua_rapi_swap_dependencies(lua: &Lua, (old_prop, new_prop): (String, String)) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                runtime.swap_dependencies(&old_prop, &new_prop).await
                    .map_err(|e| LuaError::external(format!("Failed to swap dependencies: {}", e)))?;
                Ok(true)
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

fn lua_rapi_rebind_computation(lua: &Lua, (name, new_dependencies): (String, Vec<String>)) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                runtime.rebind_computation(&name, &new_dependencies).await
                    .map_err(|e| LuaError::external(format!("Failed to rebind computation: {}", e)))?;
                Ok(true)
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

// ==================== RAPI Performance & Resource Management Functions ====================

fn lua_rapi_throttle_computation(_lua: &Lua, (name, interval): (String, u64)) -> LuaResult<bool> {
    println!("RAPI.throttleComputation('{}', {}) - not fully implemented", name, interval);
    Ok(true)
}

fn lua_rapi_debounce_computation(_lua: &Lua, (name, delay): (String, u64)) -> LuaResult<bool> {
    println!("RAPI.debounceComputation('{}', {}) - not fully implemented", name, delay);
    Ok(true)
}

fn lua_rapi_set_concurrency_limit(_lua: &Lua, limit: u32) -> LuaResult<bool> {
    println!("RAPI.setConcurrencyLimit({}) - not fully implemented", limit);
    Ok(true)
}

fn lua_rapi_set_hang_timeout(_lua: &Lua, (name, timeout): (String, u64)) -> LuaResult<bool> {
    println!("RAPI.setHangTimeout('{}', {}) - not fully implemented", name, timeout);
    Ok(true)
}

fn lua_rapi_check_hang(_lua: &Lua, name: String) -> LuaResult<bool> {
    println!("RAPI.checkHang('{}') - not fully implemented", name);
    Ok(false)
}

fn lua_rapi_set_resource_limit(_lua: &Lua, (resource, limit): (String, u64)) -> LuaResult<bool> {
    println!("RAPI.setResourceLimit('{}', {}) - not fully implemented", resource, limit);
    Ok(true)
}

// ==================== RAPI Snapshot & State Management Functions ====================

fn lua_rapi_create_snapshot(lua: &Lua, (include_computations,): (Option<bool>,)) -> LuaResult<LuaTable> {
    let snapshot = lua.create_table()?;
    snapshot.set("timestamp", std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs())?;
    snapshot.set("include_computations", include_computations.unwrap_or(true))?;
    println!("RAPI.createSnapshot() - not fully implemented");
    Ok(snapshot)
}

fn lua_rapi_load_snapshot(_lua: &Lua, _snapshot: LuaTable) -> LuaResult<bool> {
    println!("RAPI.loadSnapshot() - not fully implemented");
    Ok(true)
}

fn lua_rapi_export_snapshot(_lua: &Lua, filepath: String) -> LuaResult<bool> {
    println!("RAPI.exportSnapshot('{}') - not fully implemented", filepath);
    Ok(true)
}

fn lua_rapi_import_snapshot(_lua: &Lua, filepath: String) -> LuaResult<bool> {
    println!("RAPI.importSnapshot('{}') - not fully implemented", filepath);
    Ok(true)
}

fn lua_rapi_get_promise_state(lua: &Lua, name: String) -> LuaResult<LuaTable> {
    let state = lua.create_table()?;
    let name_clone = name.clone();
    state.set("name", name_clone)?;
    state.set("status", "pending")?;
    println!("RAPI.getPromiseState('{}') - not fully implemented", name);
    Ok(state)
}

fn lua_rapi_get_context_state(_lua: &Lua, key: String) -> LuaResult<LuaValue> {
    println!("RAPI.getContextState('{}') - not fully implemented", key);
    Ok(LuaValue::Nil)
}

fn lua_rapi_set_context_state(_lua: &Lua, (key, _value): (String, LuaValue)) -> LuaResult<bool> {
    println!("RAPI.setContextState('{}', ...) - not fully implemented", key);
    Ok(true)
}

// ==================== RAPI Error Handling & Recovery Functions ====================

fn lua_rapi_define_computation_with_fallback(_lua: &Lua, (_name, _code, _fallback): (String, String, LuaValue)) -> LuaResult<bool> {
    println!("RAPI.defineComputationWithFallback() - not fully implemented");
    Ok(true)
}

fn lua_rapi_set_error_handler(_lua: &Lua, (name, _handler): (String, LuaFunction)) -> LuaResult<bool> {
    println!("RAPI.setErrorHandler('{}', ...) - not fully implemented", name);
    Ok(true)
}

fn lua_rapi_set_error_propagation(lua: &Lua, (name, propagate): (String, bool)) -> LuaResult<bool> {
    let runtime = get_runtime_from_lua(lua)?;
    
    TOKIO_RT.with(|rt| {
        if let Some(rt) = rt.borrow().as_ref() {
            rt.block_on(async {
                let computation = runtime.get_computation(&name).await
                    .map_err(|e| LuaError::external(format!("Computation not found: {}", e)))?;
                computation.set_error_propagation(propagate);
                Ok(true)
            })
        } else {
            Err(LuaError::external("Tokio runtime not available"))
        }
    })
}

fn lua_rapi_set_recovery_strategy(_lua: &Lua, (name, strategy): (String, String)) -> LuaResult<bool> {
    println!("RAPI.setRecoveryStrategy('{}', '{}') - not fully implemented", name, strategy);
    Ok(true)
}

fn lua_rapi_handle_exception_group(_lua: &Lua, _handler: LuaFunction) -> LuaResult<bool> {
    println!("RAPI.handleExceptionGroup(...) - not fully implemented");
    Ok(true)
}

fn lua_rapi_get_hang_report(lua: &Lua, _: ()) -> LuaResult<LuaTable> {
    let report = lua.create_table()?;
    report.set("status", "no_hangs")?;
    println!("RAPI.getHangReport() - not fully implemented");
    Ok(report)
}

// ==================== RAPI Advanced Reactive Patterns ====================

fn lua_rapi_pipe(_lua: &Lua, (initial_value, _operations): (LuaValue, Vec<LuaValue>)) -> LuaResult<LuaValue> {
    println!("RAPI.pipe() - not fully implemented");
    Ok(initial_value)
}

fn lua_rapi_effect(_lua: &Lua, (_fn_ref, _dependencies): (LuaFunction, Vec<String>)) -> LuaResult<bool> {
    println!("RAPI.effect() - not fully implemented");
    Ok(true)
}

fn lua_rapi_watch(_lua: &Lua, (property, _callback): (String, LuaFunction)) -> LuaResult<bool> {
    println!("RAPI.watch('{}', ...) - not fully implemented", property);
    Ok(true)
}

fn lua_rapi_combine(lua: &Lua, sources: Vec<LuaValue>) -> LuaResult<LuaTable> {
    let result = lua.create_table()?;
    for (i, source) in sources.iter().enumerate() {
        result.set(i + 1, source.clone())?;
    }
    println!("RAPI.combine() - not fully implemented");
    Ok(result)
}

fn lua_rapi_conditional_compute(_lua: &Lua, (_condition, _true_fn_ref, _false_fn_ref): (LuaValue, LuaFunction, Option<LuaFunction>)) -> LuaResult<LuaValue> {
    println!("RAPI.conditionalCompute() - not fully implemented");
    Ok(LuaValue::Nil)
}

fn lua_rapi_fire_and_forget(_lua: &Lua, name: String) -> LuaResult<bool> {
    println!("RAPI.fireAndForget('{}') - not fully implemented", name);
    Ok(true)
}

// ==================== RAPI Batch & Transaction Operations ====================

fn lua_rapi_batch_update(_lua: &Lua, _updates: LuaTable) -> LuaResult<bool> {
    println!("RAPI.batchUpdate() - not fully implemented");
    Ok(true)
}

fn lua_rapi_start_transaction(_lua: &Lua, _: ()) -> LuaResult<u64> {
    println!("RAPI.startTransaction() - not fully implemented");
    Ok(1)
}

fn lua_rapi_commit_transaction(_lua: &Lua, transaction_id: u64) -> LuaResult<bool> {
    println!("RAPI.commitTransaction({}) - not fully implemented", transaction_id);
    Ok(true)
}

fn lua_rapi_rollback_transaction(_lua: &Lua, transaction_id: u64) -> LuaResult<bool> {
    println!("RAPI.rollbackTransaction({}) - not fully implemented", transaction_id);
    Ok(true)
}

fn lua_rapi_atomic_swap(_lua: &Lua, _operations: Vec<LuaValue>) -> LuaResult<bool> {
    println!("RAPI.atomicSwap() - not fully implemented");
    Ok(true)
}

// Helper function to get runtime reference
fn get_runtime_from_lua(_lua: &Lua) -> Result<DSLRuntimeRef, LuaError> {
    RUNTIME_REF.with(|r| {
        r.borrow().clone()
            .ok_or_else(|| LuaError::external("Runtime not initialized"))
    })
}