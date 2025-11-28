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
pub fn register_reactive_api(lua: &Lua) -> LuaResult<LuaTable> {
    // Create the exports table
    let exports = lua.create_table()?;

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
            let reactive_core = register_reactive_api(&lua)
                .map_err(|e| anyhow::anyhow!("Failed to register reactive API: {}", e))?;
            
            // Set global R and RAPI objects
            lua.globals().set("R", reactive_core.get("R").unwrap_or_else(|_| lua.create_table().unwrap()))
                .map_err(|e| anyhow::anyhow!("Failed to set R: {}", e))?;
            lua.globals().set("RAPI", reactive_core.get("RAPI").unwrap_or_else(|_| lua.create_table().unwrap()))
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
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            self.execute_with_reactive_objects_async(code).await
        })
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