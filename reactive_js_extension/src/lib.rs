use std::sync::{Arc, Mutex};
use quick_js::{Context, JsValue, ExecutionError};
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::{DSLRuntimeRef, DSLValue};

use std::sync::mpsc;
use std::thread;

// Message types for communication with the async thread
enum RuntimeMessage {
    GetProperty { name: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    SetProperty { name: String, value: DSLValue, response_tx: mpsc::Sender<Result<(), String>> },
    DefineProperty { name: String, value: DSLValue, response_tx: mpsc::Sender<Result<(), String>> },
    GetReactiveDict { name: String, path: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    SetReactiveDict { name: String, path: String, value: DSLValue, response_tx: mpsc::Sender<Result<(), String>> },
    SetRuntime { runtime: DSLRuntimeRef },
    Shutdown,
}

// Thread-local storage for message sender
thread_local! {
    static RUNTIME_SENDER: Mutex<Option<mpsc::Sender<RuntimeMessage>>> = Mutex::new(None);
}

// Helper function to start the async runtime thread
fn start_runtime_thread() -> mpsc::Sender<RuntimeMessage> {
    let (msg_tx, msg_rx) = mpsc::channel::<RuntimeMessage>();
    
    thread::spawn(move || {
        // Create a new runtime for this dedicated thread
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            // Keep track of the runtime reference
            let mut runtime_ref: Option<DSLRuntimeRef> = None;
            
            while let Ok(msg) = msg_rx.recv() {
                match msg {
                    RuntimeMessage::SetRuntime { runtime } => {
                        runtime_ref = Some(runtime);
                    }
                    RuntimeMessage::GetProperty { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let runtime = runtime.clone();
                            let name = name.clone();
                            
                            // Check if this is a nested property access
                            if name.contains('.') {
                                let parts: Vec<&str> = name.splitn(2, '.').collect();
                                let root_name = parts[0].to_string();
                                let path = parts[1].to_string();
                                
                                // Get the root property
                                let result = runtime.get_property(&root_name).await;
                                let result = match result {
                                    Ok(prop_ref) => {
                                        match prop_ref.get_value().await {
                                            Ok(dsl_value) => {
                                                // Extract nested value from object based on path
                                                extract_nested_value(dsl_value, &path)
                                            }
                                            Err(e) => Err(e.to_string()),
                                        }
                                    }
                                    Err(e) => Err(e.to_string()),
                                };
                                let _ = response_tx.send(result);
                            } else {
                                // Execute the async operation
                                let result = runtime.get_property(&name).await;
                                let result = match result {
                                    Ok(prop_ref) => {
                                        match prop_ref.get_value().await {
                                            Ok(val) => Ok(val),
                                            Err(e) => Err(e.to_string()),
                                        }
                                    }
                                    Err(e) => Err(e.to_string()),
                                };
                                
                                let _ = response_tx.send(result);
                            }
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::SetProperty { name, value, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let runtime = runtime.clone();
                            let name = name.clone();
                            let value = value.clone();
                            
                            // Check if this is a nested property update
                            if name.contains('.') {
                                let parts: Vec<&str> = name.splitn(2, '.').collect();
                                let root_name = parts[0].to_string();
                                let path = parts[1].to_string();
                                
                                // Get the root property
                                let result = runtime.get_property(&root_name).await;
                                let result = match result {
                                    Ok(prop_ref) => {
                                        let current_val = prop_ref.get_value().await.unwrap_or(DSLValue::Map(std::collections::HashMap::new()));
                                        let updated_val = set_nested_value(current_val, &path, value);
                                        prop_ref.set_value(updated_val).await
                                    }
                                    Err(_) => {
                                        // If root property doesn't exist, create it as a map with the nested path
                                        let map = std::collections::HashMap::new();
                                        // We need to create the nested structure
                                        let updated_val = set_nested_value(DSLValue::Map(map), &path, value);
                                        runtime.define_property(&root_name, updated_val).await.map(|_| ())
                                    }
                                };
                                
                                let result = match result {
                                    Ok(()) => Ok(()),
                                    Err(e) => Err(e.to_string()),
                                };
                                let _ = response_tx.send(result);
                            } else {
                                // Execute the async operation
                                let result = match runtime.get_property(&name).await {
                                    Ok(prop_ref) => prop_ref.set_value(value).await,
                                    Err(_) => runtime.define_property(&name, value).await.map(|_| ()),
                                };
                                
                                let result = match result {
                                    Ok(()) => Ok(()),
                                    Err(e) => Err(e.to_string()),
                                };
                                
                                let _ = response_tx.send(result);
                            }
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::DefineProperty { name, value, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let runtime = runtime.clone();
                            let name = name.clone();
                            let value = value.clone();
                            
                            // Check if this is a nested property definition (treat as set)
                            if name.contains('.') {
                                let parts: Vec<&str> = name.splitn(2, '.').collect();
                                let root_name = parts[0].to_string();
                                let path = parts[1].to_string();
                                
                                // Get the root property
                                let result = runtime.get_property(&root_name).await;
                                let result = match result {
                                    Ok(prop_ref) => {
                                        let current_val = prop_ref.get_value().await.unwrap_or(DSLValue::Map(std::collections::HashMap::new()));
                                        let updated_val = set_nested_value(current_val, &path, value);
                                        prop_ref.set_value(updated_val).await
                                    }
                                    Err(_) => {
                                        // If root property doesn't exist, create it as a map with the nested path
                                        let map = std::collections::HashMap::new();
                                        // We need to create the nested structure
                                        let updated_val = set_nested_value(DSLValue::Map(map), &path, value);
                                        runtime.define_property(&root_name, updated_val).await.map(|_| ())
                                    }
                                };
                                
                                let result = match result {
                                    Ok(()) => Ok(()),
                                    Err(e) => Err(e.to_string()),
                                };
                                let _ = response_tx.send(result);
                            } else {
                                // Execute the async operation
                                let result = runtime.define_property(&name, value).await.map(|_| ());
                                
                                let result = match result {
                                    Ok(()) => Ok(()),
                                    Err(e) => Err(e.to_string()),
                                };
                                
                                let _ = response_tx.send(result);
                            }
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetReactiveDict { name, path, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let runtime = runtime.clone();
                            let name = name.clone();
                            let path = path.clone();
                            
                            // Get the parent object and access the nested property
                            let result = runtime.get_property(&name).await;
                            let result = match result {
                                Ok(prop_ref) => {
                                    match prop_ref.get_value().await {
                                        Ok(dsl_value) => {
                                            // Extract nested value from object based on path
                                            extract_nested_value(dsl_value, &path)
                                        }
                                        Err(e) => Err(e.to_string()),
                                    }
                                }
                                Err(e) => Err(e.to_string()),
                            };
                            
                            let _ = response_tx.send(result);
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::SetReactiveDict { name, path, value, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let runtime = runtime.clone();
                            let name = name.clone();
                            let path = path.clone();
                            let value = value.clone();
                            
                            // Get the current object, modify it with the nested path, then save it back
                            let result = runtime.get_property(&name).await;
                            let result = match result {
                                Ok(prop_ref) => {
                                    let current_val = prop_ref.get_value().await.unwrap_or(DSLValue::Map(std::collections::HashMap::new()));
                                    let updated_val = set_nested_value(current_val, &path, value);
                                    prop_ref.set_value(updated_val).await
                                }
                                Err(_) => {
                                    // If property doesn't exist, create it as a map with the nested path
                                    let mut map = std::collections::HashMap::new();
                                    map.insert(path.clone(), value);
                                    let new_obj = DSLValue::Map(map);
                                    runtime.define_property(&name, new_obj).await.map(|_| ())
                                }
                            };
                            
                            let result = match result {
                                Ok(()) => Ok(()),
                                Err(e) => Err(e.to_string()),
                            };
                            
                            let _ = response_tx.send(result);
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::Shutdown => break,
                }
            }
        });
    });
    
    msg_tx
}

// Helper function to extract nested values from DSLValue::Map
fn extract_nested_value(dsl_value: DSLValue, path: &str) -> Result<DSLValue, String> {
    let path_parts: Vec<&str> = path.split('.').collect();
    
    let mut current_value = dsl_value;
    
    for part in path_parts {
        // If the current value is a string, try to parse it as JSON to access nested properties
        let next_value = match current_value {
            DSLValue::Map(ref map) => {
                match map.get(part) {
                    Some(val) => val.clone(),
                    None => return Err(format!("Path '{}' not found in object", part)),
                }
            }
            DSLValue::String(ref s) => {
                // Try to parse as JSON
                match serde_json::from_str::<serde_json::Value>(s) {
                    Ok(json_val) => {
                        // Convert JSON to DSLValue and access the property
                        let dsl_from_json = json_to_dsl_value(json_val);
                        match dsl_from_json {
                            DSLValue::Map(ref map) => {
                                match map.get(part) {
                                    Some(val) => val.clone(),
                                    None => return Err(format!("Path '{}' not found in object", part)),
                                }
                            }
                            _ => return Err(format!("Cannot access property '{}' on non-object value", part)),
                        }
                    }
                    Err(_) => return Err(format!("Cannot access property '{}' on non-object value", part)),
                }
            }
            _ => return Err(format!("Cannot access property '{}' on non-object value", part)),
        };
        
        current_value = next_value;
    }
    
    Ok(current_value)
}

// Helper function to set nested values in DSLValue::Map
fn set_nested_value(dsl_value: DSLValue, path: &str, new_value: DSLValue) -> DSLValue {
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
                let updated_sub_obj = set_nested_value(sub_obj, &remaining_path, new_value);
                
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
                    let updated_dsl = set_nested_value(dsl_from_json, path, new_value.clone());
                    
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

// Helper functions for runtime management
pub fn set_runtime_ref(runtime: DSLRuntimeRef) {
    let sender = start_runtime_thread();
    let _ = sender.send(RuntimeMessage::SetRuntime { runtime });
    
    RUNTIME_SENDER.with(|s| {
        *s.lock().unwrap() = Some(sender);
    });
}

pub fn clear_runtime_ref() {
    RUNTIME_SENDER.with(|s| {
        if let Some(sender) = s.lock().unwrap().take() {
            let _ = sender.send(RuntimeMessage::Shutdown);
        }
    });
}

/// Get a reactive property from the engine
fn get_property_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetProperty { name, response_tx });
                
                // Wait for response
                match response_rx.recv() {
                    Ok(result) => match result {
                        Ok(val) => Ok(val),
                        Err(e) => Err(anyhow::anyhow!("{}", e)),
                    },
                    Err(_) => Err(anyhow::anyhow!("Failed to receive response")),
                }
            },
            None => Err(anyhow::anyhow!("Runtime sender not initialized")),
        }
    })
}

/// Set a reactive property in the engine
fn set_property_impl(name: String, value: JsValue) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let dsl_value = js_value_to_dsl_value(value);
                let _ = sender.send(RuntimeMessage::SetProperty { name, value: dsl_value, response_tx });
                
                // Wait for response
                match response_rx.recv() {
                    Ok(result) => match result {
                        Ok(()) => Ok(()),
                        Err(e) => Err(anyhow::anyhow!("{}", e)),
                    },
                    Err(_) => Err(anyhow::anyhow!("Failed to receive response")),
                }
            },
            None => Err(anyhow::anyhow!("Runtime sender not initialized")),
        }
    })
}

/// Define a new reactive property in the engine
fn define_property_impl(name: String, value: JsValue) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let dsl_value = js_value_to_dsl_value(value);
                let _ = sender.send(RuntimeMessage::DefineProperty { name, value: dsl_value, response_tx });
                
                // Wait for response
                match response_rx.recv() {
                    Ok(result) => match result {
                        Ok(()) => Ok(()),
                        Err(e) => Err(anyhow::anyhow!("{}", e)),
                    },
                    Err(_) => Err(anyhow::anyhow!("Failed to receive response")),
                }
            },
            None => Err(anyhow::anyhow!("Runtime sender not initialized")),
        }
    })
}

/// Get a nested property from a reactive dictionary
fn get_reactive_dict_impl(name: String, path: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetReactiveDict { name, path, response_tx });
                
                // Wait for response
                match response_rx.recv() {
                    Ok(result) => match result {
                        Ok(val) => Ok(val),
                        Err(e) => Err(anyhow::anyhow!("{}", e)),
                    },
                    Err(_) => Err(anyhow::anyhow!("Failed to receive response")),
                }
            },
            None => Err(anyhow::anyhow!("Runtime sender not initialized")),
        }
    })
}

/// Set a nested property in a reactive dictionary
fn set_reactive_dict_impl(name: String, path: String, value: JsValue) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let dsl_value = js_value_to_dsl_value(value);
                let _ = sender.send(RuntimeMessage::SetReactiveDict { name, path, value: dsl_value, response_tx });
                
                // Wait for response
                match response_rx.recv() {
                    Ok(result) => match result {
                        Ok(()) => Ok(()),
                        Err(e) => Err(anyhow::anyhow!("{}", e)),
                    },
                    Err(_) => Err(anyhow::anyhow!("Failed to receive response")),
                }
            },
            None => Err(anyhow::anyhow!("Runtime sender not initialized")),
        }
    })
}

/// Main struct for the Reactive JavaScript Extension
#[derive(Clone)]
pub struct ReactiveJsExtension {
    engine: Arc<ReactiveEngine>,
    runtime: DSLRuntimeRef,
}

impl ReactiveJsExtension {
    pub fn new(engine: Arc<ReactiveEngine>, runtime: DSLRuntimeRef) -> Self {
        // Set the runtime reference for use by native functions
        set_runtime_ref(runtime.clone());
        
        Self { engine, runtime }
    }

    /// Execute JavaScript code with reactive objects (R and RAPI) available in the context
    /// This runs the JS engine in a blocking task to allow synchronous callbacks to work
    pub async fn execute_with_reactive_objects_async(&self, code: &str) -> Result<JsValue, anyhow::Error> {
        let code_str = code.to_owned();
        let runtime = self.runtime.clone();
        let engine = self.engine.clone();
        
        // Spawn a blocking task to run the JS engine
        tokio::task::spawn_blocking(move || {
            // Set the runtime reference for this thread
            set_runtime_ref(runtime.clone());
            
            // Create a temporary extension instance
            let ext = ReactiveJsExtension { engine, runtime };
            
            // Execute the JavaScript code
            let result = ext.execute_with_reactive_objects(&code_str);
            
            // Clear the runtime reference
            clear_runtime_ref();
            
            result
        }).await
        .map_err(|e| anyhow::anyhow!("Task execution error: {}", e))?
    }

    /// Execute JavaScript code with reactive objects (R and RAPI) available in the context
    pub fn execute_with_reactive_objects(&self, code: &str) -> Result<JsValue, anyhow::Error> {
        let context = Context::new().map_err(|e| anyhow::anyhow!("Failed to create JS context: {:?}", e))?;

        // Add reactive functions to the context
        self.register_reactive_functions(&context)?;

        // Execute the JavaScript code
        let result = context.eval(code).map_err(|e| anyhow::anyhow!("JS execution error: {:?}", e))?;
        
        Ok(result)
    }

    /// Register reactive functions (R and RAPI) with the JavaScript context
    fn register_reactive_functions(&self, context: &Context) -> Result<(), anyhow::Error> {
        // Add console.log support
        context.add_callback("console_log", |msg: String| -> Result<JsValue, ExecutionError> {
            println!("JS Console: {}", msg);
            Ok(JsValue::Null)
        }).map_err(|e| anyhow::anyhow!("Failed to add console_log callback: {:?}", e))?;
        
        context.eval(r#"
            globalThis.console = {
                log: function(...args) {
                    console_log(args.map(arg => 
                        typeof arg === 'object' ? JSON.stringify(arg) : String(arg)
                    ).join(' '));
                }
            };
        "#).map_err(|e| anyhow::anyhow!("Failed to create console object: {:?}", e))?;

        // Add the reactive function implementations as JavaScript globals
        context.add_callback("get_property_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = get_property_impl(_name.clone());
            match result {
                Ok(val) => {
                    // println!("get_property_js({}) -> {:?}", _name, val);
                    Ok(dsl_value_to_js_value(val))
                },
                Err(e) => {
                    println!("get_property_js({}) error: {}", _name, e);
                    Ok(JsValue::Null) // Return null on error
                }
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_property_js callback: {:?}", e))?;

        context.add_callback("set_property_js", |_name: String, _value: String| -> Result<JsValue, ExecutionError> {
            // println!("set_property_js({}, {})", _name, _value);
            // Convert string value back to JsValue then to DSLValue
            let js_value = string_to_js_value(&_value);
            let result = set_property_impl(_name, js_value);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)), // Return true on success
                Err(e) => {
                    println!("set_property_js error: {}", e);
                    Ok(JsValue::Bool(false)) // Return false on error
                }
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add set_property_js callback: {:?}", e))?;

        context.add_callback("define_property_js", |_name: String, _value: String| -> Result<JsValue, ExecutionError> {
            // Convert string value back to JsValue then to DSLValue
            let js_value = string_to_js_value(&_value);
            let result = define_property_impl(_name, js_value);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)), // Return true on success
                Err(e) => {
                    println!("define_property_js error: {}", e);
                    Ok(JsValue::Bool(false)) // Return false on error
                }
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add define_property_js callback: {:?}", e))?;

        // Reactive dictionary functions for nested property access
        context.add_callback("get_reactive_dict_js", |_name: String, _path: String| -> Result<JsValue, ExecutionError> {
            let result = get_reactive_dict_impl(_name, _path);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Null) // Return null on error
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_reactive_dict_js callback: {:?}", e))?;

        context.add_callback("set_reactive_dict_js", |_name: String, _path: String, _value: String| -> Result<JsValue, ExecutionError> {
            // Convert string value back to JsValue then to DSLValue
            let js_value = string_to_js_value(&_value);
            let result = set_reactive_dict_impl(_name, _path, js_value);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)), // Return true on success
                Err(_) => Ok(JsValue::Bool(false)) // Return false on error
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add set_reactive_dict_js callback: {:?}", e))?;

        // Create the reactive_core module using JavaScript
        context.eval(
            r#"
            // Helper to create a ReactiveDict that updates the engine when modified
            // Helper to create a ReactiveDict that updates the engine when modified
            function createReactiveDict(obj, path) {
                return new Proxy(obj, {
                    get: function(target, prop) {
                        const val = target[prop];
                        // If the value is an object (and not null/array), wrap it in a proxy with extended path
                        if (val !== null && typeof val === 'object' && !Array.isArray(val)) {
                            return createReactiveDict(val, path + '.' + prop);
                        }
                        return val;
                    },
                    set: function(target, prop, value) {
                        target[prop] = value;
                        // Update the specific property in the engine using dot notation
                        const fullPath = path + '.' + prop;
                        
                        // Use JSON.stringify for value
                        let valStr = JSON.stringify(value);
                        
                        set_property_js(fullPath, valStr);
                        return true;
                    }
                });
            }

            // Create R object using Proxy for transparent property access
            const R = new Proxy({}, {
                get: function(target, prop) {
                    if (typeof prop === 'string' && !prop.startsWith('_')) {
                        // Check if this is a nested property access like R.obj.prop
                        // Note: This simple check might not be enough for deep nesting if we want R.obj.prop syntax
                        // But for R["obj.prop"] it works if we handle it here or in get_property_js
                        
                        const val = get_property_js(prop);
                        // If the value is an object, wrap it in a ReactiveDict
                        if (val !== null && typeof val === 'object' && !Array.isArray(val)) {
                            return createReactiveDict(val, prop);
                        }
                        return val;
                    }
                    return target[prop];
                },
                set: function(target, prop, value) {
                    if (typeof prop === 'string' && !prop.startsWith('_')) {
                        // Convert value to string for passing to Rust
                        // Always use JSON.stringify for consistency
                        let valueStr = JSON.stringify(value);
                        
                        // Check if this is a path-based update (contains dots)
                        if (prop.includes('.')) {
                            // It's a path update, use set_property_js directly
                            // This allows R["user.name"] = "Jane"
                            return set_property_js(prop, JSON.stringify(value));
                        }
                        return set_property_js(prop, valueStr);
                    }
                    target[prop] = value;
                    return true;
                }
            });
            
            // Create RAPI object with explicit methods
            const RAPI = {
                get_property: function(name) {
                    return get_property_js(name);
                },
                set_property: function(name, value) {
                    let valueStr;
                    if (typeof value === 'object') {
                        valueStr = JSON.stringify(value);
                    } else {
                        valueStr = String(value);
                    }
                    return set_property_js(name, valueStr);
                },
                define_property: function(name, value) {
                    let valueStr;
                    if (typeof value === 'object') {
                        valueStr = JSON.stringify(value);
                    } else {
                        valueStr = String(value);
                    }
                    return define_property_js(name, valueStr);
                }
            };
            
            // Also create a reactive_core module for compatibility
            globalThis.reactive_core = {
                R: R,
                RAPI: RAPI
            };
            "#
        ).map_err(|e| anyhow::anyhow!("Failed to create reactive objects in JS: {:?}", e))?;

        Ok(())
    }
}

// Internal helper functions that are called by the JavaScript callbacks
// Note: The implementation functions (get_property_impl, etc.) are defined above using the message passing system.

// Helper functions for type conversion

fn dsl_value_to_js_value(dsl_value: DSLValue) -> JsValue {
    match dsl_value {
        DSLValue::Null => JsValue::Null,
        DSLValue::Boolean(b) => JsValue::Bool(b),
        DSLValue::Integer(i) => JsValue::Float(i as f64),
        DSLValue::Float(f) => JsValue::Float(f),
        DSLValue::String(s) => JsValue::String(s),
        DSLValue::List(list) => {
            let js_list: Vec<JsValue> = list.into_iter()
                .map(dsl_value_to_js_value)
                .collect();
            JsValue::Array(js_list)
        },
        DSLValue::Map(map) => {
            let mut js_obj = std::collections::HashMap::new();
            for (k, v) in map {
                js_obj.insert(k, dsl_value_to_js_value(v));
            }
            JsValue::Object(js_obj)
        }
    }
}

fn js_value_to_dsl_value(js_val: JsValue) -> DSLValue {
    match js_val {
        JsValue::Null | JsValue::Undefined => DSLValue::Null,
        JsValue::Bool(b) => DSLValue::Boolean(b),
        JsValue::Float(f) => {
            // Try to preserve integers when possible
            if f.fract() == 0.0 && f.is_finite() && f >= i64::MIN as f64 && f <= i64::MAX as f64 {
                DSLValue::Integer(f as i64)
            } else {
                DSLValue::Float(f)
            }
        },
        JsValue::String(s) => DSLValue::String(s),
        JsValue::Array(arr) => {
            DSLValue::List(arr.into_iter().map(js_value_to_dsl_value).collect())
        },
        JsValue::Object(obj) => {
            DSLValue::Map(obj.into_iter()
                .map(|(k, v)| (k, js_value_to_dsl_value(v)))
                .collect())
        },
        // Handle other variants if necessary
        _ => DSLValue::Null,
    }
}

/// Convert a string representation back to JsValue (for values passed from JavaScript as strings)
fn string_to_js_value(s: &str) -> JsValue {
    // Try to parse as JSON first for all types
    if let Ok(json) = serde_json::from_str::<serde_json::Value>(s) {
        return json_to_js_value(json);
    }
    
    // Fallback to string if not valid JSON (e.g. unquoted string)
    JsValue::String(s.to_string())
}

/// Convert serde_json::Value to JsValue
fn json_to_js_value(json_val: serde_json::Value) -> JsValue {
    match json_val {
        serde_json::Value::Null => JsValue::Null,
        serde_json::Value::Bool(b) => JsValue::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                JsValue::Float(i as f64)
            } else if let Some(f) = n.as_f64() {
                JsValue::Float(f)
            } else {
                JsValue::Float(0.0)
            }
        },
        serde_json::Value::String(s) => JsValue::String(s),
        serde_json::Value::Array(arr) => {
            let js_arr: Vec<JsValue> = arr.into_iter()
                .map(json_to_js_value)
                .collect();
            JsValue::Array(js_arr)
        },
        serde_json::Value::Object(obj) => {
            let mut js_obj = std::collections::HashMap::new();
            for (k, v) in obj {
                js_obj.insert(k, json_to_js_value(v));
            }
            JsValue::Object(js_obj)
        },
    }
}

/// Convert serde_json::Value to DSLValue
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

/// Convert DSLValue to serde_json::Value
fn dsl_value_to_json_value(dsl_val: DSLValue) -> serde_json::Value {
    match dsl_val {
        DSLValue::Null => serde_json::Value::Null,
        DSLValue::Boolean(b) => serde_json::Value::Bool(b),
        DSLValue::Integer(i) => serde_json::Value::Number(serde_json::Number::from(i)),
        DSLValue::Float(f) => {
            if let Some(n) = serde_json::Number::from_f64(f) {
                serde_json::Value::Number(n)
            } else {
                serde_json::Value::Null
            }
        },
        DSLValue::String(s) => serde_json::Value::String(s),
        DSLValue::List(list) => {
            let json_list: Vec<serde_json::Value> = list.into_iter()
                .map(dsl_value_to_json_value)
                .collect();
            serde_json::Value::Array(json_list)
        },
        DSLValue::Map(map) => {
            let mut json_map = serde_json::Map::new();
            for (k, v) in map {
                json_map.insert(k, dsl_value_to_json_value(v));
            }
            serde_json::Value::Object(json_map)
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reactive_trio::ReactiveEngine;

    #[tokio::test]
    async fn test_reactive_js_extension_creation() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = create_mock_runtime(engine.clone()).await;
        
        // Just test that we can create the extension
        let _extension = ReactiveJsExtension::new(engine, runtime);
        assert!(true); // Basic test to ensure creation works
    }
    
    async fn create_mock_runtime(engine: Arc<ReactiveEngine>) -> DSLRuntimeRef {
        use reactive_javascript_dsl::JavaScriptRuntime;
        let runtime = JavaScriptRuntime::new(engine).unwrap();
        Arc::new(runtime) as DSLRuntimeRef
    }
}
