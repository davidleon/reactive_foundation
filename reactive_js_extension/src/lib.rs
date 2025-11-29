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
    DefineComputation { name: String, code: String, dependencies: Vec<String>, response_tx: mpsc::Sender<Result<(), String>> },
    GetComputation { name: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    MarkDirty { name: String, response_tx: mpsc::Sender<Result<(), String>> },
    GetExecutionStats { name: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    CancelComputation { name: String, response_tx: mpsc::Sender<Result<(), String>> },
    IsComputationDirty { name: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    GetComputationResult { name: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    GetComputationException { name: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    GetAllProperties { response_tx: mpsc::Sender<Result<DSLValue, String>> },
    DeleteProperty { name: String, response_tx: mpsc::Sender<Result<(), String>> },
    GetAllComputations { response_tx: mpsc::Sender<Result<DSLValue, String>> },
    GetComputationDependencies { name: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    GetPropertyDependents { name: String, response_tx: mpsc::Sender<Result<DSLValue, String>> },
    CreateSnapshot { response_tx: mpsc::Sender<Result<DSLValue, String>> },
    LoadSnapshot { response_tx: mpsc::Sender<Result<(), String>> },
    BatchUpdate { response_tx: mpsc::Sender<Result<(), String>> },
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
                            let _name = name.clone();
                            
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
                            let _name = name.clone();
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
                            let _name = name.clone();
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
                            let _name = name.clone();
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
                            let _name = name.clone();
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
                    RuntimeMessage::DefineComputation { name, code, dependencies, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            let _code = code.clone();
                            let _dependencies = dependencies.clone();
                            
                            // Execute the async operation
                            let result = runtime.define_computation(&name, &code, dependencies).await;
                            let result = match result {
                                Ok(_comp) => Ok(()),
                                Err(e) => Err(e.to_string()),
                            };
                            let _ = response_tx.send(result);
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetComputation { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // For now, return a placeholder computation info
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
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::MarkDirty { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // Execute the async operation
                            let result = runtime.mark_computation_dirty(&name).await;
                            let result = match result {
                                Ok(()) => Ok(()),
                                Err(e) => Err(e.to_string()),
                            };
                            let _ = response_tx.send(result);
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetExecutionStats { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // For now, return placeholder stats
                            let stats = std::collections::HashMap::new();
                            let _ = response_tx.send(Ok(DSLValue::Map(stats)));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::CancelComputation { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // For now, just return success as placeholder
                            let _ = response_tx.send(Ok(()));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::IsComputationDirty { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // For now, return false as placeholder
                            let _ = response_tx.send(Ok(DSLValue::Boolean(false)));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetComputationResult { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // Try to get the computation result as a property value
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
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetComputationException { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // For now, return null as placeholder (no exception)
                            let _ = response_tx.send(Ok(DSLValue::Null));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetAllProperties { response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            
                            // For now, return empty map as placeholder
                            let props = std::collections::HashMap::new();
                            let _ = response_tx.send(Ok(DSLValue::Map(props)));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::DeleteProperty { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // For now, just return success as placeholder
                            let _ = response_tx.send(Ok(()));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetAllComputations { response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            
                            // For now, return empty list as placeholder
                            let _ = response_tx.send(Ok(DSLValue::List(Vec::new())));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetComputationDependencies { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // For now, return empty list as placeholder
                            let _ = response_tx.send(Ok(DSLValue::List(Vec::new())));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::GetPropertyDependents { name, response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            let _name = name.clone();
                            
                            // For now, return empty list as placeholder
                            let _ = response_tx.send(Ok(DSLValue::List(Vec::new())));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::CreateSnapshot { response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            
                            // For now, return empty map as placeholder
                            let snapshot = std::collections::HashMap::new();
                            let _ = response_tx.send(Ok(DSLValue::Map(snapshot)));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::LoadSnapshot { response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            
                            // For now, just return success as placeholder
                            let _ = response_tx.send(Ok(()));
                        } else {
                            let _ = response_tx.send(Err("Runtime not initialized".to_string()));
                        }
                    }
                    RuntimeMessage::BatchUpdate { response_tx } => {
                        if let Some(runtime) = &runtime_ref {
                            let _runtime = runtime.clone();
                            
                            // For now, just return success as placeholder
                            let _ = response_tx.send(Ok(()));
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

// RAPI Computation Management Functions

/// Define a reactive computation
fn define_computation_impl(name: String, code: String, dependencies: Vec<String>, options: Option<JsValue>) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _options_dsl = options.map(js_value_to_dsl_value);
                let _ = sender.send(RuntimeMessage::DefineComputation { name, code, dependencies, response_tx });
                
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

/// Get a reactive computation
fn get_computation_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetComputation { name, response_tx });
                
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

/// Mark a computation as dirty
fn mark_dirty_impl(name: String) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::MarkDirty { name, response_tx });
                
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

/// Get execution stats for a computation
fn get_execution_stats_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetExecutionStats { name, response_tx });
                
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

/// Cancel a computation
fn cancel_computation_impl(name: String) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::CancelComputation { name, response_tx });
                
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

/// Check if computation is dirty
fn is_computation_dirty_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::IsComputationDirty { name, response_tx });
                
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

/// Get computation result
fn get_computation_result_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetComputationResult { name, response_tx });
                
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

/// Get computation exception
fn get_computation_exception_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetComputationException { name, response_tx });
                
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

/// Get all properties
fn get_all_properties_impl() -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetAllProperties { response_tx });
                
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

/// Delete a property
fn delete_property_impl(name: String) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::DeleteProperty { name, response_tx });
                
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

/// Get all computations
fn get_all_computations_impl() -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetAllComputations { response_tx });
                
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

/// Get computation dependencies
fn get_computation_dependencies_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetComputationDependencies { name, response_tx });
                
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

/// Get property dependents
fn get_property_dependents_impl(name: String) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::GetPropertyDependents { name, response_tx });
                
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

/// Create snapshot
fn create_snapshot_impl(_include_computations: bool) -> Result<DSLValue, anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _ = sender.send(RuntimeMessage::CreateSnapshot { response_tx });
                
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

/// Load snapshot
fn load_snapshot_impl(snapshot: JsValue) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _snapshot_dsl = js_value_to_dsl_value(snapshot);
                let _ = sender.send(RuntimeMessage::LoadSnapshot { response_tx });
                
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

/// Batch update properties
fn batch_update_impl(updates: JsValue) -> Result<(), anyhow::Error> {
    let (response_tx, response_rx) = mpsc::channel();
    
    RUNTIME_SENDER.with(|s| {
        let sender = s.lock().unwrap();
        match &*sender {
            Some(sender) => {
                let _updates_dsl = js_value_to_dsl_value(updates);
                let _ = sender.send(RuntimeMessage::BatchUpdate { response_tx });
                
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

        // RAPI Computation Management callbacks
        context.add_callback("define_computation_js", |_name: String, _code: String, _dependencies: Vec<String>| -> Result<JsValue, ExecutionError> {
            let result = define_computation_impl(_name, _code, _dependencies, None);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)),
                Err(_) => Ok(JsValue::Bool(false))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add define_computation_js callback: {:?}", e))?;

        context.add_callback("get_computation_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = get_computation_impl(_name);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Null)
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_computation_js callback: {:?}", e))?;

        context.add_callback("mark_dirty_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = mark_dirty_impl(_name);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)),
                Err(_) => Ok(JsValue::Bool(false))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add mark_dirty_js callback: {:?}", e))?;

        context.add_callback("get_execution_stats_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = get_execution_stats_impl(_name);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Null)
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_execution_stats_js callback: {:?}", e))?;

        context.add_callback("cancel_computation_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = cancel_computation_impl(_name);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)),
                Err(_) => Ok(JsValue::Bool(false))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add cancel_computation_js callback: {:?}", e))?;

        context.add_callback("is_computation_dirty_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = is_computation_dirty_impl(_name);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Bool(false))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add is_computation_dirty_js callback: {:?}", e))?;

        context.add_callback("get_computation_result_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = get_computation_result_impl(_name);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Null)
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_computation_result_js callback: {:?}", e))?;

        context.add_callback("get_computation_exception_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = get_computation_exception_impl(_name);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Null)
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_computation_exception_js callback: {:?}", e))?;

        // RAPI Property Management callbacks
        context.add_callback("get_all_properties_js", |_dummy: String| -> Result<JsValue, ExecutionError> {
            let result = get_all_properties_impl();
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Object(std::collections::HashMap::new()))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_all_properties_js callback: {:?}", e))?;

        context.add_callback("delete_property_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = delete_property_impl(_name);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)),
                Err(_) => Ok(JsValue::Bool(false))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add delete_property_js callback: {:?}", e))?;

        // RAPI Lifecycle Management callbacks
        context.add_callback("get_all_computations_js", |_dummy: String| -> Result<JsValue, ExecutionError> {
            let result = get_all_computations_impl();
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Array(Vec::new()))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_all_computations_js callback: {:?}", e))?;

        context.add_callback("get_computation_dependencies_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = get_computation_dependencies_impl(_name);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Array(Vec::new()))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_computation_dependencies_js callback: {:?}", e))?;

        context.add_callback("get_property_dependents_js", |_name: String| -> Result<JsValue, ExecutionError> {
            let result = get_property_dependents_impl(_name);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Array(Vec::new()))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add get_property_dependents_js callback: {:?}", e))?;

        // RAPI Snapshot & State Management callbacks
        context.add_callback("create_snapshot_js", |_include_computations: bool| -> Result<JsValue, ExecutionError> {
            let result = create_snapshot_impl(_include_computations);
            match result {
                Ok(val) => Ok(dsl_value_to_js_value(val)),
                Err(_) => Ok(JsValue::Null)
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add create_snapshot_js callback: {:?}", e))?;

        context.add_callback("load_snapshot_js", |_snapshot: String| -> Result<JsValue, ExecutionError> {
            let snapshot_js = string_to_js_value(&_snapshot);
            let result = load_snapshot_impl(snapshot_js);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)),
                Err(_) => Ok(JsValue::Bool(false))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add load_snapshot_js callback: {:?}", e))?;

        context.add_callback("batch_update_js", |_updates: String| -> Result<JsValue, ExecutionError> {
            let updates_js = string_to_js_value(&_updates);
            let result = batch_update_impl(updates_js);
            match result {
                Ok(_) => Ok(JsValue::Bool(true)),
                Err(_) => Ok(JsValue::Bool(false))
            }
        }).map_err(|e| anyhow::anyhow!("Failed to add batch_update_js callback: {:?}", e))?;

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
            
            // Create comprehensive RAPI object with all standardized methods
            const RAPI = {
                // Property Management
                defineProperty: function(name, initialValue) {
                    let valueStr;
                    if (typeof initialValue === 'object') {
                        valueStr = JSON.stringify(initialValue);
                    } else {
                        valueStr = String(initialValue);
                    }
                    return define_property_js(name, valueStr);
                },
                getProperty: function(name) {
                    return get_property_js(name);
                },
                setProperty: function(name, value) {
                    let valueStr;
                    if (typeof value === 'object') {
                        valueStr = JSON.stringify(value);
                    } else {
                        valueStr = String(value);
                    }
                    return set_property_js(name, valueStr);
                },
                getAllProperties: function() {
                    return get_all_properties_js("dummy");
                },
                deleteProperty: function(name) {
                    return delete_property_js(name);
                },
                
                // Computation Management
                defineComputation: function(name, code, dependencies, options) {
                    deps = dependencies || [];
                    // Options parameter handled on Rust side for now
                    return define_computation_js(name, code, deps);
                },
                getComputation: function(name) {
                    return get_computation_js(name);
                },
                markDirty: function(name) {
                    return mark_dirty_js(name);
                },
                isComputationDirty: function(name) {
                    return is_computation_dirty_js(name);
                },
                executeComputation: function(name) {
                    // For now, just mark dirty and get result
                    this.markDirty(name);
                    return this.getComputationResult(name);
                },
                getComputationResult: function(name) {
                    return get_computation_result_js(name);
                },
                getComputationException: function(name) {
                    return get_computation_exception_js(name);
                },
                cancelComputation: function(name) {
                    return cancel_computation_js(name);
                },
                getExecutionStats: function(name) {
                    return get_execution_stats_js(name);
                },
                
                // Lifecycle Management
                getComputationChain: function(name) {
                    // Placeholder - would return dependency chain
                    return [];
                },
                getAllComputations: function() {
                    return get_all_computations_js("dummy");
                },
                getComputationDependencies: function(name) {
                    return get_computation_dependencies_js(name);
                },
                getPropertyDependents: function(name) {
                    return get_property_dependents_js(name);
                },
                swapDependencies: function(oldProp, newProp) {
                    // Placeholder - would swap dependencies
                    return true;
                },
                rebindComputation: function(name, newDeps) {
                    // Placeholder - would rebind computation
                    return true;
                },
                
                // Performance & Resource Management
                throttleComputation: function(name, interval) {
                    // Placeholder - would apply throttling
                    return true;
                },
                debounceComputation: function(name, delay) {
                    // Placeholder - would apply debouncing
                    return true;
                },
                setConcurrencyLimit: function(limit) {
                    // Placeholder - would set concurrency limit
                    return true;
                },
                setHangTimeout: function(name, timeout) {
                    // Placeholder - would set hang timeout
                    return true;
                },
                checkHang: function(name) {
                    // Placeholder - would check for hangs
                    return false;
                },
                setResourceLimit: function(resource, limit) {
                    // Placeholder - would set resource limit
                    return true;
                },
                
                // Snapshot & State Management
                createSnapshot: function(includeComputations) {
                    include_comps = includeComputations !== undefined ? includeComputations : false;
                    return create_snapshot_js(include_comps);
                },
                loadSnapshot: function(snapshot) {
                    let snapshotStr = JSON.stringify(snapshot);
                    return load_snapshot_js(snapshotStr);
                },
                exportSnapshot: function(filepath) {
                    // Placeholder - would export to file
                    return true;
                },
                importSnapshot: function(filepath) {
                    // Placeholder - would import from file
                    return {};
                },
                getPromiseState: function(name) {
                    // Placeholder - would get promise state
                    return 'pending';
                },
                getContextState: function(key) {
                    // Placeholder - would get context state
                    return null;
                },
                setContextState: function(key, value) {
                    // Placeholder - would set context state
                    return true;
                },
                
                // Error Handling & Recovery
                defineComputationWithFallback: function(name, code, fallback) {
                    // Placeholder - would define with fallback
                    return this.defineComputation(name, code);
                },
                setErrorHandler: function(name, handler) {
                    // Placeholder - would set error handler
                    return true;
                },
                setErrorPropagation: function(name, propagate) {
                    // Placeholder - would set error propagation
                    return true;
                },
                setRecoveryStrategy: function(name, strategy) {
                    // Placeholder - would set recovery strategy
                    return true;
                },
                handleExceptionGroup: function(handler) {
                    // Placeholder - would handle exception groups
                    return true;
                },
                getHangReport: function() {
                    // Placeholder - would get hang report
                    return {};
                },
                
                // Advanced Reactive Patterns
                pipe: function(initialValue, ...operations) {
                    // Placeholder - would implement pipe operations
                    return initialValue;
                },
                effect: function(fn, dependencies) {
                    // Placeholder - would implement reactive effects
                    return true;
                },
                watch: function(property, callback) {
                    // Placeholder - would implement property watcher
                    return true;
                },
                combine: function(...sources) {
                    // Placeholder - would combine reactive sources
                    return [];
                },
                conditionalCompute: function(condition, trueFn, falseFn) {
                    // Placeholder - would implement conditional execution
                    return condition ? trueFn() : falseFn();
                },
                fireAndForget: function(name) {
                    // Placeholder - would implement fire-and-forget
                    return this.markDirty(name);
                },
                
                // Batch & Transaction Operations
                batchUpdate: function(updates) {
                    let updatesStr = JSON.stringify(updates);
                    return batch_update_js(updatesStr);
                },
                startTransaction: function() {
                    // Placeholder - would start transaction
                    return true;
                },
                commitTransaction: function() {
                    // Placeholder - would commit transaction
                    return true;
                },
                rollbackTransaction: function() {
                    // Placeholder - would rollback transaction
                    return true;
                },
                atomicSwap: function(operations) {
                    // Placeholder - would perform atomic swap
                    return true;
                },
                
                // Legacy compatibility methods
                get_property: function(name) {
                    return this.getProperty(name);
                },
                set_property: function(name, value) {
                    return this.setProperty(name, value);
                },
                define_property: function(name, value) {
                    return this.defineProperty(name, value);
                },
                define_computation: function(name, code, dependencies, options) {
                    return this.defineComputation(name, code, dependencies, options);
                },
                get_computation: function(name) {
                    return this.getComputation(name);
                },
                mark_dirty: function(name) {
                    return this.markDirty(name);
                },
                get_execution_stats: function(name) {
                    return this.getExecutionStats(name);
                },
                cancel_computation: function(name) {
                    return this.cancelComputation(name);
                },
                is_computation_dirty: function(name) {
                    return this.isComputationDirty(name);
                },
                get_computation_result: function(name) {
                    return this.getComputationResult(name);
                },
                get_computation_exception: function(name) {
                    return this.getComputationException(name);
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
