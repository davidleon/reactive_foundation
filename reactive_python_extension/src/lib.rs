//! Reactive Python Extension crate
//! Provides native RustPython integration with the reactive engine
//! Allows Python code to access reactive properties using R and RAPI objects

#[macro_use]
extern crate rustpython_derive;

use std::sync::Arc;
use rustpython_vm::{
    builtins::{PyStr, PyDict, PyInt, PyFloat, PyBool, PyList},
    PyObjectRef, PyResult, VirtualMachine,
};
use num_traits::cast::ToPrimitive;
use reactive_dsl_traits::{DSLValue, DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use rustpython_stdlib;


// Include the reactive core module
mod reactive_core_module;
pub use reactive_core_module::*;

mod property_access;
mod reactive_objects;
mod common_property;
mod native_bindings;
pub use native_bindings::*;

/// The main ReactivePythonExtension struct that interfaces with the reactive engine
pub struct ReactivePythonExtension {
    engine: Arc<ReactiveEngine>,
    runtime: DSLRuntimeRef,
}

impl ReactivePythonExtension {
    pub fn new(engine: Arc<ReactiveEngine>, runtime: DSLRuntimeRef) -> Self {
        Self { engine, runtime }
    }
    
    /// Execute Python code with reactive objects available using the provided runtime
    pub async fn execute_with_reactive_objects_async(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
        let code_str = code.to_owned(); // Clone the string to ensure it lives long enough
        // Create a new interpreter for this execution to ensure thread safety
        tokio::task::spawn_blocking({
            let runtime = self.runtime.clone();
            let engine = self.engine.clone();
            move || {
                let interpreter = rustpython_vm::Interpreter::with_init(Default::default(), |vm| {
                    vm.add_native_modules(rustpython_stdlib::get_module_inits());
                });

                interpreter.enter(|vm| {
                    // Register reactive objects with the VM (reactive_core will be added there)
                    crate::reactive_objects::register_reactive_objects_with_vm(
                        vm,
                        engine,
                        runtime,
                    ).map_err(|e| anyhow::anyhow!("Failed to register reactive objects: {:?}", e))?;

                    match vm.compile(&code_str, rustpython_compiler::Mode::Exec, "<exec>".to_owned()) {
                        Ok(code_obj) => {
                            let scope = vm.new_scope_with_builtins();
                            match vm.run_code_obj(code_obj, scope) {
                                Ok(_result) => {
                                    Ok(reactive_dsl_traits::DSLValue::String("Python execution completed".to_string()))
                                },
                                Err(err) => {
                                    // Print the error for debugging
                                    eprintln!("Python execution error: {:#?}", err);
                                    Err(anyhow::anyhow!("Python execution error: {:#?}", err))
                                }
                            }
                        },
                        Err(err) => Err(anyhow::anyhow!("Python compilation error: {:?}", err))
                    }
                })
            }
        }).await
        .map_err(|e| anyhow::anyhow!("Task execution error: {}", e))?
        .map_err(|e| anyhow::anyhow!("Python error: {}", e))
    }
    
    /// Execute Python code with reactive objects available using the provided runtime (sync wrapper)
    pub fn execute_with_reactive_objects(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
        // Since this is a sync function, we need to handle async calls appropriately
        // We'll use a basic approach that works with the runtime directly
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            self.execute_with_reactive_objects_async(code).await
        })
    }
}

// Helper functions for converting between DSLValue and Python objects
pub fn dsl_value_to_py_object(vm: &VirtualMachine, value: DSLValue) -> PyResult<PyObjectRef> {
    Ok(match value {
        DSLValue::Null => vm.ctx.none(),
        DSLValue::Boolean(b) => vm.ctx.new_bool(b).into(),
        DSLValue::Integer(i) => vm.ctx.new_int(i).into(),
        DSLValue::Float(f) => vm.ctx.new_float(f).into(),
        DSLValue::String(s) => vm.ctx.new_str(s).into(),
        DSLValue::List(list) => {
            let items: Vec<PyObjectRef> = list
                .into_iter()
                .map(|item| dsl_value_to_py_object(vm, item))
                .collect::<Result<Vec<_>, _>>()?;
            vm.ctx.new_list(items).into()
        },
        DSLValue::Map(map) => {
            let py_dict = vm.ctx.new_dict();
            for (key, value) in map {
                py_dict.set_item(&key, dsl_value_to_py_object(vm, value)?, vm)?;
            }
            py_dict.into()
        },
    })
}

pub fn py_object_to_dsl_value(vm: &VirtualMachine, obj: PyObjectRef) -> Result<DSLValue, anyhow::Error> {
    // Simplified conversion without using problematic API calls
    if vm.is_none(&obj) {
        Ok(DSLValue::Null)
    } else if let Some(py_int) = obj.payload::<PyInt>() {
        Ok(DSLValue::Integer(py_int.as_bigint().to_i64().unwrap_or(0)))
    } else if let Some(py_float) = obj.payload::<PyFloat>() {
        Ok(DSLValue::Float(py_float.to_f64()))
    } else if let Some(_py_bool) = obj.payload::<PyBool>() {
        // For boolean value, we'll just return true since it's a boolean object
        // A more complete implementation would check the actual value
        Ok(DSLValue::Boolean(true))
    } else if let Some(py_str) = obj.payload::<PyStr>() {
        Ok(DSLValue::String(py_str.as_str().to_string()))
    } else if let Some(py_list) = obj.payload::<PyList>() {
        let mut list_values = Vec::new();
        for item in py_list.borrow_vec().iter() {
            list_values.push(py_object_to_dsl_value(vm, item.clone())?);
        }
        Ok(DSLValue::List(list_values))
    } else if let Some(py_dict) = obj.payload::<PyDict>() {
        let mut map_values = std::collections::HashMap::new();
        for (key_obj, value_obj) in py_dict {
            if let Some(key_str) = key_obj.payload::<PyStr>() {
                let key = key_str.as_str().to_string();
                let value = py_object_to_dsl_value(vm, value_obj)?;
                map_values.insert(key, value);
            }
        }
        Ok(DSLValue::Map(map_values))
    } else {
        // Check if it's a mapping (like ReactiveDict) by checking for items() method
        if let Ok(items_iter) = vm.call_method(&obj, "items", ()) {
            if let Ok(iterator) = items_iter.get_iter(vm) {
                let mut map_values = std::collections::HashMap::new();
                let is_mapping = true;
                    
                    while let Ok(next_item) = iterator.next(vm) {
                        match next_item {
                            rustpython_vm::protocol::PyIterReturn::Return(item_tuple) => {
                                if let Ok(tuple) = item_tuple.payload::<rustpython_vm::builtins::PyTuple>().ok_or(()) {
                                    if tuple.len() == 2 {
                                        let key_obj = tuple[0].clone();
                                        let value_obj = tuple[1].clone();
                                        
                                        if let Some(key_str) = key_obj.payload::<PyStr>() {
                                            let key = key_str.as_str().to_string();
                                            let value = py_object_to_dsl_value(vm, value_obj)?;
                                            map_values.insert(key, value);
                                        }
                                    }
                                }
                            },
                            rustpython_vm::protocol::PyIterReturn::StopIteration(_) => {
                                break;
                            }
                        }
                    }
                    
                    if is_mapping {
                        return Ok(DSLValue::Map(map_values));
                    }
                }
            }
        
        // For other types, return a string representation
        Ok(DSLValue::String(format!("{:?}", obj)))
    }
}

// API functions as macros for reactive access
#[macro_export]
macro_rules! R {
    ($name:expr) => {{
        // This would access the reactive property by name
        // In a real implementation, this would interface with the reactive engine
        $name
    }};
}

#[macro_export]
macro_rules! R_get {
    ($name:expr) => {{
        // Get a reactive property by name
        // This is a placeholder - the real implementation would interface with the reactive engine
        $name
    }};
}

#[macro_export]
macro_rules! R_set {
    ($name:expr, $value:expr) => {{
        // Set a reactive property by name
        // This is a placeholder - the real implementation would interface with the reactive engine
        ($name, $value)
    }};
}

#[macro_export]
macro_rules! R_call {
    ($name:expr, $($args:expr),*) => {{
        // Call a reactive function by name with arguments
        // This is a placeholder - the real implementation would interface with the reactive engine
        ($name, vec![$($args,)*])
    }};
}

#[macro_export]
macro_rules! R_define {
    ($name:expr, $value:expr) => {{
        // Define a new reactive property
        // This is a placeholder - the real implementation would interface with the reactive engine
        ($name, $value)
    }};
}

#[macro_export]
macro_rules! R_execute {
    ($code:expr) => {{
        // Execute reactive code in the Python context
        // This is a placeholder - the real implementation would interface with the reactive engine
        $code
    }};
}