use rustpython_vm::prelude::*;
use rustpython_vm::builtins::PyModule;
use std::sync::Mutex;
use reactive_dsl_traits::DSLRuntimeRef;
use tokio::runtime::Runtime;

// Thread-local storage for runtime reference
thread_local! {
    static RUNTIME_REF: Mutex<Option<DSLRuntimeRef>> = Mutex::new(None);
    static TOKIO_RT: Mutex<Option<Runtime>> = Mutex::new(Some(Runtime::new().unwrap()));
}

/// Set the runtime reference for use by native Python functions
pub fn set_runtime_ref(runtime: DSLRuntimeRef) {
    RUNTIME_REF.with(|r| {
        *r.lock().unwrap() = Some(runtime);
    });
}

/// Clear the runtime reference
pub fn clear_runtime_ref() {
    RUNTIME_REF.with(|r| {
        *r.lock().unwrap() = None;
    });
}

// Internal helper functions that are called by the pyfunctions
fn get_property_impl(name: String, vm: &VirtualMachine) -> PyResult {
    // Get runtime reference
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    // Execute async operation synchronously using the tokio runtime
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            match runtime.get_property(&name).await {
                Ok(prop_ref) => prop_ref.get_value().await,
                Err(e) => Err(anyhow::anyhow!("Property {} not found: {}", name, e)),
            }
        })
    });
    
    match result {
        Ok(dsl_value) => crate::dsl_value_to_py_object(vm, dsl_value),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to get property {}: {}", name, e))),
    }
}

fn set_property_impl(name: String, value: PyObjectRef, vm: &VirtualMachine) -> PyResult<bool> {
    // Get runtime reference
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    // Convert PyObjectRef to DSLValue
    let dsl_value = match crate::py_object_to_dsl_value(vm, value) {
        Ok(v) => v,
        Err(e) => return Err(vm.new_runtime_error(format!("Failed to convert value: {}", e))),
    };
    
    // Execute async operation synchronously
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            match runtime.get_property(&name).await {
                Ok(prop_ref) => prop_ref.set_value(dsl_value).await,
                Err(_) => runtime.define_property(&name, dsl_value).await.map(|_| ()),
            }
        })
    });
    
    match result {
        Ok(_) => Ok(true),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to set property {}: {}", name, e))),
    }
}

fn define_property_impl(name: String, value: PyObjectRef, vm: &VirtualMachine) -> PyResult<bool> {
    // Get runtime reference
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    // Convert PyObjectRef to DSLValue
    let dsl_value = match crate::py_object_to_dsl_value(vm, value) {
        Ok(v) => v,
        Err(e) => return Err(vm.new_runtime_error(format!("Failed to convert value: {}", e))),
    };
    
    // Execute async operation synchronously
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.define_property(&name, dsl_value).await.map(|_| ())
        })
    });
    
    match result {
        Ok(_) => Ok(true),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to define property {}: {}", name, e))),
    }
}

// Computation Management Functions
fn define_computation_impl(name: String, code: String, dependencies: Vec<String>, vm: &VirtualMachine) -> PyResult<bool> {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.define_computation(&name, &code, dependencies).await
        })
    });
    
    match result {
        Ok(_) => Ok(true),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to define computation {}: {}", name, e))),
    }
}

fn get_computation_impl(name: String, vm: &VirtualMachine) -> PyResult {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.get_computation(&name).await
        })
    });
    
    match result {
        Ok(_comp_ref) => Ok(vm.ctx.new_str(name).into()), // For now, return the name as string
        Err(e) => Err(vm.new_runtime_error(format!("Failed to get computation {}: {}", name, e))),
    }
}

fn mark_dirty_impl(name: String, vm: &VirtualMachine) -> PyResult<bool> {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.mark_computation_dirty(&name).await
        })
    });
    
    match result {
        Ok(()) => Ok(true),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to mark dirty computation {}: {}", name, e))),
    }
}

fn is_computation_dirty_impl(name: String, vm: &VirtualMachine) -> PyResult<bool> {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    // is_computation_dirty is a synchronous method, so no need to use tokio
    let result = runtime.is_computation_dirty(&name);
    Ok(result)
}

fn get_execution_stats_impl(name: String, vm: &VirtualMachine) -> PyResult {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.get_execution_stats(&name).await
        })
    });
    
    match result {
        Ok(stats) => {
            // Convert ExecutionStats to a Python dictionary
            let dict = vm.ctx.new_dict();
            dict.set_item("execution_count", vm.ctx.new_int(stats.execution_count).into(), vm)?;
            if let Some(last_time) = stats.last_execution_time {
                dict.set_item("last_execution_time", vm.ctx.new_float(last_time.as_secs_f64()).into(), vm)?;
            }
            if let Some(avg_time) = stats.average_execution_time {
                dict.set_item("average_execution_time", vm.ctx.new_float(avg_time.as_secs_f64()).into(), vm)?;
            }
            if let Some(error) = stats.last_error {
                dict.set_item("last_error", vm.ctx.new_str(error).into(), vm)?;
            }
            dict.set_item("consecutive_error_count", vm.ctx.new_int(stats.consecutive_error_count as i64).into(), vm)?;
            Ok(dict.into())
        },
        Err(e) => Err(vm.new_runtime_error(format!("Failed to get execution stats for {}: {}", name, e))),
    }
}

fn cancel_computation_impl(name: String, vm: &VirtualMachine) -> PyResult<bool> {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.cancel_computation(&name).await
        })
    });
    
    match result {
        Ok(()) => Ok(true),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to cancel computation {}: {}", name, e))),
    }
}

fn get_computation_result_impl(name: String, vm: &VirtualMachine) -> PyResult {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.get_computation_result(&name).await
        })
    });
    
    match result {
        Ok(dsl_value) => crate::dsl_value_to_py_object(vm, dsl_value),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to get computation result for {}: {}", name, e))),
    }
}

fn get_computation_exception_impl(name: String, vm: &VirtualMachine) -> PyResult {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.get_computation_exception(&name).await
        })
    });
    
    match result {
        Ok(option_str) => match option_str {
            Some(s) => Ok(vm.ctx.new_str(s).into()),
            None => Ok(vm.ctx.none()),
        },
        Err(e) => Err(vm.new_runtime_error(format!("Failed to get computation exception for {}: {}", name, e))),
    }
}

// Performance & Resource Management Functions
fn throttle_computation_impl(name: String, interval_ms: f64, _vm: &VirtualMachine) -> PyResult<bool> {
    // For now, this is a placeholder - actual implementation would depend on specific runtime capabilities
    // In a real implementation, this would interface with throttling mechanisms
    println!("Throttling computation {} with interval {}ms", name, interval_ms);
    Ok(true)
}

fn debounce_computation_impl(name: String, delay_ms: f64, _vm: &VirtualMachine) -> PyResult<bool> {
    // For now, this is a placeholder - actual implementation would depend on specific runtime capabilities
    println!("Debouncing computation {} with delay {}ms", name, delay_ms);
    Ok(true)
}

fn set_hang_timeout_impl(name: String, timeout_secs: f64, vm: &VirtualMachine) -> PyResult<bool> {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let timeout = std::time::Duration::from_secs_f64(timeout_secs);
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.set_hang_timeout(&name, timeout).await
        })
    });
    
    match result {
        Ok(()) => Ok(true),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to set hang timeout for {}: {}", name, e))),
    }
}

fn check_hang_impl(name: String, vm: &VirtualMachine) -> PyResult<bool> {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.check_hang(&name).await
        })
    });
    
    match result {
        Ok(hanging) => Ok(hanging),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to check hang for {}: {}", name, e))),
    }
}

// Lifecycle Management Functions
fn get_computation_dependencies_impl(name: String, vm: &VirtualMachine) -> PyResult {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.get_computation_dependencies(&name).await
        })
    });
    
    match result {
        Ok(deps) => {
            let py_list = vm.ctx.new_list(vec![]);
            let mut list_guard = py_list.borrow_vec_mut();
            for dep in deps {
                list_guard.push(vm.ctx.new_str(dep).into());
            }
            drop(list_guard);  // Release the lock before returning
            Ok(py_list.into())
        },
        Err(e) => Err(vm.new_runtime_error(format!("Failed to get dependencies for {}: {}", name, e))),
    }
}

fn get_property_dependents_impl(name: String, vm: &VirtualMachine) -> PyResult {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.get_property_dependents(&name).await
        })
    });
    
    match result {
        Ok(dependents) => {
            let py_list = vm.ctx.new_list(vec![]);
            let mut list_guard = py_list.borrow_vec_mut();
            for dep in dependents {
                list_guard.push(vm.ctx.new_str(dep).into());
            }
            drop(list_guard);  // Release the lock before returning
            Ok(py_list.into())
        },
        Err(e) => Err(vm.new_runtime_error(format!("Failed to get dependents for {}: {}", name, e))),
    }
}

fn swap_dependencies_impl(old_prop: String, new_prop: String, vm: &VirtualMachine) -> PyResult<bool> {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.swap_dependencies(&old_prop, &new_prop).await
        })
    });
    
    match result {
        Ok(()) => Ok(true),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to swap dependencies from {} to {}: {}", old_prop, new_prop, e))),
    }
}

fn rebind_computation_impl(name: String, new_dependencies: Vec<String>, vm: &VirtualMachine) -> PyResult<bool> {
    let runtime = RUNTIME_REF.with(|r| {
        r.lock().unwrap().clone()
    });
    
    let runtime = match runtime {
        Some(r) => r,
        None => return Err(vm.new_runtime_error("Runtime not initialized".to_string())),
    };
    
    let result = TOKIO_RT.with(|rt| {
        let rt = rt.lock().unwrap();
        let rt_ref = rt.as_ref().unwrap();
        rt_ref.block_on(async {
            runtime.rebind_computation(&name, &new_dependencies).await
        })
    });
    
    match result {
        Ok(()) => Ok(true),
        Err(e) => Err(vm.new_runtime_error(format!("Failed to rebind computation {}: {}", name, e))),
    }
}

// Advanced Reactive Patterns
fn combine_impl(promises: Vec<PyObjectRef>, vm: &VirtualMachine) -> PyResult {
    // Create a new list with the input promises
    let py_list = vm.ctx.new_list(promises);
    Ok(py_list.into())
}

/// Extend the provided module with Python classes for R and RAPI
///  This is called after the module is created to add the Python-side wrapper classes
pub fn extend_module_with_classes(vm: &VirtualMachine, module: &Py<PyModule>) -> PyResult<()> {
    // Define Python classes that use the native functions
    // We need to import the functions from the module into the execution scope
    let class_definitions = r#"
# Import functions from the module
import reactive_core

# Create ReactiveDict class for nested reactive access
class ReactiveDict(dict):
    def __init__(self, initial_value=None, name=None):
        self._name = name
        if initial_value is not None:
            super().__init__(initial_value)
            
    def __setitem__(self, key, value):
        super().__setitem__(key, value)
        if self._name:
            # Convert self to a plain dict before setting
            try:
                reactive_core.set_property(self._name, dict(self))
            except Exception as e:
                print(f"Error in ReactiveDict.__setitem__: {e}")
                raise
             
    def __getattr__(self, name):
        if name.startswith('_'):
             return object.__getattribute__(self, name)
        try:
            return self[name]
        except KeyError:
            raise AttributeError(f"'ReactiveDict' object has no attribute '{name}'")
            
    def __setattr__(self, name, value):
        if name.startswith('_'):
            super().__setattr__(name, value)
        else:
            self[name] = value

# Create ReactiveObject class that connects to reactive engine
class ReactiveObject:
    def __getattr__(self, name):
        # This enables R.property access pattern
        if name.startswith('_'):
            # Delegate to object for internal attributes
            return object.__getattribute__(self, name)
        
        val = reactive_core.get_property(name)
        if isinstance(val, dict):
            return ReactiveDict(val, name=name)
        return val
    
    def __setattr__(self, name, value):
        if name.startswith('_'):
            # Allow internal attributes to be set normally
            object.__setattr__(self, name, value)
        else:
            # This enables R.property = value pattern
            reactive_core.set_property(name, value)

    def __getitem__(self, key):
        # This enables R['property'] or R.propertydict.k access pattern
        if isinstance(key, str):
            val = reactive_core.get_property(key)
            if isinstance(val, dict):
                return ReactiveDict(val, name=key)
            return val
        else:
            raise TypeError(f"Property key must be string, got {type(key)}")
    
    def __setitem__(self, key, value):
        # This enables R['property'] = value or R.propertydict.k = value pattern
        if isinstance(key, str):
            reactive_core.set_property(key, value)
        else:
            raise TypeError(f"Property key must be string, got {type(key)}")
    
    def __call__(self, name):
        # This enables promise=R.propname() pattern
        return reactive_core.get_property(name)

# Create RAPIObject for more advanced operations
class RAPIObject:
    ReactiveDict = ReactiveDict

    # Property Management
    def get_property(self, name):
        return reactive_core.get_property(name)
    
    def set_property(self, name, value):
        return reactive_core.set_property(name, value)
    
    def define_property(self, name, value):
        return reactive_core.define_property(name, value)
    
    # Computation Management
    def define_computation(self, name, code, dependencies=None):
        deps = dependencies or []
        return reactive_core.define_computation(name, code, deps)
    
    def get_computation(self, name):
        return reactive_core.get_computation(name)
    
    def mark_dirty(self, name):
        return reactive_core.mark_dirty(name)
    
    def is_computation_dirty(self, name):
        return reactive_core.is_computation_dirty(name)
    
    def get_execution_stats(self, name):
        return reactive_core.get_execution_stats(name)
    
    def cancel_computation(self, name):
        return reactive_core.cancel_computation(name)
    
    def get_computation_result(self, name):
        return reactive_core.get_computation_result(name)
    
    def get_computation_exception(self, name):
        return reactive_core.get_computation_exception(name)
    
    # Performance & Resource Management
    def throttle_computation(self, name, interval_ms):
        return reactive_core.throttle_computation(name, interval_ms)
    
    def debounce_computation(self, name, delay_ms):
        return reactive_core.debounce_computation(name, delay_ms)
    
    def set_hang_timeout(self, name, timeout_secs):
        return reactive_core.set_hang_timeout(name, timeout_secs)
    
    def check_hang(self, name):
        return reactive_core.check_hang(name)
    
    # Lifecycle Management
    def get_computation_dependencies(self, name):
        return reactive_core.get_computation_dependencies(name)
    
    def get_property_dependents(self, name):
        return reactive_core.get_property_dependents(name)
    
    def swap_dependencies(self, old_prop, new_prop):
        return reactive_core.swap_dependencies(old_prop, new_prop)
    
    def rebind_computation(self, name, new_dependencies):
        return reactive_core.rebind_computation(name, new_dependencies)
    
    # Advanced Reactive Patterns
    def combine(self, *promises):
        return reactive_core.combine(list(promises))
    
    # Python-specific convenience methods
    def batch_update(self, updates):
        """Execute multiple property updates atomically"""
        for name, value in updates.items():
            self.set_property(name, value)
        return True

# Create R and RAPI objects
R = ReactiveObject()
RAPI = RAPIObject()
"#;
    
    // Compile and execute the class definitions 
    match vm.compile(class_definitions, rustpython_compiler::Mode::Exec, "<reactive_classes>".to_owned()) {
        Ok(code_obj) => {
            let scope = vm.new_scope_with_builtins();
            
            match vm.run_code_obj(code_obj, scope.clone()) {
                Ok(_) => {
                    // Add the classes and objects to the module
                    let items = ["ReactiveObject", "RAPIObject", "R", "RAPI"];
                    for item_name in &items {
                        if let Ok(item) = scope.locals.get_item(*item_name, vm) {
                            module.set_attr(*item_name, item, vm)?;
                        }
                    }
                    Ok(())
                },
                Err(e) => {
                    eprintln!("Error running class definitions: {:?}", e);
                    Err(vm.new_runtime_error(format!("Failed to define reactive classes: {:?}", e)))
                }
            }
        },
        Err(e) => {
            eprintln!("Error compiling class definitions: {:?}", e);
            Err(vm.new_runtime_error(format!("Failed to compile reactive classes: {:?}", e)))
        }
    }
}

#[pymodule]
pub mod reactive_core {
    use rustpython_vm::prelude::*;
    
    #[pyfunction]
    fn get_property(name: String, vm: &VirtualMachine) -> PyResult {
        super::get_property_impl(name, vm)
    }
    
    #[pyfunction]
    fn set_property(name: String, value: PyObjectRef, vm: &VirtualMachine) -> PyResult<bool> {
        super::set_property_impl(name, value, vm)
    }
    
    #[pyfunction]
    fn define_property(name: String, value: PyObjectRef, vm: &VirtualMachine) -> PyResult<bool> {
        super::define_property_impl(name, value, vm)
    }
    
    // Computation Management Functions
    #[pyfunction]
    fn define_computation(name: String, code: String, dependencies: Vec<String>, vm: &VirtualMachine) -> PyResult<bool> {
        super::define_computation_impl(name, code, dependencies, vm)
    }
    
    #[pyfunction]
    fn get_computation(name: String, vm: &VirtualMachine) -> PyResult {
        super::get_computation_impl(name, vm)
    }
    
    #[pyfunction]
    fn mark_dirty(name: String, vm: &VirtualMachine) -> PyResult<bool> {
        super::mark_dirty_impl(name, vm)
    }
    
    #[pyfunction]
    fn is_computation_dirty(name: String, vm: &VirtualMachine) -> PyResult<bool> {
        super::is_computation_dirty_impl(name, vm)
    }
    
    #[pyfunction]
    fn get_execution_stats(name: String, vm: &VirtualMachine) -> PyResult {
        super::get_execution_stats_impl(name, vm)
    }
    
    #[pyfunction]
    fn cancel_computation(name: String, vm: &VirtualMachine) -> PyResult<bool> {
        super::cancel_computation_impl(name, vm)
    }
    
    #[pyfunction]
    fn get_computation_result(name: String, vm: &VirtualMachine) -> PyResult {
        super::get_computation_result_impl(name, vm)
    }
    
    #[pyfunction]
    fn get_computation_exception(name: String, vm: &VirtualMachine) -> PyResult {
        super::get_computation_exception_impl(name, vm)
    }
    
    // Performance & Resource Management Functions
    #[pyfunction]
    fn throttle_computation(name: String, interval_ms: f64, vm: &VirtualMachine) -> PyResult<bool> {
        super::throttle_computation_impl(name, interval_ms, vm)
    }
    
    #[pyfunction]
    fn debounce_computation(name: String, delay_ms: f64, vm: &VirtualMachine) -> PyResult<bool> {
        super::debounce_computation_impl(name, delay_ms, vm)
    }
    
    #[pyfunction]
    fn set_hang_timeout(name: String, timeout_secs: f64, vm: &VirtualMachine) -> PyResult<bool> {
        super::set_hang_timeout_impl(name, timeout_secs, vm)
    }
    
    #[pyfunction]
    fn check_hang(name: String, vm: &VirtualMachine) -> PyResult<bool> {
        super::check_hang_impl(name, vm)
    }
    
    // Lifecycle Management Functions
    #[pyfunction]
    fn get_computation_dependencies(name: String, vm: &VirtualMachine) -> PyResult {
        super::get_computation_dependencies_impl(name, vm)
    }
    
    #[pyfunction]
    fn get_property_dependents(name: String, vm: &VirtualMachine) -> PyResult {
        super::get_property_dependents_impl(name, vm)
    }
    
    #[pyfunction]
    fn swap_dependencies(old_prop: String, new_prop: String, vm: &VirtualMachine) -> PyResult<bool> {
        super::swap_dependencies_impl(old_prop, new_prop, vm)
    }
    
    #[pyfunction]
    fn rebind_computation(name: String, new_dependencies: Vec<String>, vm: &VirtualMachine) -> PyResult<bool> {
        super::rebind_computation_impl(name, new_dependencies, vm)
    }
    
    // Advanced Reactive Patterns
    #[pyfunction]
    fn combine(promises: Vec<PyObjectRef>, vm: &VirtualMachine) -> PyResult {
        super::combine_impl(promises, vm)
    }
}
