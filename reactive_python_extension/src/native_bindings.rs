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

    def get_property(self, name):
        return reactive_core.get_property(name)
    
    def set_property(self, name, value):
        return reactive_core.set_property(name, value)
    
    def define_property(self, name, value):
        return reactive_core.define_property(name, value)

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
}
