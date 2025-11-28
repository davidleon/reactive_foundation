use rustpython_vm::{
    builtins::{PyDict, PyStr, PyList, PyTuple, PyInt, PyFloat, PyBool}, 
    PyObjectRef, PyResult, VirtualMachine
};
use reactive_dsl_traits::{DSLValue, DSLRuntimeRef};
use crate::property_access::ReactivePropertyAccessor;
use std::sync::Arc;

// Function to get a reactive property from Python
pub fn py_get_property(vm: &VirtualMachine, accessor: &ReactivePropertyAccessor, name: PyObjectRef) -> PyResult<PyObjectRef> {
    // Convert the Python string to a Rust string
    let name_str = vm.to_str(&name).map_err(|_| vm.new_type_error("Property name must be a string".to_owned()))?;
    
    // This is a synchronous function but the actual implementation is async
    // For demo purposes, we'll return a placeholder
    Ok(vm.ctx.new_str(format!("property_{}", name_str)).into())
}

// Function to set a reactive property from Python
pub fn py_set_property(vm: &VirtualMachine, accessor: &ReactivePropertyAccessor, name: PyObjectRef, value: PyObjectRef) -> PyResult<()> {
    // Convert the Python string to a Rust string
    let name_str = vm.to_str(&name).map_err(|_| vm.new_type_error("Property name must be a string".to_owned()))?;
    
    // This is a synchronous function but the actual implementation is async
    // For demo purposes, we'll just return success
    Ok(())
}

// ReactiveDict implementation to support nested access
pub fn create_reactive_dict(vm: &VirtualMachine) -> PyObjectRef {
    vm.ctx.new_dict().into()
}

// Register the reactive functions with the VM and make R/RAPI available globally
pub fn register_reactive_module(vm: &VirtualMachine, accessor: &ReactivePropertyAccessor) -> PyResult<()> {
    // Create the reactive module
    let reactive_module = vm.new_module("reactive", vm.ctx.new_dict());
    
    // Create closures that capture the accessor - but RustPython doesn't make this easy
    // Instead, we'll add these functions when we can properly connect the runtime
    
    // Register the module globally
    vm.insert_sys_module("reactive".to_owned().into(), reactive_module);
    
    Ok(())
}

// Helper function to create an R-like object for a Python VM
pub fn setup_r_objects_in_vm(vm: &VirtualMachine, runtime: DSLRuntimeRef) -> PyResult<()> {
    // Create the R and RAPI objects as Python classes with reactive capabilities
    let setup_code = r#"
import sys

# Global references to the reactive runtime accessor
_reactive_runtime_accessor = None

class ReactiveObject:
    def __init__(self):
        pass
    
    def __getattr__(self, name):
        # This enables R.property access pattern
        global _reactive_runtime_accessor
        if _reactive_runtime_accessor is not None:
            # Call the accessor to get the property value
            try:
                return _reactive_runtime_accessor.get_property_sync(name)
            except:
                return f'demo_value_for_{name}'
        else:
            # For demo purposes, return a simple placeholder
            return f'demo_value_for_{name}'
    
    def __setattr__(self, name, value):
        if name.startswith('_'):
            # Internal attributes
            object.__setattr__(self, name, value)
        else:
            # This enables R.property = value pattern
            global _reactive_runtime_accessor
            if _reactive_runtime_accessor is not None:
                # Call the accessor to set the property value
                try:
                    success = _reactive_runtime_accessor.set_property_sync(name, value)
                    if not success:
                        setattr(self, f'_cached_{name}', value)
                except:
                    setattr(self, f'_cached_{name}', value)
            else:
                # For demo purposes, store locally
                setattr(self, f'_cached_{name}', value)
    
    def __getitem__(self, key):
        # This enables R['property'] or R.propertydict.k access pattern
        if isinstance(key, str):
            return self.__getattr__(key)
        else:
            raise TypeError(f"Property key must be string, got {type(key)}")
    
    def __setitem__(self, key, value):
        # This enables R['property'] = value or R.propertydict.k = value pattern
        if isinstance(key, str):
            self.__setattr__(key, value)
        else:
            raise TypeError(f"Property key must be string, got {type(key)}")

class RAPIObject:
    def __init__(self):
        pass
    
    def get_property(self, name):
        # In a real implementation, this would call back to the reactive engine
        global _reactive_runtime_accessor
        if _reactive_runtime_accessor is not None:
            try:
                return _reactive_runtime_accessor.get_property_sync(name)
            except:
                return f'demo_api_value_for_{name}'
        else:
            # For demo purposes, return a placeholder
            return f'demo_api_value_for_{name}'
    
    def set_property(self, name, value):
        # In a real implementation, this would call back to the reactive engine
        global _reactive_runtime_accessor
        if _reactive_runtime_accessor is not None:
            try:
                return _reactive_runtime_accessor.set_property_sync(name, value)
            except:
                return True
        else:
            # For demo purposes, return success
            return True
    
    def define_property(self, name, value):
        # In a real implementation, this would define a property in the reactive engine
        global _reactive_runtime_accessor
        if _reactive_runtime_accessor is not None:
            try:
                return _reactive_runtime_accessor.set_property_sync(name, value)
            except:
                return True
        else:
            # For demo purposes, return success
            return True

# Create the R and RAPI objects
R = ReactiveObject()
RAPI = RAPIObject()

# Add them to builtins so they're globally accessible
import builtins
builtins.R = R
builtins.RAPI = RAPI

# Function to connect to the actual reactive runtime
def _connect_to_reactive_runtime(runtime_accessor):
    global _reactive_runtime_accessor
    _reactive_runtime_accessor = runtime_accessor

builtins._connect_to_reactive_runtime = _connect_to_reactive_runtime
"#;

    match vm.compile(setup_code, rustpython_compiler::Mode::Exec, "<setup>".to_owned()) {
        Ok(code_obj) => {
            let scope = vm.new_scope_with_builtins();
            match vm.run_code_obj(code_obj, scope) {
                Ok(_) => {
                    // Now try to create a Python object that can access reactive properties
                    // For now, we'll just return success
                    Ok(())
                },
                Err(e) => {
                    eprintln!("Error running setup code: {:?}", e);
                    Err(vm.new_runtime_error(format!("Failed to setup R/RAPI: {:?}", e)))
                },
            }
        },
        Err(e) => {
            eprintln!("Error compiling setup code: {:?}", e);
            Err(vm.new_runtime_error(format!("Failed to compile R/RAPI setup: {:?}", e)))
        },
    }
}