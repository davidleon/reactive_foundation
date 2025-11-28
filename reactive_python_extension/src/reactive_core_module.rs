use rustpython_vm::{
    PyResult, VirtualMachine,
};
use rustpython_vm::convert::IntoObject;
use reactive_dsl_traits::DSLRuntimeRef;

/// Register the reactive_core module using native bindings with #[pymodule]
pub fn register_reactive_core_module_with_runtime(vm: &VirtualMachine, runtime: DSLRuntimeRef) -> PyResult<()> {
    // Set the runtime reference for use by native functions
    crate::native_bindings::set_runtime_ref(runtime);
    
    // Create the native module using the #[pymodule] generated make_module function
    let module = crate::native_bindings::reactive_core::make_module(vm);
    
    // Add the module to sys.modules FIRST so it can be imported by the Python class definitions
    let sys_module = vm.sys_module.clone();
    let sys_modules = sys_module.get_attr("modules", vm)?;
    sys_modules.set_item("reactive_core", module.clone().into_object(), vm)?;
    
    // Now extend the module with Python classes (R and RAPI) - they can import reactive_core
    crate::native_bindings::extend_module_with_classes(vm, &module)?;
    
    Ok(())
}