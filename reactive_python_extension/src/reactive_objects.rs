use std::sync::Arc;
use rustpython_vm::{
    PyResult, VirtualMachine,
};
use reactive_dsl_traits::DSLRuntimeRef;

/// Register reactive objects (R and RAPI) with the VM
/// This makes them available globally in Python code
pub fn register_reactive_objects_with_vm(
    vm: &VirtualMachine, 
    _engine: Arc<reactive_trio::ReactiveEngine>, 
    runtime: DSLRuntimeRef
) -> PyResult<()> {
    // First, register the reactive_core module with the runtime
    crate::reactive_core_module::register_reactive_core_module_with_runtime(vm, runtime.clone())?;

    // Now import R and RAPI from reactive_core and make them globally available
    let setup_code = r#"
import builtins
import sys

# Import the reactive core module (should be available since it's registered above)
try:
    import reactive_core
    _reactive_available = True
    print("Reactive core module successfully imported")
except ImportError as e:
    _reactive_available = False
    print(f"Warning: reactive_core module not available: {e}")
    raise

# Make R and RAPI globally accessible via builtins
builtins.R = reactive_core.R
builtins.RAPI = reactive_core.RAPI
builtins._reactive_setup_complete = True

print("R and RAPI objects are now globally available")
"#;

    match vm.compile(setup_code, rustpython_compiler::Mode::Exec, "<setup>".to_owned()) {
        Ok(code_obj) => {
            let scope = vm.new_scope_with_builtins();
            match vm.run_code_obj(code_obj, scope) {
                Ok(_) => Ok(()),
                Err(e) => {
                    eprintln!("Error running setup code: {:?}", e);
                    Err(vm.new_runtime_error(format!("Failed to run setup: {:?}", e)))
                },
            }
        },
        Err(e) => {
            eprintln!("Error compiling setup code: {:?}", e);
            Err(vm.new_runtime_error(format!("Failed to compile setup: {:?}", e)))
        },
    }
}