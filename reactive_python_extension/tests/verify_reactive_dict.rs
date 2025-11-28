use std::sync::Arc;
use reactive_python_extension::ReactivePythonExtension;
use reactive_dsl_traits::{DSLValue, DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use reactive_python_dsl::PythonRuntime;

#[tokio::test]
async fn test_reactive_dict_support() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Arc::new(ReactiveEngine::new());
    let python_runtime = PythonRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(python_runtime);
    let reactive_py_ext = ReactivePythonExtension::new(engine.clone(), runtime_ref.clone());

    let python_code = r#"
try:
    from reactive_core import R, RAPI

    # Test 1: Create and assign ReactiveDict
    print("Test 1: Creating ReactiveDict...")
    R.user_data = RAPI.ReactiveDict({'name': 'Alice', 'age': 30})
    print(f"Created user_data: {R.user_data}")

    # Test 2: Access via attribute notation
    print("Test 2: Accessing via attribute notation...")
    assert R.user_data.name == 'Alice', f"Expected 'Alice', got {R.user_data.name}"
    assert R.user_data.age == 30, f"Expected 30, got {R.user_data.age}"
    print("Attribute access works!")

    # Test 3: R.prop_dict.k = 1 syntax
    print("Test 3: Setting up prop_dict...")
    R.prop_dict = {'k': 0}
    print(f"prop_dict initialized: {R.prop_dict}")
    print(f"prop_dict type: {type(R.prop_dict)}")
    
    print("Test 3b: Setting prop_dict.k = 1...")
    R.prop_dict.k = 1
    print(f"prop_dict after assignment: {R.prop_dict}")
    
    print("Test 3c: Verifying prop_dict.k...")
    assert R.prop_dict.k == 1, f"Expected 1, got {R.prop_dict.k}"
    print("Property dict key assignment works!")

    print("All tests passed!")
except BaseException as e:
    import traceback
    print(f"ERROR: {e}")
    traceback.print_exc()
    raise
"#;

    let result = reactive_py_ext.execute_with_reactive_objects_async(python_code).await?;
    println!("Execution result: {:?}", result);

    // Verify in engine
    let user_data = runtime_ref.get_property("user_data").await?.get_value().await?;
    println!("user_data in engine: {:?}", user_data);
    
    // Check if user_data is a Map
    if let DSLValue::Map(map) = user_data {
        if let Some(DSLValue::String(name)) = map.get("name") {
             assert_eq!(name, "Alice");
        } else {
            panic!("name not found or not string");
        }
    } else {
        panic!("user_data is not a map");
    }

    let prop_dict = runtime_ref.get_property("prop_dict").await?.get_value().await?;
    if let DSLValue::Map(map) = prop_dict {
        if let Some(DSLValue::Integer(k)) = map.get("k") {
            assert_eq!(*k, 1);
        } else {
            panic!("k not found or not integer");
        }
    } else {
        panic!("prop_dict is not a map");
    }

    Ok(())
}
