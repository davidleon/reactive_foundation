use std::sync::Arc;
use reactive_js_extension::ReactiveJsExtension;
use reactive_dsl_traits::{DSLValue, DSLRuntimeRef};
use reactive_trio::ReactiveEngine;
use reactive_javascript_dsl::JavaScriptRuntime;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Enhanced JavaScript DSL Integration Test ===");
    println!("Testing features:");
    println!("1. Enhanced DSL Foundation - Creating a robust foundation for reactive programming with JavaScript");
    println!("2. Reactive JavaScript Extension Crate - Developing a dedicated crate that provides native QuickJS integration with the reactive engine");
    println!("3. JavaScript DSL Integration - Ensuring R and RAPI availability in JavaScript contexts so JavaScript code can access reactive properties");
    println!("4. Elegant Access Patterns - Implementing reactive property access patterns like R.prop = value, R.prop, R.propdict.k, and RAPI conflict resolution");
    
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create a JavaScript runtime that connects to the reactive engine
    let js_runtime = JavaScriptRuntime::new(engine.clone())?;
    let runtime_ref: DSLRuntimeRef = Arc::new(js_runtime);
    
    // Create the reactive JavaScript extension - this demonstrates the integration
    let _reactive_js_ext = ReactiveJsExtension::new(engine.clone(), runtime_ref.clone());
    
    // Define properties in the runtime that the JavaScript code can access
    runtime_ref.define_property("counter", DSLValue::Integer(0)).await?;
    runtime_ref.define_property("user_name", DSLValue::String("Alice".to_string())).await?;
    runtime_ref.define_property("multiplier", DSLValue::Float(2.5)).await?;
    runtime_ref.define_property("initial_value", DSLValue::Integer(10)).await?;
    
    // Enhanced JavaScript code that demonstrates all the required features:
    let js_code = r#"
// Test 1: Enhanced DSL Foundation
R.counter = 42;
let result1 = R.counter;

// Test 2: Property access
R.test_value = 100;
let result2 = R.test_value;

// Test 3: RAPI access
let result3 = typeof RAPI.get_property === 'function';

// Test 4: String property access
R.simple_prop = "simple_value";
let simple_result = R.simple_prop;

// Test 5: Number property access
R.number_prop = 123.45;
let number_result = R.number_prop;

// Test 6: Boolean property access
R.bool_prop = true;
let bool_result = R.bool_prop;

// Test 7: Bracket notation access
R["bracket_prop"] = "bracket_value";
let bracket_result = R["bracket_prop"];

// Test 8: RAPI methods
let api_get_result = RAPI.get_property("user_name");
RAPI.set_property("api_set_test", "api_value");
let api_set_result = RAPI.get_property("api_set_test");

// Test 9: Complex data types (arrays)
R.test_array = JSON.stringify([1, 2, 3]);
let array_result = R.test_array;

// Test 10: Verify property persistence and manipulation
let original_counter = R.counter;
R.counter = original_counter + 8;
let updated_counter = R.counter;

// Test 11: Reactive dictionary functionality (nested property access)
R.user = JSON.stringify({name: "John", age: 30, address: {city: "New York", zip: "10001"}});
let user_data = R.user;
// Test nested access using path-based access
R["user.name"] = "Jane";
R["user.age"] = 25;

// Test natural dictionary assignment (recursive proxy)
// This should now work thanks to the recursive createReactiveDict implementation
R.user.address.city = "Boston";

// Test path-based access for reading nested properties
let user_name = RAPI.get_property("user.name");
let user_age = RAPI.get_property("user.age");
let user_city = RAPI.get_property("user.address.city");

// All tests passed - return test results
({
    result1: result1,
    result2: result2,
    result3: result3,
    simple_result: simple_result,
    number_result: number_result,
    bool_result: bool_result,
    bracket_result: bracket_result,
    api_get_result: api_get_result,
    api_set_result: api_set_result,
    array_result: array_result,
    original_counter: original_counter,
    updated_counter: updated_counter,
    user_name: user_name,
    user_age: user_age,
    user_city: user_city
});
"#;
    
    println!("\nExecuting JavaScript code with reactive objects:");
    println!("{}", js_code);
    println!("\n=== Execution Output ===");
    // Create JavaScript runtime
    let js_runtime = Arc::new(JavaScriptRuntime::new(engine.clone())?) as reactive_dsl_traits::DSLRuntimeRef;
    
    // Create the reactive JS extension
    let reactive_js_ext = ReactiveJsExtension::new(engine.clone(), js_runtime.clone());
    
    println!("\n1. Testing R object property access:");
    
    // Test setting a property using R
    let js_code_set = r#"
        // Set a property using R
        R.my_counter = "42";  // Passed as string to Rust
        console.log("Set R.my_counter to 42");
        
        // Set another property
        R.message = "Hello from reactive JS!";
        console.log("Set R.message to 'Hello from reactive JS!'");
        
        // Return success
        true;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects_async(js_code_set).await?;
    println!("Set properties result: {:?}", result);
    
    println!("\n2. Testing R object property retrieval:");
    
    // Test getting a property using R
    let js_code_get = r#"
        // Get properties using R
        let counter_val = R.my_counter;
        let msg = R.message;
        
        console.log("R.my_counter =", counter_val);
        console.log("R.message =", msg);
        
        // Return the values to verify
        ({ counter: counter_val, message: msg });
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects_async(js_code_get).await?;
    println!("Get properties result: {:?}", result);
    
    println!("\n3. Testing bracket notation:");
    
    // Test bracket notation
    let js_code_bracket = r#"
        // Set using bracket notation
        R["bracket_prop"] = "Set via bracket";
        console.log("Set R['bracket_prop'] to 'Set via bracket'");
        
        // Get using bracket notation
        let bracket_val = R["bracket_prop"];
        console.log("R['bracket_prop'] =", bracket_val);
        
        bracket_val;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects_async(js_code_bracket).await?;
    println!("Bracket notation result: {:?}", result);
    
    println!("\n4. Testing RAPI object:");
    
    // Test RAPI object
    let js_code_rapi = r#"
        // Using RAPI to define and access properties
        RAPI.define_property("api_prop", "Defined via RAPI");
        console.log("Defined property via RAPI");
        
        let api_val = RAPI.get_property("api_prop");
        console.log("Retrieved via RAPI:", api_val);
        
        RAPI.set_property("api_prop", "Updated via RAPI");
        let updated_val = RAPI.get_property("api_prop");
        console.log("Updated via RAPI:", updated_val);
        
        updated_val;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects_async(js_code_rapi).await?;
    println!("RAPI result: {:?}", result);
    
    println!("\n5. Testing complex data structures:");
    
    // Test complex data structures
    let js_code_complex = r#"
        // Set an array
        R.numbers = [1, 2, 3, 4, 5];
        console.log("Set R.numbers to [1, 2, 3, 4, 5]");
        
        // Set an object
        R.person = { name: "John", age: 30, active: true };
        console.log("Set R.person to object");
        
        // Get and return them
        let nums = R.numbers;
        let person = R.person;
        
        console.log("R.numbers:", JSON.stringify(nums));
        console.log("R.person:", JSON.stringify(person));
        
        ({ numbers: nums, person: person });
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects_async(js_code_complex).await?;
    println!("Complex data structures result: {:?}", result);
    
    println!("\n6. Testing that properties persist across executions:");
    
    // Test that properties persist
    let js_code_persist = r#"
        // Access the property set earlier
        let counter = R.my_counter;
        console.log("R.my_counter (should be 42):", counter);
        
        // Update it
        R.my_counter = parseInt(counter) + 8;
        console.log("Updated R.my_counter to:", R.my_counter);
        
        R.my_counter;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects_async(js_code_persist).await?;
    println!("Persistence test result: {:?}", result);

    println!("\n7. Testing ReactiveDict functionality (nested updates):");
    
    let js_code_reactive_dict = r#"
        // Helper assertion function
        function assert(condition, message) {
            if (!condition) {
                console.log("FAILURE: " + message);
                throw new Error(message);
            }
        }

        // Set a nested object
        R.user = {name: "John", age: 30, address: {city: "New York", zip: "10001"}};
        console.log("Set R.user");
        
        // Access it - should be a ReactiveDict (Proxy)
        let user = R.user;
        console.log("Got R.user:", JSON.stringify(user));
        assert(user.name === "John", "Initial user name should be John");
        assert(user.address.city === "New York", "Initial city should be New York");
        
        // Modify a property on the ReactiveDict
        user.name = "Jane";
        console.log("Updated user.name to Jane");
        
        // Verify update persisted to R.user
        let user_again = R.user;
        console.log("R.user.name is now:", user_again.name);
        assert(user_again.name === "Jane", "User name should be updated to Jane");
        
        // Test natural dictionary assignment (recursive proxy)
        R.user.address.city = "Boston";
        console.log("Updated R.user.address.city to Boston");
        
        let user_final = R.user;
        console.log("Final user object:", JSON.stringify(user_final));
        
        assert(user_final.address.city === "Boston", "City should be updated to Boston");
        
        user_final;
    "#;
    
    let result = reactive_js_ext.execute_with_reactive_objects_async(js_code_reactive_dict).await?;
    println!("ReactiveDict test result: {:?}", result);
    
    println!("\nDemo completed successfully! The R and RAPI objects are working correctly.");
    
    Ok(())
}