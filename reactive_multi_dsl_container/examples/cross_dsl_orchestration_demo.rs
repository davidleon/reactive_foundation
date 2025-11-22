//! Cross-DSL orchestration example
//! This demonstrates how to define computations in different DSLs and orchestrate them

use reactive_multi_dsl_container::{ReactiveMultiDSLContainer, CrossDSLOperation};
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::DSLValue;
use std::sync::Arc;
use std::collections::HashMap;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create a reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create and initialize the multi-DSL container
    let mut container = ReactiveMultiDSLContainer::new();
    container.initialize(engine.clone())?;
    
    println!("=== Cross-DSL Computation Orchestration Example ===\n");
    
    // Example 1: Simple computations in different DSLs
    println!("1. Executing simple computations in different DSLs:");
    
    // Python computation
    let py_result = container.execute_in_dsl("python", "result = 10 * 5\nresult").await?;
    println!("   Python: 10 * 5 = {:?}", py_result);
    
    // JavaScript computation
    let js_result = container.execute_in_dsl("javascript", "8 + 7").await?;
    println!("   JavaScript: 8 + 7 = {:?}", js_result);
    
    // Lua computation
    let lua_result = container.execute_in_dsl("lua", "return 15 * 2").await?;
    println!("   Lua: 15 * 2 = {:?}", lua_result);
    
    // Example 2: Define properties and computations in different DSLs
    println!("\n2. Defining properties and computations across DSLs:");
    
    // Define a shared property in Python
    let _input_prop = container.define_property_in_dsl(
        "python",
        "shared_input",
        DSLValue::Integer(20)
    ).await?;
    println!("   Defined shared_input property in Python with value 20");
    
    // Create a Python computation
    let py_comp = container.define_computation_in_dsl(
        "python",
        "py_doubler",
        "shared_input * 2",
        vec!["shared_input".to_string()]
    ).await?;
    println!("   Created Python computation: py_doubler");
    
    // Execute the Python computation
    let py_comp_result = py_comp.execute().await?;
    println!("   Python computation result: {:?}", py_comp_result);
    
    // Example 3: Cross-DSL orchestration using the orchestration system
    println!("\n3. Cross-DSL orchestration using orchestration system:");
    
    if let Some(orchestration) = container.get_orchestration() {
        // Create a sequence of operations across different DSLs
        let operations = vec![
            CrossDSLOperation::ExecuteCode {
                dsl_name: "python".to_string(),
                code: "value = 42".to_string(),
                result_property: Some("python_result".to_string()),
            },
            CrossDSLOperation::ExecuteCode {
                dsl_name: "javascript".to_string(),
                code: "python_result + 10".to_string(),  // Access Python's result
                result_property: Some("js_result".to_string()),
            },
            CrossDSLOperation::ExecuteCode {
                dsl_name: "lua".to_string(),
                code: "js_result * 2".to_string(),  // Access JavaScript's result
                result_property: Some("final_result".to_string()),
            },
        ];
        
        // Create a complex cross-DSL computation
        let cross_dsl_comp = orchestration.create_complex_cross_dsl_computation(
            "cross_dsl_workflow",
            operations,
            vec![]
        ).await?;
        
        // Execute the cross-DSL computation
        let final_result = cross_dsl_comp.execute().await?;
        println!("   Cross-DSL workflow result: {:?}", final_result);
        
        // Example 4: Execute with dependencies
        println!("\n4. Executing DSL code with dependencies:");
        
        // Set up a shared property in the reactive engine
        let _input_prop = engine.define_property("input_value", 10i64);
        
        // Execute Python code with dependencies
        let py_with_deps = orchestration.execute_dsl_code_with_dependencies(
            "python",
            "input_value * 3",
            &[String::from("input_value")]
        ).await?;
        println!("   Python with dependencies: input_value * 3 = {:?}", py_with_deps);
        
        // Execute JavaScript code with dependencies
        let js_with_deps = orchestration.execute_dsl_code_with_dependencies(
            "javascript",
            "input_value + 15",
            &[String::from("input_value")]
        ).await?;
        println!("   JavaScript with dependencies: input_value + 15 = {:?}", js_with_deps);
        
        // Example 5: Data exchange between DSLs
        println!("\n5. Data exchange between DSLs:");
        
        let exchange_operations = vec![
            ("python", "initial = 100", Some("exchange_value")),
            ("javascript", "exchange_value / 10", Some("js_processed")),
            ("lua", "js_processed + 5", None), // Don't store this result in a property
        ];
        
        let exchange_result = orchestration.execute_with_data_exchange(
            exchange_operations
        ).await?;
        println!("   Data exchange result: {:?}", exchange_result);
    }
    
    // Example 6: Create a cross-DSL computation with a mapping of DSL-specific code
    println!("\n6. Creating a cross-DSL computation with DSL-specific code mapping:");
    
    let mut dsl_code_map = HashMap::new();
    dsl_code_map.insert("python".to_string(), "25".to_string());  // Simple value
    dsl_code_map.insert("javascript".to_string(), "50".to_string());  // Simple value  
    dsl_code_map.insert("lua".to_string(), "75".to_string());  // Simple value
    
    if let Some(orchestration) = container.get_orchestration() {
        let cross_comp = orchestration.create_cross_dsl_computation(
            "simple_cross_dsl",
            dsl_code_map,
            vec![]
        ).await?;
        
        let cross_result = cross_comp.execute().await?;
        println!("   Simple cross-DSL result: {:?}", cross_result);
    }
    
    println!("\n=== Cross-DSL Orchestration Example Completed ===");
    
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[tokio::test]
    async fn demo_cross_dsl_orchestration() {
        // This is just to show how you could use the orchestration in testing
        let engine = Arc::new(ReactiveEngine::new());
        let mut container = ReactiveMultiDSLContainer::new();
        container.initialize(engine.clone()).unwrap();
        
        // Execute code in different DSLs
        let py_result = container.execute_in_dsl("python", "x = 10\ny = 20\nx + y").await.unwrap();
        let js_result = container.execute_in_dsl("javascript", "15 + 25").await.unwrap();
        let lua_result = container.execute_in_dsl("lua", "return 30 * 2").await.unwrap();
        
        println!("Python result: {:?}", py_result);
        println!("JavaScript result: {:?}", js_result);
        println!("Lua result: {:?}", lua_result);
        
        assert!(matches!(py_result, DSLValue::Integer(_) | DSLValue::Float(_) | DSLValue::String(_)));
        assert!(matches!(js_result, DSLValue::Integer(_) | DSLValue::Float(_)));
        assert!(matches!(lua_result, DSLValue::Integer(_) | DSLValue::Float(_) | DSLValue::String(_)));
    }
}
