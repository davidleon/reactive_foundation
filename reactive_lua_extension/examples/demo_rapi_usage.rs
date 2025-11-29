use std::sync::Arc;
use reactive_lua_extension::ReactiveLuaExtension;
use reactive_lua_dsl::create_lua_runtime;
use reactive_trio::ReactiveEngine;
use reactive_dsl_traits::{DSLRuntimeRef, DSLValue};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== RAPI Lua Extension Demo ===\n");
    
    // Create reactive engine
    let engine = Arc::new(ReactiveEngine::new());
    
    // Create Lua runtime
    let lua_runtime = create_lua_runtime(engine.clone());
    
    // Create the executor
    let executor = ReactiveLuaExtension::new(engine.clone(), lua_runtime.clone() as DSLRuntimeRef);
    
    // Execute RAPI demonstration script
    println!("Executing RAPI demonstration script...\n");
    let result = executor.execute_with_reactive_objects(
        r#"
        -- Basic RAPI property management
        RAPI.defineProperty("counter", 0)
        RAPI.defineProperty("name", "LuaDemo")
        
        -- Get and set properties
        local counter = RAPI.getProperty("counter")
        print(string.format("Initial counter: %d", counter))
        
        RAPI.setProperty("counter", 5)
        counter = RAPI.getProperty("counter")
        print(string.format("Updated counter: %d", counter))
        
        -- Define a reactive computation
        RAPI.defineComputation("doubled_counter",
            "return counter * 2",
            {"counter"}
        )
        
        -- Execute the computation
        local doubled = RAPI.executeComputation("doubled_counter")
        print(string.format("Doubled counter: %d", doubled))
        
        -- Update the property and re-execute
        RAPI.setProperty("counter", 10)
        doubled = RAPI.executeComputation("doubled_counter")
        print(string.format("New doubled counter: %d", doubled))
        
        -- Get computation statistics
        local stats = RAPI.getExecutionStats("doubled_counter")
        print(string.format("Execution count: %d", stats.execution_count))
        
        -- Demonstrate batch operations
        RAPI.batchUpdate({
            counter = 15,
            name = "UpdatedDemo"
        })
        
        local new_counter = RAPI.getProperty("counter")
        local new_name = RAPI.getProperty("name")
        print(string.format("After batch update - counter: %d, name: %s", new_counter, new_name))
        
        -- Create a snapshot
        local snapshot = RAPI.createSnapshot(true)
        print(string.format("Created snapshot at: %d", snapshot.timestamp))
        
        -- Demonstrate error handling
        RAPI.setErrorPropagation("doubled_counter", false)
        
        -- Return a summary
        return {
            final_counter = RAPI.getProperty("counter"),
            final_name = RAPI.getProperty("name"),
            execution_count = stats.execution_count
        }
        "#
    )?;
    
    // Print the result
    println!("\n=== Execution Result ===");
    if let DSLValue::Map(map) = result {
        for (key, value) in map {
            println!("{}: {:?}", key, value);
        }
    }
    
    println!("\n=== Advanced RAPI Features ===");
    
    // Test advanced features
    let advanced_result = executor.execute_with_reactive_objects(
        r#"
        -- Define a more complex computation chain
        RAPI.defineProperty("base_value", 100)
        
        RAPI.defineComputation("step1",
            "return base_value + 10",
            {"base_value"}
        )
        
        RAPI.defineComputation("step2",
            "return step1 * 2",
            {"step1"}
        )
        
        RAPI.defineComputation("final_result",
            "return step2 - 5",
            {"step2"}
        )
        
        -- Execute the chain
        local result = RAPI.executeComputation("final_result")
        print(string.format("Computation chain result: %d", result))
        
        -- Get computation dependencies
        local deps = RAPI.getComputationDependencies("final_result")
        print("Dependencies for final_result:")
        for i, dep in ipairs(deps) do
            print(string.format("  %d. %s", i, dep))
        end
        
        -- Get all properties
        local all_props = RAPI.getAllProperties()
        print("\nAll properties:")
        for name, value in pairs(all_props) do
            print(string.format("  %s = %s", name, tostring(value)))
        end
        
        -- Test conditional computation
        RAPI.defineProperty("condition", true)
        
        RAPI.defineComputation("conditional_result",
            [[
                if condition then
                    return "condition_met"
                else
                    return "condition_not_met"
                end
            ]],
            {"condition"}
        )
        
        local cond_result = RAPI.executeComputation("conditional_result")
        print(string.format("\nConditional result: %s", cond_result))
        
        return {
            chain_result = result,
            conditional_result = cond_result
        }
        "#
    )?;
    
    println!("\n=== Advanced Features Result ===");
    if let DSLValue::Map(map) = advanced_result {
        for (key, value) in map {
            println!("{}: {:?}", key, value);
        }
    }
    
    println!("\n=== RAPI Lua Extension Demo Complete ===");
    println!("All RAPI functions are available and working correctly!");
    
    Ok(())
}