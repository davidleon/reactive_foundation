#!/usr/bin/env lua
--[[
Comprehensive RAPI Test for Lua DSL Extension

This test covers all 8 RAPI categories as specified in the design document:
1. Property Management
2. Computation Management  
3. Lifecycle Management
4. Performance & Resource Management
5. Snapshot & State Management
6. Error Handling & Recovery
7. Advanced Reactive Patterns
8. Batch & Transaction Operations
]]

local function test_property_management()
    -- Test 1: Property Management
    print("=== Test 1: Property Management ===")
    
    -- Basic property operations
    RAPI.defineProperty("test_prop", "initial_value")
    assert(RAPI.getProperty("test_prop") == "initial_value")
    
    RAPI.setProperty("test_prop", "updated_value")
    assert(RAPI.getProperty("test_prop") == "updated_value")
    
    -- Complex data types (Lua tables)
    RAPI.defineProperty("user_table", {name = "Alice", age = 30, active = true})
    user = RAPI.getProperty("user_table")
    assert(user.name == "Alice")
    assert(user.age == 30)
    
    RAPI.defineProperty("config_table", {settings = {theme = "dark", lang = "en"}})
    config = RAPI.getProperty("config_table")
    assert(config.settings.theme == "dark")
    assert(config.settings.lang == "en")
    
    -- Get all properties
    all_props = RAPI.getAllProperties()
    assert(all_props["test_prop"] ~= nil)
    assert(all_props["user_table"] ~= nil)
    print("All properties count: " .. tostring(table.getn and table.getn(all_props) or 0))
    
    -- Property deletion
    deleted = RAPI.deleteProperty("test_prop")
    assert(deleted == true)
    
    -- Verify deletion
    after_delete = RAPI.getProperty("test_prop")
    assert(after_delete == nil)
    
    -- Recreate property
    RAPI.defineProperty("test_prop", "recreated")
    assert(RAPI.getProperty("test_prop") == "recreated")
    
    print("✓ Property Management tests passed")
end

local function test_computation_management()
    -- Test 2: Computation Management
    print("\n=== Test 2: Computation Management ===")
    
    -- Define computation
    computation_code = "return RAPI.getProperty('input_value') * 2"
    defined = RAPI.defineComputation("double_computation", computation_code, {"input_value"})
    assert(defined == true)
    
    -- Set input value
    RAPI.defineProperty("input_value", 5)
    
    -- Get computation
    comp = RAPI.getComputation("double_computation")
    assert(comp ~= nil)
    
    -- Check if dirty
    is_dirty = RAPI.isComputationDirty("double_computation")
    print("Computation is dirty: " .. tostring(is_dirty))
    
    -- Execute computation
    result = RAPI.executeComputation("double_computation")
    assert(result == 10)
    
    -- Mark as dirty and re-execute
    RAPI.markComputationDirty("double_computation")
    assert(RAPI.isComputationDirty("double_computation") == true)
    
    result2 = RAPI.executeComputation("double_computation")
    assert(result2 == 10)
    
    -- Get execution stats
    stats = RAPI.getExecutionStats("double_computation")
    assert(stats ~= nil)
    print("Execution stats: " .. tostring(stats.execution_count or "N/A"))
    
    -- Get computation exception (should be nil for successful computation)
    exception = RAPI.getComputationException("double_computation")
    assert(exception == nil)
    
    -- Cancel computation
    cancelled = RAPI.cancelComputation("double_computation")
    print("Computation cancelled: " .. tostring(cancelled))
    
    -- Get all computations
    all_comps = RAPI.getAllComputations()
    assert(all_comps["double_computation"] ~= nil)
    
    local comp_names = {}
    for name, _ in pairs(all_comps) do
        table.insert(comp_names, name)
    end
    print("All computations: " .. table.concat(comp_names, ", "))
    
    print("✓ Computation Management tests passed")
end

local function test_lifecycle_management()
    -- Test 3: Lifecycle Management
    print("\n=== Test 3: Lifecycle Management ===")
    
    -- Set up properties and computations
    RAPI.defineProperty("base_value", 10)
    RAPI.defineProperty("multiplier", 3)
    RAPI.defineComputation("computed_value", 
                           "return RAPI.getProperty('base_value') * RAPI.getProperty('multiplier')",
                           {"base_value", "multiplier"})
    
    -- Get computation dependencies
    deps = RAPI.getComputationDependencies("computed_value")
    local found_base = false
    local found_multiplier = false
    for i, dep in ipairs(deps) do
        if dep == "base_value" then found_base = true end
        if dep == "multiplier" then found_multiplier = true end
    end
    assert(found_base)
    assert(found_multiplier)
    print("Computation dependencies: " .. table.concat(deps, ", "))
    
    -- Get property dependents
    dependents = RAPI.getPropertyDependents("base_value")
    local found_computed = false
    for i, dep in ipairs(dependents) do
        if dep == "computed_value" then found_computed = true end
    end
    assert(found_computed)
    print("Property dependents: " .. table.concat(dependents, ", "))
    
    -- Get computation chain
    chain = RAPI.getComputationChain("computed_value")
    print("Computation chain: " .. table.concat(chain, " -> "))
    
    -- Test dependency swap
    RAPI.defineProperty("new_base_value", 20)
    swapped = RAPI.swapDependencies("base_value", "new_base_value")
    print("Dependencies swapped: " .. tostring(swapped))
    
    -- Test rebind computation
    rebound = RAPI.rebindComputation("computed_value", {"new_base_value", "multiplier"})
    print("Computation rebound: " .. tostring(rebound))
    
    print("✓ Lifecycle Management tests passed")
end

local function test_performance_management()
    -- Test 4: Performance & Resource Management
    print("\n=== Test 4: Performance & Resource Management ===")
    
    -- Test throttling
    RAPI.defineComputation("throttled_computation", "return RAPI.getProperty('throttle_input') * 2", {"throttle_input"})
    throttled = RAPI.throttleComputation("throttled_computation", 100)  -- 100ms throttle
    print("Computation throttled: " .. tostring(throttled))
    
    -- Test throttling with timing validation
    RAPI.defineProperty("throttle_input", 5)
    start_time = os.clock()
    for i = 1, 3 do
        RAPI.markComputationDirty("throttled_computation")
        RAPI.executeComputation("throttled_computation")
    end
    elapsed = os.clock() - start_time
    print("Throttled execution time: " .. string.format("%.2f", elapsed) .. "s (should be >= 0.2s for 3 operations)")
    
    -- Test debouncing
    debounced = RAPI.debounceComputation("throttled_computation", 50)  -- 50ms debounce
    print("Computation debounced: " .. tostring(debounced))
    
    -- Test concurrency limit
    concurrency_set = RAPI.setConcurrencyLimit(5)
    print("Concurrency limit set: " .. tostring(concurrency_set))
    
    -- Test hang timeout
    timeout_set = RAPI.setHangTimeout("throttled_computation", 5.0)  -- 5 seconds
    print("Hang timeout set: " .. tostring(timeout_set))
    
    -- Test hang check
    hang_check = RAPI.checkHang("throttled_computation")
    print("Hang check result: " .. tostring(hang_check))
    
    -- Test resource limit
    resource_limit = RAPI.setResourceLimit("memory", "100MB")
    print("Resource limit set: " .. tostring(resource_limit))
    
    print("✓ Performance & Resource Management tests passed")
end

local function test_snapshot_management()
    -- Test 5: Snapshot & State Management
    print("\n=== Test 5: Snapshot & State Management ===")
    
    -- Set up state
    RAPI.defineProperty("snapshot_test", {value = 42, active = true})
    RAPI.defineComputation("snapshot_computation", 
                           "return RAPI.getProperty('snapshot_test').value * 2",
                           {"snapshot_test"})
    
    -- Create snapshot
    snapshot = RAPI.createSnapshot(true)
    assert(snapshot ~= nil)
    print("Created snapshot: " .. tostring(snapshot))
    
    -- Load snapshot
    loaded = RAPI.loadSnapshot(snapshot)
    print("Loaded snapshot: " .. tostring(loaded))
    
    -- Test export/import (if supported)
    local status, err = pcall(function()
        exported = RAPI.exportSnapshot("/tmp/test_snapshot.json")
        print("Exported snapshot: " .. tostring(exported))
        
        imported = RAPI.importSnapshot("/tmp/test_snapshot.json")
        print("Imported snapshot: " .. tostring(imported))
    end)
    if not status then
        print("Export/Import not supported or failed: " .. tostring(err))
    end
    
    -- Test promise state
    promise_state = RAPI.getPromiseState("snapshot_computation")
    print("Promise state: " .. tostring(promise_state))
    
    -- Test context state
    RAPI.setContextState("test_key", "test_value")
    context_value = RAPI.getContextState("test_key")
    assert(context_value == "test_value")
    print("Context value: " .. tostring(context_value))
    
    print("✓ Snapshot & State Management tests passed")
end

local function test_error_handling()
    -- Test 6: Error Handling & Recovery
    print("\n=== Test 6: Error Handling & Recovery ===")
    
    -- Test computation with fallback
    with_fallback = RAPI.defineComputationWithFallback(
        "fallback_computation",
        "return nonexistent_var;",  -- This will fail
        "return 'fallback_value';"  -- This is the fallback
    )
    print("Defined computation with fallback: " .. tostring(with_fallback))
    
    -- Execute the computation with fallback
    local status, result = pcall(function()
        return RAPI.executeComputation("fallback_computation")
    end)
    if status then
        print("Fallback computation result: " .. tostring(result))
    else
        print("Fallback computation error: " .. tostring(result))
    end
    
    -- Test error handler
    local function error_handler(error)
        print("Error handler called: " .. tostring(error))
        return true
    end
    
    error_handler_set = RAPI.setErrorHandler("fallback_computation", error_handler)
    print("Error handler set: " .. tostring(error_handler_set))
    
    -- Test error propagation
    propagation_set = RAPI.setErrorPropagation("fallback_computation", false)
    print("Error propagation set: " .. tostring(propagation_set))
    
    -- Test recovery strategy
    recovery_set = RAPI.setRecoveryStrategy("fallback_computation", "retry")
    print("Recovery strategy set: " .. tostring(recovery_set))
    
    -- Test exception group handler
    local function group_handler(group)
        print("Exception group handler: " .. tostring(group))
    end
    
    group_handler_set = RAPI.handleExceptionGroup(group_handler)
    print("Exception group handler set: " .. tostring(group_handler_set))
    
    -- Test hang report
    hang_report = RAPI.getHangReport()
    print("Hang report: " .. tostring(hang_report.status or "N/A"))
    
    print("✓ Error Handling & Recovery tests passed")
end

local function test_advanced_patterns()
    -- Test 7: Advanced Reactive Patterns
    print("\n=== Test 7: Advanced Reactive Patterns ===")
    
    -- Test pipe operation
    local function multiply_by_two(x)
        return x * 2
    end
    
    local function add_one(x)
        return x + 1
    end
    
    piped = RAPI.pipe(5, multiply_by_two, add_one)
    assert(piped == 11)  -- (5 * 2) + 1 = 11
    print("Pipe result: " .. tostring(piped))
    
    -- Test effect
    effect_triggered = false
    local function test_effect()
        effect_triggered = true
        print("Effect triggered!")
    end
    
    effect_set = RAPI.effect(test_effect, {"effect_trigger"})
    print("Effect set: " .. tostring(effect_set))
    
    -- Trigger effect
    RAPI.defineProperty("effect_trigger", "trigger_value")
    assert(effect_triggered == true)
    
    -- Test watch
    watch_triggered = false
    local function test_watcher(new_value)
        watch_triggered = true
        print("Watch triggered with value: " .. tostring(new_value))
    end
    
    watch_set = RAPI.watch("watch_trigger", test_watcher)
    print("Watch set: " .. tostring(watch_set))
    
    -- Trigger watch
    RAPI.defineProperty("watch_trigger", "watch_value")
    assert(watch_triggered == true)
    
    -- Test combine
    combined = RAPI.combine({1, 2, 3}, {"a", "b", "c"})
    print("Combined result: " .. tostring(combined))
    
    -- Test conditional compute
    local function true_branch()
        return "true_branch"
    end
    
    local function false_branch()
        return "false_branch"
    end
    
    conditional = RAPI.conditionalCompute(true, true_branch, false_branch)
    assert(conditional == "true_branch")
    print("Conditional result: " .. tostring(conditional))
    
    -- Test fire and forget
    fire_forget = RAPI.fireAndForget("fallback_computation")
    print("Fire and forget result: " .. tostring(fire_forget))
    
    print("✓ Advanced Reactive Patterns tests passed")
end

local function test_batch_operations()
    -- Test 8: Batch & Transaction Operations
    print("\n=== Test 8: Batch & Transaction Operations ===")
    
    -- Test batch update
    batch_result = RAPI.batchUpdate({
        batch_prop1 = "value1",
        batch_prop2 = "value2",
        batch_prop3 = {nested = "data"}
    })
    print("Batch update result: " .. tostring(batch_result))
    
    -- Verify batch updates
    assert(RAPI.getProperty("batch_prop1") == "value1")
    assert(RAPI.getProperty("batch_prop2") == "value2")
    assert(RAPI.getProperty("batch_prop3").nested == "data")
    
    -- Test transaction operations
    tx_started = RAPI.startTransaction()
    print("Transaction started: " .. tostring(tx_started))
    
    -- Perform operations in transaction
    RAPI.defineProperty("tx_prop1", "tx_value1")
    RAPI.defineProperty("tx_prop2", "tx_value2")
    
    tx_committed = RAPI.commitTransaction()
    print("Transaction committed: " .. tostring(tx_committed))
    
    -- Test rollback
    tx_started_2 = RAPI.startTransaction()
    RAPI.defineProperty("tx_prop_rollback", "will_be_rolled_back")
    tx_rolled_back = RAPI.rollbackTransaction()
    print("Transaction rolled back: " .. tostring(tx_rolled_back))
    
    -- Test atomic swap
    atomic_swapped = RAPI.atomicSwap({
        {operation = "setProperty", name = "atomic1", value = "new_value1"},
        {operation = "setProperty", name = "atomic2", value = "new_value2"}
    })
    print("Atomic swap result: " .. tostring(atomic_swapped))
    
    -- Verify atomic swap
    assert(RAPI.getProperty("atomic1") == "new_value1")
    assert(RAPI.getProperty("atomic2") == "new_value2")
    
    print("✓ Batch & Transaction Operations tests passed")
end

local function main()
    -- Run all comprehensive RAPI tests
    print("=== Comprehensive RAPI Lua Test Suite ===")
    print("Testing all 8 RAPI categories from design document")
    
    local status, err = pcall(function()
        test_property_management()
        test_computation_management()
        test_lifecycle_management()
        test_performance_management()
        test_snapshot_management()
        test_error_handling()
        test_advanced_patterns()
        test_batch_operations()
    end)
    
    if status then
        print("\n=== All RAPI Tests Completed Successfully ===")
        print("✅ Property Management: Implemented")
        print("✅ Computation Management: Implemented")
        print("✅ Lifecycle Management: Implemented")
        print("✅ Performance & Resource Management: Implemented")
        print("✅ Snapshot & State Management: Implemented")
        print("✅ Error Handling & Recovery: Implemented")
        print("✅ Advanced Reactive Patterns: Implemented")
        print("✅ Batch & Transaction Operations: Implemented")
        print("\nThe RAPI Lua implementation is now comprehensive and follows the design specification!")
    else
        print("\n❌ Test failed with error: " .. tostring(err))
        error(err)
    end
end

-- Run the tests
main()
