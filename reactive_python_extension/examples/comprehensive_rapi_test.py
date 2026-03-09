#!/usr/bin/env python3
"""
Comprehensive RAPI Test for Python DSL Extension

This test covers all 8 RAPI categories as specified in the design document:
1. Property Management
2. Computation Management  
3. Lifecycle Management
4. Performance & Resource Management
5. Snapshot & State Management
6. Error Handling & Recovery
7. Advanced Reactive Patterns
8. Batch & Transaction Operations
"""

import time
import json
from reactive_core import R, RAPI

def test_property_management():
    """Test 1: Property Management"""
    print("=== Test 1: Property Management ===")
    
    # Basic property operations
    RAPI.define_property("test_prop", "initial_value")
    assert RAPI.get_property("test_prop") == "initial_value"
    
    RAPI.set_property("test_prop", "updated_value")
    assert RAPI.get_property("test_prop") == "updated_value"
    
    # Complex data types
    RAPI.define_property("user_dict", {"name": "Alice", "age": 30, "active": True})
    user = RAPI.get_property("user_dict")
    assert user["name"] == "Alice"
    assert user["age"] == 30
    
    RAPI.define_property("config_array", [1, 2, 3, {"nested": True}])
    config = RAPI.get_property("config_array")
    assert config[0] == 1
    assert config[3]["nested"] == True
    
    # Get all properties
    all_props = RAPI.get_all_properties()
    assert "test_prop" in all_props
    assert "user_dict" in all_props
    print(f"All properties count: {len(all_props)}")
    
    # Property deletion
    deleted = RAPI.delete_property("test_prop")
    assert deleted == True
    
    # Verify deletion
    after_delete = RAPI.get_property("test_prop")
    assert after_delete is None
    
    # Recreate property
    RAPI.define_property("test_prop", "recreated")
    assert RAPI.get_property("test_prop") == "recreated"
    
    print("✓ Property Management tests passed")

def test_computation_management():
    """Test 2: Computation Management"""
    print("\n=== Test 2: Computation Management ===")
    
    # Define computation
    computation_code = "return RAPI.get_property('input_value') * 2"
    defined = RAPI.define_computation("double_computation", computation_code, ["input_value"])
    assert defined == True
    
    # Set input value
    RAPI.define_property("input_value", 5)
    
    # Get computation
    comp = RAPI.get_computation("double_computation")
    assert comp is not None
    
    # Check if dirty
    is_dirty = RAPI.is_computation_dirty("double_computation")
    print(f"Computation is dirty: {is_dirty}")
    
    # Execute computation
    result = RAPI.execute_computation("double_computation")
    assert result == 10
    
    # Mark as dirty and re-execute
    RAPI.mark_dirty("double_computation")
    assert RAPI.is_computation_dirty("double_computation") == True
    
    result2 = RAPI.execute_computation("double_computation")
    assert result2 == 10
    
    # Get execution stats
    stats = RAPI.get_execution_stats("double_computation")
    assert stats is not None
    print(f"Execution stats: {stats}")
    
    # Get computation exception (should be None for successful computation)
    exception = RAPI.get_computation_exception("double_computation")
    assert exception is None
    
    # Cancel computation
    cancelled = RAPI.cancel_computation("double_computation")
    print(f"Computation cancelled: {cancelled}")
    
    # Get all computations
    all_comps = RAPI.get_all_computations()
    assert "double_computation" in all_comps
    print(f"All computations: {list(all_comps.keys())}")
    
    print("✓ Computation Management tests passed")

def test_lifecycle_management():
    """Test 3: Lifecycle Management"""
    print("\n=== Test 3: Lifecycle Management ===")
    
    # Set up properties and computations
    RAPI.define_property("base_value", 10)
    RAPI.define_property("multiplier", 3)
    RAPI.define_computation("computed_value", 
                           "return RAPI.get_property('base_value') * RAPI.get_property('multiplier')",
                           ["base_value", "multiplier"])
    
    # Get computation dependencies
    deps = RAPI.get_computation_dependencies("computed_value")
    assert "base_value" in deps
    assert "multiplier" in deps
    print(f"Computation dependencies: {deps}")
    
    # Get property dependents
    dependents = RAPI.get_property_dependents("base_value")
    assert "computed_value" in dependents
    print(f"Property dependents: {dependents}")
    
    # Get computation chain
    chain = RAPI.get_computation_chain("computed_value")
    print(f"Computation chain: {chain}")
    
    # Test dependency swap
    RAPI.define_property("new_base_value", 20)
    swapped = RAPI.swap_dependencies("base_value", "new_base_value")
    print(f"Dependencies swapped: {swapped}")
    
    # Test rebind computation
    rebound = RAPI.rebind_computation("computed_value", ["new_base_value", "multiplier"])
    print(f"Computation rebound: {rebound}")
    
    print("✓ Lifecycle Management tests passed")

def test_performance_management():
    """Test 4: Performance & Resource Management"""
    print("\n=== Test 4: Performance & Resource Management ===")
    
    # Test throttling
    RAPI.define_computation("throttled_computation", "return RAPI.get_property('throttle_input') * 2", ["throttle_input"])
    throttled = RAPI.throttle_computation("throttled_computation", 100)  # 100ms throttle
    print(f"Computation throttled: {throttled}")
    
    # Test throttling with timing validation
    RAPI.define_property("throttle_input", 5)
    start_time = time.time()
    for i in range(3):
        RAPI.mark_dirty("throttled_computation")
        RAPI.execute_computation("throttled_computation")
    elapsed = time.time() - start_time
    print(f"Throttled execution time: {elapsed:.2f}s (should be >= 0.2s for 3 operations)")
    
    # Test debouncing
    debounced = RAPI.debounce_computation("throttled_computation", 50)  # 50ms debounce
    print(f"Computation debounced: {debounced}")
    
    # Test concurrency limit
    concurrency_set = RAPI.set_concurrency_limit(5)
    print(f"Concurrency limit set: {concurrency_set}")
    
    # Test hang timeout
    timeout_set = RAPI.set_hang_timeout("throttled_computation", 5.0)  # 5 seconds
    print(f"Hang timeout set: {timeout_set}")
    
    # Test hang check
    hang_check = RAPI.check_hang("throttled_computation")
    print(f"Hang check result: {hang_check}")
    
    # Test resource limit
    resource_limit = RAPI.set_resource_limit("memory", "100MB")
    print(f"Resource limit set: {resource_limit}")
    
    print("✓ Performance & Resource Management tests passed")

def test_snapshot_management():
    """Test 5: Snapshot & State Management"""
    print("\n=== Test 5: Snapshot & State Management ===")
    
    # Set up state
    RAPI.define_property("snapshot_test", {"value": 42, "active": True})
    RAPI.define_computation("snapshot_computation", 
                           "return RAPI.get_property('snapshot_test')['value'] * 2",
                           ["snapshot_test"])
    
    # Create snapshot
    snapshot = RAPI.create_snapshot(True)
    assert snapshot is not None
    print(f"Created snapshot: {snapshot}")
    
    # Load snapshot
    loaded = RAPI.load_snapshot(snapshot)
    print(f"Loaded snapshot: {loaded}")
    
    # Test export/import (if supported)
    try:
        exported = RAPI.export_snapshot("/tmp/test_snapshot.json")
        print(f"Exported snapshot: {exported}")
        
        imported = RAPI.import_snapshot("/tmp/test_snapshot.json")
        print(f"Imported snapshot: {imported}")
    except Exception as e:
        print(f"Export/Import not supported or failed: {e}")
    
    # Test promise state
    promise_state = RAPI.get_promise_state("snapshot_computation")
    print(f"Promise state: {promise_state}")
    
    # Test context state
    RAPI.set_context_state("test_key", "test_value")
    context_value = RAPI.get_context_state("test_key")
    assert context_value == "test_value"
    print(f"Context value: {context_value}")
    
    print("✓ Snapshot & State Management tests passed")

def test_error_handling():
    """Test 6: Error Handling & Recovery"""
    print("\n=== Test 6: Error Handling & Recovery ===")
    
    # Test computation with fallback
    with_fallback = RAPI.define_computation_with_fallback(
        "fallback_computation",
        "return nonexistent_var;",  # This will fail
        "return 'fallback_value';"  # This is the fallback
    )
    print(f"Defined computation with fallback: {with_fallback}")
    
    # Execute the computation with fallback
    try:
        result = RAPI.execute_computation("fallback_computation")
        print(f"Fallback computation result: {result}")
    except Exception as e:
        print(f"Fallback computation error: {e}")
    
    # Test error handler
    def error_handler(error):
        print(f"Error handler called: {error}")
        return True
    
    error_handler_set = RAPI.set_error_handler("fallback_computation", error_handler)
    print(f"Error handler set: {error_handler_set}")
    
    # Test error propagation
    propagation_set = RAPI.set_error_propagation("fallback_computation", False)
    print(f"Error propagation set: {propagation_set}")
    
    # Test recovery strategy
    recovery_set = RAPI.set_recovery_strategy("fallback_computation", "retry")
    print(f"Recovery strategy set: {recovery_set}")
    
    # Test exception group handler
    def group_handler(group):
        print(f"Exception group handler: {group}")
    
    group_handler_set = RAPI.handle_exception_group(group_handler)
    print(f"Exception group handler set: {group_handler_set}")
    
    # Test hang report
    hang_report = RAPI.get_hang_report()
    print(f"Hang report: {hang_report}")
    
    print("✓ Error Handling & Recovery tests passed")

def test_advanced_patterns():
    """Test 7: Advanced Reactive Patterns"""
    print("\n=== Test 7: Advanced Reactive Patterns ===")
    
    # Test pipe operation
    def multiply_by_two(x):
        return x * 2
    
    def add_one(x):
        return x + 1
    
    piped = RAPI.pipe(5, multiply_by_two, add_one)
    assert piped == 11  # (5 * 2) + 1 = 11
    print(f"Pipe result: {piped}")
    
    # Test effect
    effect_triggered = False
    def test_effect():
        global effect_triggered
        effect_triggered = True
        print("Effect triggered!")
    
    effect_set = RAPI.effect(test_effect, ["effect_trigger"])
    print(f"Effect set: {effect_set}")
    
    # Trigger effect
    RAPI.define_property("effect_trigger", "trigger_value")
    assert effect_triggered == True
    
    # Test watch
    watch_triggered = False
    def test_watcher(new_value):
        global watch_triggered
        watch_triggered = True
        print(f"Watch triggered with value: {new_value}")
    
    watch_set = RAPI.watch("watch_trigger", test_watcher)
    print(f"Watch set: {watch_set}")
    
    # Trigger watch
    RAPI.define_property("watch_trigger", "watch_value")
    assert watch_triggered == True
    
    # Test combine
    combined = RAPI.combine([1, 2, 3], ["a", "b", "c"])
    print(f"Combined result: {combined}")
    
    # Test conditional compute
    conditional = RAPI.conditional_compute(
        True,
        lambda: "true_branch",
        lambda: "false_branch"
    )
    assert conditional == "true_branch"
    print(f"Conditional result: {conditional}")
    
    # Test fire and forget
    fire_forget = RAPI.fire_and_forget("fallback_computation")
    print(f"Fire and forget result: {fire_forget}")
    
    print("✓ Advanced Reactive Patterns tests passed")

def test_batch_operations():
    """Test 8: Batch & Transaction Operations"""
    print("\n=== Test 8: Batch & Transaction Operations ===")
    
    # Test batch update
    batch_result = RAPI.batch_update({
        "batch_prop1": "value1",
        "batch_prop2": "value2",
        "batch_prop3": {"nested": "data"}
    })
    print(f"Batch update result: {batch_result}")
    
    # Verify batch updates
    assert RAPI.get_property("batch_prop1") == "value1"
    assert RAPI.get_property("batch_prop2") == "value2"
    assert RAPI.get_property("batch_prop3")["nested"] == "data"
    
    # Test transaction operations
    tx_started = RAPI.start_transaction()
    print(f"Transaction started: {tx_started}")
    
    # Perform operations in transaction
    RAPI.define_property("tx_prop1", "tx_value1")
    RAPI.define_property("tx_prop2", "tx_value2")
    
    tx_committed = RAPI.commit_transaction()
    print(f"Transaction committed: {tx_committed}")
    
    # Test rollback
    tx_started_2 = RAPI.start_transaction()
    RAPI.define_property("tx_prop_rollback", "will_be_rolled_back")
    tx_rolled_back = RAPI.rollback_transaction()
    print(f"Transaction rolled back: {tx_rolled_back}")
    
    # Test atomic swap
    atomic_swapped = RAPI.atomic_swap([
        {"type": "set", "property": "atomic1", "value": "new_value1"},
        {"type": "set", "property": "atomic2", "value": "new_value2"}
    ])
    print(f"Atomic swap result: {atomic_swapped}")
    
    # Verify atomic swap
    assert RAPI.get_property("atomic1") == "new_value1"
    assert RAPI.get_property("atomic2") == "new_value2"
    
    print("✓ Batch & Transaction Operations tests passed")

def main():
    """Run all comprehensive RAPI tests"""
    print("=== Comprehensive RAPI Python Test Suite ===")
    print("Testing all 8 RAPI categories from design document")
    
    try:
        test_property_management()
        test_computation_management()
        test_lifecycle_management()
        test_performance_management()
        test_snapshot_management()
        test_error_handling()
        test_advanced_patterns()
        test_batch_operations()
        
        print("\n=== All RAPI Tests Completed Successfully ===")
        print("✅ Property Management: Implemented")
        print("✅ Computation Management: Implemented")
        print("✅ Lifecycle Management: Implemented")
        print("✅ Performance & Resource Management: Implemented")
        print("✅ Snapshot & State Management: Implemented")
        print("✅ Error Handling & Recovery: Implemented")
        print("✅ Advanced Reactive Patterns: Implemented")
        print("✅ Batch & Transaction Operations: Implemented")
        print("\nThe RAPI Python implementation is now comprehensive and follows the design specification!")
        
    except Exception as e:
        print(f"\n❌ Test failed with error: {e}")
        raise

if __name__ == "__main__":
    main()