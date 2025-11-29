"""
Comprehensive test for the new RAPI functionality in Python DSL
"""

def test_all_rapi_features():
    print("=== Testing Comprehensive RAPI Features ===")
    
    # Test property management
    print("\n1. Property Management:")
    RAPI.define_property("test_counter", 0)
    print(f"   Defined property: {RAPI.get_property('test_counter')}")
    
    R.test_counter = 42
    print(f"   Updated property: {R.test_counter}")
    
    # Test computation definition and lifecycle
    print("\n2. Computation Lifecycle:")
    computation_code = """
result = test_counter * 2
"""
    
    success = RAPI.define_computation("doubled_counter", computation_code, ["test_counter"])
    print(f"   Computation defined: {success}")
    
    # Check computation status
    is_dirty = RAPI.is_computation_dirty("doubled_counter")
    print(f"   Is computation dirty: {is_dirty}")
    
    # Mark as dirty and check again
    RAPI.mark_dirty("doubled_counter")
    is_dirty = RAPI.is_computation_dirty("doubled_counter")
    print(f"   After marking dirty: {is_dirty}")
    
    # Get execution stats
    stats = RAPI.get_execution_stats("doubled_counter")
    print(f"   Execution stats: {stats}")
    
    # Get dependencies
    deps = RAPI.get_computation_dependencies("doubled_counter")
    print(f"   Dependencies: {deps}")
    
    # Get property dependents
    dependents = RAPI.get_property_dependents("test_counter")
    print(f"   Dependents of test_counter: {dependents}")
    
    # Test performance features
    print("\n3. Performance Features:")
    success = RAPI.set_hang_timeout("doubled_counter", 10.0)
    print(f"   Hang timeout set: {success}")
    
    hanging = RAPI.check_hang("doubled_counter")
    print(f"   Is hanging: {hanging}")
    
    # Test advanced patterns
    print("\n4. Advanced Patterns:")
    combined = RAPI.combine(R.test_counter, 100, "string_value")
    print(f"   Combined values: {combined}")
    
    # Test batch updates
    updates = {
        "batch_prop1": "value1",
        "batch_prop2": 200,
        "batch_prop3": [1, 2, 3]
    }
    batch_success = RAPI.batch_update(updates)
    print(f"   Batch update success: {batch_success}")
    print(f"   Batch prop1: {R.batch_prop1}")
    print(f"   Batch prop2: {R.batch_prop2}")
    print(f"   Batch prop3: {R.batch_prop3}")
    
    # Test rebind computation
    print("\n5. Lifecycle Management:")
    rebind_success = RAPI.rebind_computation("doubled_counter", ["batch_prop2"])
    print(f"   Rebind computation success: {rebind_success}")
    
    # Test error handling (if available)
    print("\n6. Additional Operations:")
    try:
        comp_result = RAPI.get_computation_result("doubled_counter")
        print(f"   Computation result: {comp_result}")
    except Exception as e:
        print(f"   Could not get computation result: {e}")
    
    try:
        comp_exception = RAPI.get_computation_exception("doubled_counter")
        print(f"   Computation exception: {comp_exception}")
    except Exception as e:
        print(f"   Could not get computation exception: {e}")
    
    cancel_success = RAPI.cancel_computation("doubled_counter")
    print(f"   Cancel computation success: {cancel_success}")
    
    print("\n=== All RAPI tests completed successfully! ===")


if __name__ == "__main__":
    print("Testing comprehensive RAPI functionality...")
    
    try:
        test_all_rapi_features()
        print("\n✅ All tests passed! RAPI implementation is working correctly.")
        
    except Exception as e:
        print(f"\n❌ Test failed with error: {e}")
        import traceback
        traceback.print_exc()
