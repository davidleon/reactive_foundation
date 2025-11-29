"""
Test script for the new RAPI functionality in Python DSL
"""

def test_basic_property_operations():
    print("=== Testing Basic Property Operations ===")
    
    # Test property definition and access
    RAPI.define_property("test_prop", 42)
    value = R.get_property("test_prop")
    print(f"Defined property 'test_prop' with value: {value}")
    
    # Test property setting
    R.test_prop = 100
    print(f"Updated property 'test_prop' to: {R.test_prop}")


def test_computation_lifecycle():
    print("\n=== Testing Computation Lifecycle ===")
    
    # Define a simple computation
    computation_code = """
x = test_prop * 2
result = x + 10
"""
    
    success = RAPI.define_computation("test_computation", computation_code, ["test_prop"])
    print(f"Computation defined successfully: {success}")
    
    # Mark as dirty and check status
    RAPI.mark_dirty("test_computation")
    is_dirty = RAPI.is_computation_dirty("test_computation")
    print(f"Computation marked as dirty: {is_dirty}")
    
    # Get execution stats
    stats = RAPI.get_execution_stats("test_computation")
    print(f"Execution stats: {stats}")
    
    # Get dependencies
    deps = RAPI.get_computation_dependencies("test_computation")
    print(f"Computation dependencies: {deps}")


def test_performance_features():
    print("\n=== Testing Performance Features ===")
    
    # Set hang timeout
    success = RAPI.set_hang_timeout("test_computation", 30.0)
    print(f"Hang timeout set: {success}")
    
    # Check hang status
    hanging = RAPI.check_hang("test_computation")
    print(f"Computation hanging: {hanging}")
    
    # Throttle computation
    throttled = RAPI.throttle_computation("test_computation", 100.0)
    print(f"Computation throttled: {throttled}")


def test_advanced_patterns():
    print("\n=== Testing Advanced Patterns ===")
    
    # Test combining values
    combined = RAPI.combine(R.test_prop, 200, "test_string")
    print(f"Combined values: {combined}")
    
    # Test batch updates
    updates = {
        "batch_prop1": "value1",
        "batch_prop2": 123,
        "batch_prop3": [1, 2, 3]
    }
    success = RAPI.batch_update(updates)
    print(f"Batch update successful: {success}")


def test_lifecycle_management():
    print("\n=== Testing Lifecycle Management ===")
    
    # Get property dependents
    dependents = RAPI.get_property_dependents("test_prop")
    print(f"Dependents of 'test_prop': {dependents}")
    
    # Rebind computation with new dependencies
    rebinding_success = RAPI.rebind_computation("test_computation", ["batch_prop1", "batch_prop2"])
    print(f"Computation rebound successfully: {rebinding_success}")


if __name__ == "__main__":
    print("Testing RAPI functionality...")
    
    try:
        test_basic_property_operations()
        test_computation_lifecycle()
        test_performance_features()
        test_advanced_patterns()
        test_lifecycle_management()
        
        print("\n=== All tests completed successfully! ===")
        
    except Exception as e:
        print(f"Test failed with error: {e}")
        import traceback
        traceback.print_exc()
