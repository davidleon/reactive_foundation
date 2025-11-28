"""
Debugging script to identify differences between standard Python and rustpython environments.
This script tests features that might cause failures in the Rust Python DSL environment.
"""

def test_basic_imports():
    """Test basic imports that might not be available in rustpython"""
    print("Testing basic imports...")
    try:
        import sys
        print(f"sys module available: {sys.version if hasattr(sys, 'version') else 'version not available'}")
    except Exception as e:
        print(f"Error importing sys: {e}")
        
    try:
        import builtins
        print(f"builtins module available")
    except Exception as e:
        print(f"Error importing builtins: {e}")

def test_string_operations():
    """Test string operations that might behave differently"""
    print("\nTesting string operations...")
    try:
        # Test string formatting
        name = "test"
        result = f"Hello, {name}!"
        print(f"f-string result: {result}")
        
        # Test format method
        result2 = "Hello, {}!".format(name)
        print(f"format method result: {result2}")
        
        # Test string methods
        text = "  Hello World  "
        print(f"strip: '{text.strip()}'")
        print(f"upper: '{text.upper()}'")
        print(f"split: {text.split()}")
    except Exception as e:
        print(f"Error in string operations: {e}")

def test_uuid_import():
    """Test uuid import which might not be available"""
    print("\nTesting uuid import...")
    try:
        import uuid
        print(f"UUID module available: {uuid.uuid4()}")
    except ImportError as e:
        print(f"UUID import error: {e}")
    except Exception as e:
        print(f"Other error with uuid: {e}")

def test_advanced_string_formatting():
    """Test advanced string formatting that might fail"""
    print("\nTesting advanced string formatting...")
    try:
        # Test complex string formatting
        data = {"name": "Alice", "age": 30}
        formatted = "Name: {name}, Age: {age}".format(**data)
        print(f"Complex format: {formatted}")
        
        # Test with format()
        formatted2 = "Name: {}, Age: {}".format(data["name"], data["age"])
        print(f"Format with args: {formatted2}")
    except Exception as e:
        print(f"Error in advanced string formatting: {e}")

def test_reactive_property_basic():
    """Test basic reactive property functionality"""
    print("\nTesting basic reactive property...")
    try:
        # Simple reactive property implementation
        class SimpleReactiveProperty:
            def __init__(self, value):
                self._value = value
            
            def get(self):
                return self._value
            
            def set(self, value):
                self._value = value
        
        prop = SimpleReactiveProperty(42)
        print(f"Initial value: {prop.get()}")
        prop.set(100)
        print(f"Updated value: {prop.get()}")
        assert prop.get() == 100
        print("Basic reactive property test passed!")
    except Exception as e:
        print(f"Error in basic reactive property: {e}")

def test_global_access():
    """Test accessing global variables"""
    print("\nTesting global access...")
    global_var = "test_global"
    try:
        # Define a function that accesses the variable
        def access_global():
            return global_var
        
        result = access_global()
        print(f"Global access result: {result}")
    except Exception as e:
        print(f"Error accessing global: {e}")

def test_lambda_functions():
    """Test lambda functions which might have issues"""
    print("\nTesting lambda functions...")
    try:
        add = lambda x, y: x + y
        result = add(5, 3)
        print(f"Lambda result: {result}")
        
        # Test lambda in a more complex scenario
        numbers = [1, 2, 3, 4, 5]
        doubled = list(map(lambda x: x * 2, numbers))
        print(f"Lambda map result: {doubled}")
    except Exception as e:
        print(f"Error with lambda functions: {e}")

def test_exception_handling():
    """Test exception handling patterns"""
    print("\nTesting exception handling...")
    try:
        try:
            raise ValueError("Test error")
        except ValueError as e:
            print(f"Caught ValueError: {e}")
        except Exception as e:
            print(f"Caught other exception: {e}")
        
        # Test finally clause
        try:
            x = 1 / 0
        except ZeroDivisionError:
            print("Caught division by zero")
        finally:
            print("Finally clause executed")
    except Exception as e:
        print(f"Error in exception handling: {e}")

def test_complex_data_structures():
    """Test complex data structures"""
    print("\nTesting complex data structures...")
    try:
        # Test nested dict
        nested_dict = {
            "level1": {
                "level2": {
                    "value": "deep_value"
                }
            }
        }
        print(f"Nested dict access: {nested_dict['level1']['level2']['value']}")
        
        # Test list of dicts
        list_of_dicts = [
            {"name": "Alice", "age": 30},
            {"name": "Bob", "age": 25}
        ]
        print(f"List of dicts: {list_of_dicts[0]['name']}")
        
        # Test complex list operations
        matrix = [[1, 2, 3], [4, 5, 6], [7, 8, 9]]
        print(f"Matrix access: {matrix[1][2]}")
    except Exception as e:
        print(f"Error with complex data structures: {e}")

def run_debugging_tests():
    print("Running Debugging Tests for Rust Python DSL Environment...\n")
    
    try:
        test_basic_imports()
        test_string_operations()
        test_uuid_import()
        test_advanced_string_formatting()
        test_reactive_property_basic()
        test_global_access()
        test_lambda_functions()
        test_exception_handling()
        test_complex_data_structures()
        
        print("\nAll debugging tests completed!")
        return True
    except Exception as e:
        print(f"\nDebugging test failed with error: {e}")
        import traceback
        traceback.print_exc()
        return False

if __name__ == "__main__":
    success = run_debugging_tests()
    if success:
        print("\nDebugging script executed successfully!")
    else:
        print("\nDebugging script failed!")
        import sys
        sys.exit(1)
