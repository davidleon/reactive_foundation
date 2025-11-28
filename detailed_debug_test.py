"""
Detailed debugging script to identify specific issues with rustpython vs standard python
"""

def test_detailed_issues():
    """Test specific features that might differ between environments"""
    print("=== DETAILED DEBUGGING TESTS ===\n")
    
    # Test 1: Check available modules
    print("1. Available built-in modules:")
    import sys
    print(f"   Python version: {getattr(sys, 'version', 'Unknown')}")
    print(f"   Implementation: {getattr(sys, 'implementation', 'Unknown')}")
    
    # Test 2: String formatting variations
    print("\n2. String formatting tests:")
    try:
        name = "test"
        # f-strings
        result = f"Hello, {name}!"
        print(f"   f-string: {result}")
    except Exception as e:
        print(f"   f-string error: {e}")
    
    try:
        # .format method
        result = "Hello, {}!".format(name)
        print(f"   .format: {result}")
    except Exception as e:
        print(f"   .format error: {e}")
    
    try:
        # % formatting
        result = "Hello, %s!" % name
        print(f"   % formatting: {result}")
    except Exception as e:
        print(f"   % formatting error: {e}")
    
    # Test 3: Function definition and calling patterns
    print("\n3. Function definition tests:")
    try:
        def simple_func():
            return "simple"
        result = simple_func()
        print(f"   Simple function: {result}")
    except Exception as e:
        print(f"   Simple function error: {e}")
    
    try:
        # Lambda
        f = lambda: "lambda"
        result = f()
        print(f"   Lambda function: {result}")
    except Exception as e:
        print(f"   Lambda function error: {e}")
    
    # Test 4: Class features
    print("\n4. Class features tests:")
    try:
        class TestClass:
            def __init__(self, value):
                self.value = value
            
            def get_value(self):
                return self.value
            
            def __str__(self):
                return f"TestClass({self.value})"
        
        obj = TestClass(42)
        print(f"   Basic class: {obj}")
        print(f"   Method call: {obj.get_value()}")
    except Exception as e:
        print(f"   Class features error: {e}")
    
    # Test 5: Import availability
    print("\n5. Import availability tests:")
    test_modules = ['sys', 'time', 'json', 'math', 'collections', 'uuid', 'random']
    for mod in test_modules:
        try:
            exec(f"import {mod}")
            print(f"   {mod}: Available")
        except ImportError:
            print(f"   {mod}: Not available")
        except Exception as e:
            print(f"   {mod}: Error - {e}")
    
    # Test 6: Data structure operations
    print("\n6. Data structure operations:")
    try:
        # List comprehensions
        result = [x*2 for x in range(5)]
        print(f"   List comprehension: {result}")
    except Exception as e:
        print(f"   List comprehension error: {e}")
    
    try:
        # Dict comprehensions
        result = {x: x*2 for x in range(3)}
        print(f"   Dict comprehension: {result}")
    except Exception as e:
        print(f"   Dict comprehension error: {e}")
    
    try:
        # Set operations
        result = {1, 2, 3} | {3, 4, 5}
        print(f"   Set union: {result}")
    except Exception as e:
        print(f"   Set union error: {e}")
    
    # Test 7: Exception features
    print("\n7. Exception handling features:")
    try:
        try:
            raise ValueError("test error")
        except ValueError as e:
            print(f"   Basic exception: {e}")
            # Test exception attributes
            print(f"   Exception args: {e.args}")
    except Exception as e:
        print(f"   Exception handling error: {e}")
    
    # Test 8: Generator and iterator features
    print("\n8. Generator features:")
    try:
        def simple_gen():
            yield 1
            yield 2
            yield 3
        
        result = list(simple_gen())
        print(f"   Generator: {result}")
    except Exception as e:
        print(f"   Generator error: {e}")
    
    # Test 9: Numeric operations
    print("\n9. Numeric operations:")
    try:
        import math
        result = math.sqrt(16)
        print(f"   Math operation: {result}")
    except ImportError:
        print(f"   Math module not available")
    except Exception as e:
        print(f"   Math operation error: {e}")
    
    try:
        result = pow(2, 3)
        print(f"   Power operation: {result}")
    except Exception as e:
        print(f"   Power operation error: {e}")
    
    print("\n=== DETAILED DEBUGGING COMPLETE ===")

if __name__ == "__main__":
    try:
        test_detailed_issues()
    except Exception as e:
        print(f"Main test failed: {e}")
        import traceback
        traceback.print_exc()
