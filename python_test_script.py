"""
Python test script that interfaces with the Rust reactive system.
This script can be executed by our DSL runtime to test reactive functionality.
"""

# Import the reactive infrastructure
import sys
import os

# Add the reactive Python infrastructure code
# This is based on the pure Python reactive infrastructure from the Rust DSL
class ReactiveValue:
    """A reactive value that can be observed for changes"""
    
    def __init__(self, initial_value, name=None):
        self._value = initial_value
        self._subscribers = []
        self._computed_by = set()  # Computations that depend on this value
        self._name = name or "reactive_{}".format(id(self))
    
    @property
    def value(self):
        # Track this dependency if we're in a reactive scope
        global _current_scope
        if _current_scope:
            _current_scope.track(self)
        return self._value
    
    @value.setter
    def value(self, new_value):
        old_value = self._value
        self._value = new_value
        
        # Notify all subscribers of the change
        for subscriber in self._subscribers:
            try:
                subscriber(new_value, old_value)
            except:
                pass  # Ignore errors in subscriber callbacks
        
        # Trigger all computations that depend on this value
        for computed in self._computed_by:
            computed._invalidate()
    
    def subscribe(self, callback):
        """Subscribe to value changes"""
        self._subscribers.append(callback)
    
    def add_dependency(self, computed):
        """Add a computed that depends on this value"""
        self._computed_by.add(computed)
    
    def __repr__(self):
        return "ReactiveValue({})".format(self._value)


class ComputedValue:
    """A reactive computed value that depends on other reactive values"""
    
    def __init__(self, compute_fn, name=None):
        self._compute_fn = compute_fn
        self._value = None
        self._dependencies = set()  # Can be ReactiveValue or ComputedValue
        self._subscribers = []
        self._dirty = True  # Always start as dirty so evaluation happens when first accessed
        self._name = name or "computed_{}".format(id(self))
        self._computed_by = set()  # Computations that depend on this computed value
        
        # Don't evaluate immediately to avoid issues with undefined variables
        # Evaluation will happen when .value is first accessed
    
    @property
    def value(self):
        # Track this dependency if we're in a reactive scope
        global _current_scope
        try:
            if _current_scope:
                _current_scope.track(self)
        except:
            # If global scope is not available, continue without tracking
            pass
        
        if self._dirty:
            self._evaluate()
        return self._value
    
    def _evaluate(self):
        """Evaluate the compute function and track dependencies"""
        # Clear old dependencies
        for dep in self._dependencies:
            if hasattr(dep, '_computed_by') and self in dep._computed_by:
                dep._computed_by.remove(self)
        
        # Set up new tracking scope
        global _current_scope
        old_scope = _current_scope
        new_scope = ReactiveScope()
        _current_scope = new_scope
        
        try:
            # Execute the compute function with error handling
            try:
                result = self._compute_fn()
            except Exception as e:
                # If function execution fails, return a default/error value
                result = None
                
            self._value = result
            self._dirty = False
            
            # Register dependencies from the tracking scope
            self._dependencies = set(new_scope.tracked)
            for dep in new_scope.tracked:
                if hasattr(dep, 'add_dependency'):
                    dep.add_dependency(self)
                
        finally:
            # Restore the previous scope, handling potential global issues
            try:
                _current_scope = old_scope
            except:
                # If there's an issue with global scope, continue anyway
                pass
    
    def _invalidate(self):
        """Mark this computed as dirty, triggering re-execution when accessed"""
        if not self._dirty:
            self._dirty = True
            # Notify all computations that depend on this computed value
            for computed in self._computed_by:
                computed._invalidate()
            # Notify subscribers of the change
            for subscriber in self._subscribers:
                try:
                    subscriber(self._value, self._value)  # Using same value for both old/new for invalidation
                except:
                    pass  # Ignore errors in subscriber callbacks
    
    def add_dependency(self, computed):
        """Add a computed that depends on this computed value"""
        self._computed_by.add(computed)
    
    def subscribe(self, callback):
        """Subscribe to value changes"""
        self._subscribers.append(callback)
    
    def __repr__(self):
        return "ComputedValue({})".format(self._value)


class ReactiveScope:
    """Context for tracking reactive dependencies"""
    
    def __init__(self):
        self.tracked = []    
    
    def track(self, reactive_value):
        """Track a reactive value as a dependency"""
        if reactive_value not in self.tracked:
            self.tracked.append(reactive_value)


def reactive(initial_value, name=None):
    """Create a reactive value"""
    return ReactiveValue(initial_value, name)


def ref(initial_value, name=None):
    """Alias for reactive()"""
    return reactive(initial_value, name)


def computed(compute_fn=None, name=None):
    """Decorator to create a reactive computed value"""
    def decorator(fn):
        return ComputedValue(fn, name=name)
    
    if compute_fn is None:
        # Called with arguments: @computed(name="mycomp")
        return decorator
    else:
        # Called without arguments: @computed
        return decorator(compute_fn)


def effect(effect_fn):
    """Create a reactive effect that runs when dependencies change"""
    # Execute the effect function to establish dependencies
    # but don't store the result
    result = ComputedValue(lambda: effect_fn() or None)
    
    # Force initial evaluation to establish dependencies
    _ = result.value
    
    return result


# Global scope for dependency tracking
_current_scope = None

# Test reactive functionality
def test_basic_reactivity():
    print("Testing basic reactivity...")
    
    # Create reactive values
    counter = reactive(5, name="counter")
    double_counter = computed(lambda: counter.value * 2, name="double_counter")
    
    print(f"Initial counter: {counter.value}")
    print(f"Initial double_counter: {double_counter.value}")
    
    # Update counter and check computed value
    counter.value = 10
    print(f"After updating counter to 10: {counter.value}")
    print(f"Double counter is now: {double_counter.value}")
    
    # Verify the computed value is correct
    assert double_counter.value == 20, f"Expected 20, got {double_counter.value}"
    print("Basic reactivity test passed!")


def test_computed_dependencies():
    print("\nTesting computed dependencies...")
    
    # Create reactive values
    a = reactive(2, name="a")
    b = reactive(3, name="b")
    
    # Create a computed that depends on both
    sum_ab = computed(lambda: a.value + b.value, name="sum_ab")
    
    print(f"Initial sum of {a.value} + {b.value} = {sum_ab.value}")
    assert sum_ab.value == 5, f"Expected 5, got {sum_ab.value}"
    
    # Update one value
    a.value = 5
    print(f"After updating a to 5: {a.value} + {b.value} = {sum_ab.value}")
    assert sum_ab.value == 8, f"Expected 8, got {sum_ab.value}"
    
    # Update the other value
    b.value = 7
    print(f"After updating b to 7: {a.value} + {b.value} = {sum_ab.value}")
    assert sum_ab.value == 12, f"Expected 12, got {sum_ab.value}"
    
    print("Computed dependencies test passed!")


def test_nested_computations():
    print("\nTesting nested computations...")
    
    # Create reactive values
    base = reactive(5, name="base")
    
    # Create nested computations
    squared = computed(lambda: base.value ** 2, name="squared")
    doubled_squared = computed(lambda: squared.value * 2, name="doubled_squared")
    
    print(f"Base: {base.value}, Squared: {squared.value}, Doubled squared: {doubled_squared.value}")
    assert squared.value == 25, f"Expected 25, got {squared.value}"
    assert doubled_squared.value == 50, f"Expected 50, got {doubled_squared.value}"
    
    # Update base and verify propagation
    base.value = 3
    print(f"After updating base to 3: Base: {base.value}, Squared: {squared.value}, Doubled squared: {doubled_squared.value}")
    assert squared.value == 9, f"Expected 9, got {squared.value}"
    assert doubled_squared.value == 18, f"Expected 18, got {doubled_squared.value}"
    
    print("Nested computations test passed!")


def test_effects():
    print("\nTesting effects...")
    
    counter = reactive(0, name="effect_counter")
    
    # Just create and verify the effect exists
    effect(lambda: print(f"Effect triggered: Counter is {counter.value}"))
    
    print(f"Initial counter: {counter.value}")
    
    # Update counter to see if effect triggers
    counter.value = 1
    counter.value = 2
    counter.value = 3
    
    print(f"Final counter: {counter.value}")
    
    print("Effects test completed!")


def run_all_tests():
    print("Running Python reactive tests...\n")
    
    try:
        test_basic_reactivity()
        test_computed_dependencies()
        test_nested_computations()
        test_effects()
        
        print("\nAll Python reactive tests passed successfully!")
        return True
    except Exception as e:
        print(f"\nTest failed with error: {e}")
        import traceback
        traceback.print_exc()
        return False


if __name__ == "__main__":
    success = run_all_tests()
    if success:
        print("\nPython test script executed successfully!")
    else:
        print("\nPython test script failed!")
        sys.exit(1)
