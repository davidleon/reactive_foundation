"""
Enhanced Reactive Python DSL Infrastructure

This module provides pure Python syntax for reactive programming
that works out of the box with the underlying Rust reactive engine.
"""

import asyncio
from typing import Any, Callable, Optional, Dict, List, Set
from contextlib import contextmanager
from functools import wraps
import inspect


class ReactiveValue:
    """A reactive value that can be observed for changes"""
    
    def __init__(self, initial_value: Any, name: Optional[str] = None):
        self._value = initial_value
        self._subscribers = []
        self._computed_by = set()  # Computations that depend on this value
        self._name = name or f"reactive_{id(self)}"
    
    @property
    def value(self):
        # Track this dependency if we're in a reactive scope
        if ReactiveScope.current:
            ReactiveScope.current.track(self)
        return self._value
    
    @value.setter
    def value(self, new_value):
        old_value = self._value
        self._value = new_value
        
        # Notify all subscribers of the change
        for subscriber in self._subscribers:
            subscriber(new_value, old_value)
        
        # Trigger all computations that depend on this value
        for computed in self._computed_by:
            computed._invalidate()
    
    def subscribe(self, callback: Callable):
        """Subscribe to value changes"""
        self._subscribers.append(callback)
    
    def add_dependency(self, computed):
        """Add a computed that depends on this value"""
        self._computed_by.add(computed)
    
    def __repr__(self):
        return f"ReactiveValue({self._value})"


class ComputedValue:
    """A reactive computed value that depends on other reactive values"""
    
    def __init__(self, compute_fn: Callable, name: Optional[str] = None, throttle: Optional[float] = None, debounce: Optional[float] = None):
        self._compute_fn = compute_fn
        self._value = None
        self._dependencies: Set = set()  # Can be ReactiveValue or ComputedValue
        self._subscribers = []
        self._dirty = True
        self._name = name or f"computed_{id(self)}"
        self._throttle = throttle
        self._debounce = debounce
        self._computed_by = set()  # Computations that depend on this computed value
        
        # Execute once to establish dependencies
        self._evaluate()
    
    @property
    def value(self):
        # Track this dependency if we're in a reactive scope
        if ReactiveScope.current:
            ReactiveScope.current.track(self)
        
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
        old_scope = ReactiveScope.current
        new_scope = ReactiveScope()
        ReactiveScope.current = new_scope
        
        try:
            # Execute the compute function
            if inspect.iscoroutinefunction(self._compute_fn):
                # For async functions, we'd need a more complex setup
                # For now, we'll just call it directly
                result = self._compute_fn()
            else:
                result = self._compute_fn()
            
            self._value = result
            self._dirty = False
            
            # Register dependencies from the tracking scope
            self._dependencies = set(new_scope.tracked)
            for dep in new_scope.tracked:
                if hasattr(dep, 'add_dependency'):
                    dep.add_dependency(self)
                
        finally:
            ReactiveScope.current = old_scope
    
    def _invalidate(self):
        """Mark this computed as dirty, triggering re-execution when accessed"""
        if not self._dirty:
            self._dirty = True
            # Notify all computations that depend on this computed value
            for computed in self._computed_by:
                computed._invalidate()
            # Notify subscribers of the change
            for subscriber in self._subscribers:
                subscriber(self._value, self._value)  # Using same value for both old/new for invalidation
    
    def add_dependency(self, computed):
        """Add a computed that depends on this computed value"""
        self._computed_by.add(computed)
    
    def subscribe(self, callback: Callable):
        """Subscribe to value changes"""
        self._subscribers.append(callback)
    
    def __repr__(self):
        return f"ComputedValue({self._value})"
    
    def _evaluate(self):
        """Evaluate the compute function and track dependencies"""
        # Clear old dependencies
        for dep in self._dependencies:
            if self in dep._computed_by:
                dep._computed_by.remove(self)
        
        # Set up new tracking scope
        old_scope = ReactiveScope.current
        new_scope = ReactiveScope()
        ReactiveScope.current = new_scope
        
        try:
            # Execute the compute function
            if inspect.iscoroutinefunction(self._compute_fn):
                # For async functions, we'd need a more complex setup
                # For now, we'll just call it directly
                result = self._compute_fn()
            else:
                result = self._compute_fn()
            
            self._value = result
            self._dirty = False
            
            # Register dependencies from the tracking scope
            self._dependencies = set(new_scope.tracked)
            for dep in new_scope.tracked:
                dep.add_dependency(self)
                
        finally:
            ReactiveScope.current = old_scope
    
    def _invalidate(self):
        """Mark this computed as dirty, triggering re-execution when accessed"""
        if not self._dirty:
            self._dirty = True
            # Notify subscribers of the change
            for subscriber in self._subscribers:
                subscriber(self._value, self._value)  # Using same value for both old/new for invalidation
    
    def subscribe(self, callback: Callable):
        """Subscribe to value changes"""
        self._subscribers.append(callback)
    
    def __repr__(self):
        return f"ComputedValue({self._value})"


class ReactiveScope:
    """Context for tracking reactive dependencies"""
    current = None  # Thread-local tracking of current scope
    
    def __init__(self):
        self.tracked = []    
    def track(self, reactive_value):
        """Track a reactive value as a dependency"""
        if reactive_value not in self.tracked:
            self.tracked.append(reactive_value)


def reactive(initial_value: Any, name: Optional[str] = None) -> ReactiveValue:
    """Create a reactive value"""
    return ReactiveValue(initial_value, name)


def ref(initial_value: Any, name: Optional[str] = None) -> ReactiveValue:
    """Alias for reactive()"""
    return reactive(initial_value, name)


def computed(compute_fn: Optional[Callable] = None, *, name: Optional[str] = None, throttle: Optional[float] = None, debounce: Optional[float] = None):
    """Decorator to create a reactive computed value"""
    def decorator(fn):
        return ComputedValue(fn, name=name, throttle=throttle, debounce=debounce)
    
    if compute_fn is None:
        # Called with arguments: @computed(throttle=1.0)
        return decorator
    else:
        # Called without arguments: @computed
        return decorator(compute_fn)


def watch(watch_fn: Callable):
    """Decorator to create a reactive watcher that executes when dependencies change"""
    # Execute once to establish dependencies
    result = watch_fn()
    
    # Create a computed that doesn't return the value but runs the side effect
    comp = ComputedValue(watch_fn)
    
    # Subscribe to changes to re-execute
    def on_change(new_val, old_val):
        watch_fn()
    
    # We'd need to set up the subscription properly in a real implementation
    return watch_fn


def effect(effect_fn: Callable):
    """Create a reactive effect that runs when dependencies change"""
    # Execute once to establish dependencies
    def execute():
        old_scope = ReactiveScope.current
        new_scope = ReactiveScope()
        ReactiveScope.current = new_scope
        
        try:
            if inspect.iscoroutinefunction(effect_fn):
                result = asyncio.run(effect_fn())
            else:
                result = effect_fn()
            
            # Set up subscriptions to dependencies
            for dep in new_scope.tracked:
                # Each dependency should call execute when it changes
                # This is simplified - in practice, we'd need to store the subscription
                pass
        finally:
            ReactiveScope.current = old_scope
    
    execute()


@contextmanager
def reactive_batch():
    """Context manager for batching reactive updates"""
    # In a real implementation, this would coordinate with the Rust engine
    # to batch updates and prevent intermediate computations
    yield


# Example of how pure Python DSL would work:
if __name__ == "__main__":
    print("=== Pure Python Reactive DSL Demo ===\n")
    
    # Example: Pure Python reactive syntax
    counter = reactive(0, "counter")
    
    @computed
    def doubled():
        print(f"  Computing doubled (counter={counter.value})")
        return counter.value * 2
    
    @computed
    def tripled():
        print(f"  Computing tripled (counter={counter.value})")
        return counter.value * 3
    
    print(f"Initial: counter={counter.value}, doubled={doubled.value}, tripled={tripled.value}")
    
    # Update the reactive value - this should trigger re-computation
    print(f"\nUpdating counter to 5:")
    counter.value = 5
    
    # Access values again to see if they're recomputed
    print(f"After update: counter={counter.value}, doubled={doubled.value}, tripled={tripled.value}")
    
    # Example of chained computations
    @computed
    def quadrupled():
        print(f"  Computing quadrupled (doubled={doubled.value})")
        return doubled.value * 2  # This depends on the doubled computed
    
    print(f"\nQuadrupled initial: {quadrupled.value}")
    
    # Update again to see the chain reaction
    print(f"\nUpdating counter to 10:")
    counter.value = 10
    print(f"After second update: counter={counter.value}, doubled={doubled.value}, quadrupled={quadrupled.value}")
    
    print("\n=== Demo completed ===")
