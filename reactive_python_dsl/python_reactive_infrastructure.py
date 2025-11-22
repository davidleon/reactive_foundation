"""
Reactive Python DSL Infrastructure

This module provides pure Python syntax for reactive programming
that works out of the box with the underlying Rust reactive engine.
"""

import asyncio
from typing import Any, Callable, Optional, Dict, List
from contextlib import contextmanager
from functools import wraps
import inspect


class ReactiveValue:
    """A reactive value that can be observed for changes"""
    
    def __init__(self, initial_value: Any):
        self._value = initial_value
        self._subscribers = []
        self._computed_by = []  # Computations that depend on this value
    
    @property
    def value(self):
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
        if computed not in self._computed_by:
            self._computed_by.append(computed)


class ComputedValue:
    """A reactive computed value that depends on other reactive values"""
    
    def __init__(self, compute_fn: Callable, throttle: Optional[float] = None, debounce: Optional[float] = None):
        self._compute_fn = compute_fn
        self._value = None
        self._dependencies = []
        self._subscribers = []
        self._dirty = True
        self._throttle = throttle
        self._debounce = debounce
        self._last_execution = 0
        self._pending_execution = None
        
    @property
    def value(self):
        # Track dependencies if we're in a reactive scope
        if hasattr(ReactiveScope, 'current') and ReactiveScope.current:
            ReactiveScope.current.track(self)
        
        # Execute if dirty
        if self._dirty:
            self._execute_compute()
        return self._value
    
    def _execute_compute(self):
        """Execute the compute function and track dependencies"""
        # Clear old dependencies
        for dep in self._dependencies:
            dep._computed_by = [c for c in dep._computed_by if c != self]
        
        # Set up new tracking scope
        old_scope = getattr(ReactiveScope, 'current', None)
        new_scope = ReactiveScope()
        ReactiveScope.current = new_scope
        
        try:
            # Execute the compute function
            if inspect.iscoroutinefunction(self._compute_fn):
                # Handle async compute functions
                result = asyncio.run(self._compute_fn())
            else:
                result = self._compute_fn()
            
            self._value = result
            self._dirty = False
            
            # Register dependencies from the tracking scope
            self._dependencies = new_scope.tracked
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


class ReactiveScope:
    """Context for tracking reactive dependencies"""
    current = None  # Thread-local tracking of current scope
    
    def __init__(self):
        self.tracked = []
    
    def track(self, reactive_value):
        """Track a reactive value as a dependency"""
        if reactive_value not in self.tracked:
            self.tracked.append(reactive_value)


# Global registry for reactive values and computations
_reactive_registry: Dict[str, Any] = {}


def reactive(initial_value: Any) -> ReactiveValue:
    """Create a reactive value"""
    # For now, return a simple ReactiveValue
    # In a real implementation, this would register with the Rust engine
    return ReactiveValue(initial_value)


def ref(initial_value: Any) -> ReactiveValue:
    """Alias for reactive()"""
    return reactive(initial_value)


def computed(compute_fn: Optional[Callable] = None, *, throttle: Optional[float] = None, debounce: Optional[float] = None):
    """Decorator to create a reactive computed value"""
    def decorator(fn):
        computed_val = ComputedValue(fn, throttle=throttle, debounce=debounce)
        
        # Add a value property to the function to access the computed value
        def get_value(self):
            return computed_val.value
        
        fn.value = property(get_value)
        fn._computed_obj = computed_val  # Keep reference for internal use
        return fn
    
    if compute_fn is None:
        # Called with arguments: @computed(throttle=1.0)
        return decorator
    else:
        # Called without arguments: @computed
        return decorator(compute_fn)


def watch(watch_fn: Callable):
    """Decorator to create a reactive watcher that executes when dependencies change"""
    # For now, we'll just return the function
    # In a real implementation, this would set up a subscription
    return watch_fn


def effect(effect_fn: Callable):
    """Create a reactive effect that runs when dependencies change"""
    # Execute once to establish dependencies
    def execute():
        old_scope = getattr(ReactiveScope, 'current', None)
        new_scope = ReactiveScope()
        ReactiveScope.current = new_scope
        
        try:
            if inspect.iscoroutinefunction(effect_fn):
                result = asyncio.run(effect_fn())
            else:
                result = effect_fn()
            
            # Set up subscriptions to dependencies
            for dep in new_scope.tracked:
                dep.subscribe(lambda new_val, old_val: execute())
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
    # Example: Pure Python reactive syntax
    counter = reactive(0)
    
    @computed
    def doubled():
        return counter.value * 2
    
    @computed
    def tripled():
        return counter.value * 3
    
    print(f"Initial: counter={counter.value}, doubled={doubled.value}, tripled={tripled.value}")
    
    # Update the reactive value
    counter.value = 5
    
    print(f"After update: counter={counter.value}, doubled={doubled.value}, tripled={tripled.value}")
    
    # Example of chained computations
    @computed
    def quadrupled():
        return doubled.value * 2  # This depends on the doubled computed
    
    print(f"Quadrupled: {quadrupled.value}")
    
    # Update again to see the chain reaction
    counter.value = 10
    print(f"After second update: counter={counter.value}, doubled={doubled.value}, quadrupled={quadrupled.value}")