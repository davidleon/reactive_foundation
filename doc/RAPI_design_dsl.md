# DSL RAPI Implementation for Python

This document describes the Python-specific implementation of the DSL Reactive API (RAPI) in the reactive_python_extension crate.

## Overview

The Python RAPI provides comprehensive access to reactive engine capabilities through two main objects:
- `R` - For simple property access and manipulation
- `RAPI` - For advanced reactive operations and lifecycle management

## Property Management

### Basic Operations
```python
# Define a reactive property
RAPI.define_property("my_prop", initial_value)

# Get property value
value = R.my_prop  # or RAPI.get_property("my_prop")

# Set property value
R.my_prop = new_value  # or RAPI.set_property("my_prop", new_value)
```

## Computation Management

### Defining Computations
```python
# Define a reactive computation with dependencies
RAPI.define_computation("my_computation", code_string, ["dep1", "dep2"])

# Get computation reference
comp = RAPI.get_computation("my_computation")
```

### Lifecycle Operations
```python
# Mark computation as dirty (needs re-execution)
RAPI.mark_dirty("my_computation")

# Check if computation is dirty
is_dirty = RAPI.is_computation_dirty("my_computation")

# Get execution statistics
stats = RAPI.get_execution_stats("my_computation")

# Cancel a running computation
RAPI.cancel_computation("my_computation")

# Get last result or exception
result = RAPI.get_computation_result("my_computation")
exception = RAPI.get_computation_exception("my_computation")
```

## Performance & Resource Management

### Timing Controls
```python
# Apply throttling to a computation
RAPI.throttle_computation("my_computation", 100.0)  # 100ms interval

# Apply debouncing to a computation  
RAPI.debounce_computation("my_computation", 50.0)   # 50ms delay

# Set hang timeout
RAPI.set_hang_timeout("my_computation", 30.0)       # 30 seconds

# Check if computation is hanging
hanging = RAPI.check_hang("my_computation")
```

## Lifecycle Management

### Dependency Management
```python
# Get computation dependencies
deps = RAPI.get_computation_dependencies("my_computation")

# Get property dependents (which computations depend on this property)
dependents = RAPI.get_property_dependents("my_property")

# Swap dependencies (replace old property with new one)
RAPI.swap_dependencies("old_prop", "new_prop")

# Rebind computation to new dependencies
RAPI.rebind_computation("my_computation", ["new_dep1", "new_dep2"])
```

## Advanced Reactive Patterns

### Combining Reactive Values
```python
# Combine multiple reactive values/promises
combined = RAPI.combine(R.prop1, R.prop2, static_value)
```

### Batch Operations
```python
# Perform multiple updates atomically
updates = {
    "prop1": value1,
    "prop2": value2,
    "prop3": value3
}
RAPI.batch_update(updates)
```

## Usage Examples

### Simple Reactive Counter
```python
# Define counter property
RAPI.define_property("counter", 0)

# Define computation that doubles the counter
RAPI.define_computation("doubled", "result = counter * 2", ["counter"])

# Update counter
R.counter = 5

# The doubled computation will automatically recalculate when accessed
print(RAPI.get_computation_result("doubled"))  # Will trigger recalculation
```

### Conditional Computation
```python
# Define condition property
RAPI.define_property("is_active", True)

# Define computation based on condition
RAPI.define_computation("conditional_value", """
if is_active:
    result = "active"
else:
    result = "inactive"
""", ["is_active"])
```

## Error Handling

Error handling is built into the RAPI methods. Most methods return boolean success indicators or throw exceptions that can be caught by Python code.

```python
try:
    success = RAPI.define_computation("my_comp", code, deps)
    if not success:
        print("Computation definition failed")
except Exception as e:
    print(f"Error: {e}")
```

## Integration with Rust Engine

All RAPI methods interface with the underlying reactive engine through the Rust implementation, providing full access to:
- Reactive property management
- Computation lifecycle control
- Execution statistics and monitoring
- Hang detection and timeout management
- Dependency tracking and invalidation
- Performance optimization features