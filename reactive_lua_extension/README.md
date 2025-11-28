# Reactive Lua Extension

The Reactive Lua Extension provides native mlua integration with the reactive engine, allowing Lua code to access reactive properties using `R` and `RAPI` objects.

## Overview

This crate enables seamless integration between Lua and the reactive engine, providing a natural way to access reactive properties from Lua code. The extension is designed to work with the mlua library and provides both simple property access and advanced API functionality.

## Key Features

- **Native Integration**: Direct integration with mlua for efficient operation
- **Reactive Properties**: Access to reactive properties using intuitive Lua syntax
- **Async Support**: Proper handling of asynchronous operations within the reactive engine
- **Type Conversion**: Automatic conversion between Lua objects and reactive DSL values
- **Global Access**: `R` and `RAPI` objects are made globally available in Lua code

## Installation

The Reactive Lua Extension is part of the Reactive Foundation ecosystem and is automatically available when using the reactive engine with Lua DSL support.

## Usage

### Basic Property Access

The `R` object provides simple access to reactive properties:

```lua
-- Get a property value
value = R.my_property

-- Set a property value
R.my_property = "new_value"

-- Access using index notation
value = R["my_property"]
R["my_property"] = "new_value"
```

### Advanced API Access

The `RAPI` object provides more advanced functionality:

```lua
-- Get a property using the API
value = RAPI.get_property("my_property")

-- Set a property using the API
RAPI.set_property("my_property", "new_value")

-- Define a new property
RAPI.define_property("new_property", "initial_value")
```

### Property Access Patterns

The extension supports multiple property access patterns:

```lua
-- Dot notation
value = R.property_name

-- Index-style access
value = R["property_name"]
```

## Core Components

### ReactiveLuaExtension

The main struct that interfaces with the reactive engine:

```rust
pub struct ReactiveLuaExtension {
    engine: Arc<ReactiveEngine>,
    runtime: DSLRuntimeRef,
}
```

Provides both async and sync execution methods:
- `execute_with_reactive_objects_async()` - Asynchronous execution
- `execute_with_reactive_objects()` - Synchronous execution wrapper

### Reactive Objects

The extension registers two primary objects in the Lua environment:

#### R (ReactiveObject)
- Provides intuitive property access using dot notation or index access
- Implements Lua metatable methods for property access
- Directly interfaces with reactive engine for property access

#### RAPI (RAPIObject)
- Provides programmatic API access to reactive functionality
- Offers explicit methods: `get_property()`, `set_property()`, `define_property()`
- Useful for dynamic property access or when property names are determined at runtime

## Type Conversion

The extension handles conversion between Lua types and reactive DSL values:

| Lua Type | DSLValue Type |
|----------|---------------|
| `nil` | `DSLValue::Null` |
| `boolean` | `DSLValue::Boolean` |
| `integer` | `DSLValue::Integer` |
| `number` | `DSLValue::Float` |
| `string` | `DSLValue::String` |
| `table` (array-like) | `DSLValue::List` |
| `table` (map-like) | `DSLValue::Map` |

## Thread Safety

The implementation uses proper thread safety mechanisms:
- `Arc` for shared reactive engine references
- `spawn_blocking` for thread-safe Lua execution
- Thread-local storage for runtime references

## Error Handling

The extension includes comprehensive error handling:
- Lua execution errors
- Property access errors
- Type conversion errors

## Architecture

```
Lua Code
     ↓
Reactive Objects (Lua tables with metamethods)
     ↓
Native Rust Functions (get_property, set_property, define_property)
     ↓
Reactive Engine (async operations)
     ↓
Property Store
```

The architecture separates Lua interface from the reactive engine, providing clean abstraction while maintaining performance.

## Examples

### Simple Property Access
```lua
-- Set a property
R.counter = 42

-- Read a property
current_count = R.counter

-- Use in expressions
result = R.counter * 2
```

### Dynamic Property Access
```lua
-- Using RAPI for dynamic access
property_name = "dynamic_prop"
RAPI.set_property(property_name, "dynamic_value")
value = RAPI.get_property(property_name)
```

### Complex Data Structures
```lua
-- Working with arrays (Lua tables)
R.my_array = {1, 2, 3, 4}

-- Working with dictionaries (Lua tables with string keys)
R.my_dict = {key = "value", number = 123}
```

## Integration with Reactive Engine

The extension provides full integration with the reactive engine's capabilities:
- Property changes trigger reactive updates
- Dependencies are tracked automatically
- Changes propagate through the reactive system
- Supports various data types and complex structures

## Performance Considerations

- Async operations are properly handled to avoid blocking
- Type conversion is optimized for common use cases
- Property access is efficient through direct engine integration
- Memory management is handled by Rust's ownership system

## Testing

To test the extension functionality, you can run:

```bash
cargo test -p reactive_lua_extension
```

## Troubleshooting

### Common Issues

1. **Runtime Not Initialized**: Make sure the reactive runtime is properly set up before executing Lua code
2. **Property Not Found**: Verify property names are correct and properties are properly defined
3. **Type Conversion Errors**: Check that the types being passed are supported

### Debugging

The extension includes debugging output for execution errors, which can help identify issues in the integration.

## Contributing

For contributions to the Reactive Lua Extension, please follow the standard Rust coding conventions and ensure all type conversions and property access patterns are properly tested.