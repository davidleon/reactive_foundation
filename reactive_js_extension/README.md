# Reactive JavaScript Extension

The Reactive JavaScript Extension provides native QuickJS integration with the reactive engine, allowing JavaScript code to access reactive properties using `R` and `RAPI` objects.

## Overview

This crate enables seamless integration between JavaScript and the reactive engine, providing a natural way to access reactive properties from JavaScript code. The extension is designed to work with the QuickJS JavaScript engine and provides both simple property access and advanced API functionality.

## Key Features

- **Native Integration**: Direct integration with QuickJS for efficient operation
- **Reactive Properties**: Access to reactive properties using intuitive JavaScript syntax
- **Async Support**: Proper handling of asynchronous operations within the reactive engine
- **Type Conversion**: Automatic conversion between JavaScript objects and reactive DSL values
- **Global Access**: `R` and `RAPI` objects are made globally available in JavaScript code

## Installation

The Reactive JavaScript Extension is part of the Reactive Foundation ecosystem and is automatically available when using the reactive engine with JavaScript DSL support.

## Usage

### Basic Property Access

The `R` object provides simple access to reactive properties:

```javascript
// Get a property value
let value = R.my_property;

// Set a property value
R.my_property = "new_value";

// Access using bracket notation
let value = R["my_property"];
R["my_property"] = "new_value";
```

### Advanced API Access

The `RAPI` object provides more advanced functionality:

```javascript
// Get a property using the API
let value = RAPI.get_property("my_property");

// Set a property using the API
RAPI.set_property("my_property", "new_value");

// Define a new property
RAPI.define_property("new_property", "initial_value");
```

### Property Access Patterns

The extension supports multiple property access patterns:

```javascript
// Dot notation
let value = R.property_name;

// Bracket notation
let value = R["property_name"];

// Method call (for promises)
let promise = R("property_name");
```

## Core Components

### ReactiveJsExtension

The main struct that interfaces with the reactive engine:

```rust
pub struct ReactiveJsExtension {
    engine: Arc<ReactiveEngine>,
    runtime: DSLRuntimeRef,
}
```

Provides execution methods that integrate with the QuickJS context:
- `execute_with_reactive_objects()` - Execution with reactive objects available

### Reactive Objects

The extension registers two primary objects in the JavaScript environment:

#### R (ReactiveObject)
- Provides intuitive property access using dot notation or bracket access
- Implements property getter/setter methods
- Directly interfaces with reactive engine for property access

#### RAPI (RAPIObject)
- Provides programmatic API access to reactive functionality
- Offers explicit methods: `get_property()`, `set_property()`, `define_property()`
- Useful for dynamic property access or when property names are determined at runtime

## Type Conversion

The extension handles conversion between JavaScript types and reactive DSL values:

| JavaScript Type | DSLValue Type |
|-----------------|---------------|
| `null` | `DSLValue::Null` |
| `boolean` | `DSLValue::Boolean` |
| `number` | `DSLValue::Integer`/`DSLValue::Float` |
| `string` | `DSLValue::String` |
| `array` | `DSLValue::List` |
| `object` | `DSLValue::Map` |

## Thread Safety

The implementation uses proper thread safety mechanisms:
- `Arc` for shared reactive engine references
- QuickJS context management for safe JavaScript execution

## Error Handling

The extension includes comprehensive error handling:
- JavaScript compilation errors
- Runtime execution errors
- Property access errors
- Type conversion errors

## Architecture

```
JavaScript Code
     ↓
ReactiveObject/RAPIObject (JavaScript objects)
     ↓
Native Rust Functions (get_property, set_property, define_property)
     ↓
Reactive Engine (async operations)
     ↓
Property Store
```

The architecture separates JavaScript interface from the reactive engine, providing clean abstraction while maintaining performance.

## Examples

### Simple Property Access
```javascript
// Set a property
R.counter = 42;

// Read a property
let current_count = R.counter;

// Use in expressions
let result = R.counter * 2;
```

### Dynamic Property Access
```javascript
// Using RAPI for dynamic access
let property_name = "dynamic_prop";
RAPI.set_property(property_name, "dynamic_value");
let value = RAPI.get_property(property_name);
```

### Complex Data Structures
```javascript
// Working with arrays
R.my_list = [1, 2, 3, 4];

// Working with objects
R.my_obj = {"key": "value", "number": 123};
```

## Integration with Reactive Engine

The extension provides full integration with the reactive engine's capabilities:
- Property changes trigger reactive updates
- Dependencies are tracked automatically
- Changes propagate through the reactive system
- Supports various data types and complex structures

## Performance Considerations

- JavaScript execution is efficient through QuickJS
- Type conversion is optimized for common use cases
- Property access is efficient through direct engine integration
- Memory management is handled by Rust's ownership system

## Testing

To test the extension functionality, you can run:

```bash
cargo test -p reactive_js_extension
```

## Troubleshooting

### Common Issues

1. **Runtime Not Initialized**: Make sure the reactive runtime is properly set up before executing JavaScript code
2. **Property Not Found**: Verify property names are correct and properties are properly defined
3. **Type Conversion Errors**: Check that the types being passed are supported

### Debugging

The extension includes debugging output for compilation and execution errors, which can help identify issues in the integration.

## Contributing

For contributions to the Reactive JavaScript Extension, please follow the standard Rust coding conventions and ensure all type conversions and property access patterns are properly tested.