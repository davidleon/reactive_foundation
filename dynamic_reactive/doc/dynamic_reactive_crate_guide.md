# Dynamic Reactive Crate Documentation

## Overview

The `dynamic_reactive` crate provides a high-performance dynamic reactive programming system with efficient type-value storage. It addresses the performance concerns of traditional approaches that rely on JSON serialization by using a direct enum-based approach for storing values.

## Core Concepts

### DynamicValue

The `DynamicValue` enum is the heart of this system. Instead of using JSON or other serialization formats, it directly stores common types:

```rust
enum DynamicValue {
    Null,
    Bool(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    String(String),
    List(Vec<DynamicValue>),
    Map(HashMap<String, DynamicValue>),
    Custom(Box<dyn std::any::Any + Send + Sync>),
}
```

This approach eliminates the overhead of serialization/deserialization while maintaining type safety.

### ValueType

The `ValueType` enum provides runtime type information for `DynamicValue` instances:

```rust
enum ValueType {
    Null, Bool, Int8, Int16, Int32, Int64, 
    UInt8, UInt16, UInt32, UInt64,
    Float32, Float64, String, List, Map, Custom,
}
```

## Key Features

### 1. Efficient Type Storage

- Direct storage of primitive types without serialization overhead
- Type-safe operations with compile-time and runtime checks
- Zero-cost abstractions for common operations

### 2. Type Conversion System

The crate provides a robust type conversion system with proper error handling:

```rust
let int_val = DynamicValue::int32(42);
let converted: i32 = int_val.convert_to()?;
assert_eq!(converted, 42);
```

### 3. Reactive Store

The reactive store provides a centralized way to manage reactive properties:

```rust
use dynamic_reactive::{R, DynamicValue};

// Create a property
R::create("counter".to_string(), DynamicValue::int32(0))?;

// Get a property value
let count: i32 = R::get_as("counter")?;

// Update a property value
R::set("counter".to_string(), DynamicValue::int32(1))?;
```

### 4. Serialization Support

The crate supports JSON serialization for all types except Custom values:

```rust
use serde_json;

let value = DynamicValue::string("hello");
let serialized = serde_json::to_string(&value)?;
let deserialized: DynamicValue = serde_json::from_str(&serialized)?;
```

## Improved Syntax with Macros

The crate provides convenient macros to make working with DynamicValue much more ergonomic:

### 1. `dv!` Macro - Direct Value Creation

Instead of verbose constructor calls, use the `dv!` macro:

```rust
use dynamic_reactive::dv;

// Instead of: DynamicValue::int32(30)
let int_val = dv!(30);

// Instead of: DynamicValue::string("hello")
let string_val = dv!("hello");

// Instead of: DynamicValue::bool(true)  
let bool_val = dv!(true);

// Instead of: DynamicValue::float64(3.14)
let float_val = dv!(3.14);
```

### 2. `list!` Macro - Heterogeneous Lists

Create lists with mixed types easily:

```rust
use dynamic_reactive::{list, dv};

// Create a heterogeneous list: ["adf", 123, true, 3.14]
let mixed_list = list!["adf", 123, true, 3.14];

// Or using the dv! macro for explicit control
let mixed_list = list![dv!("adf"), dv!(123), dv!(true), dv!(3.14)];

// Empty list
let empty_list = list![];
```

### 3. `map!` Macro - Heterogeneous Maps

Create maps with mixed value types easily:

```rust
use dynamic_reactive::{map, dv};

// Create a map: {"name": "John", "age": 30, "active": true}
let mixed_map = map!{
    "name" => "John",
    "age" => 30,
    "active" => true
};

// Or using the dv! macro for explicit control
let mixed_map = map!{
    "name" => dv!("John"),
    "age" => dv!(30),
    "active" => dv!(true)
};

// Empty map
let empty_map = map!{};
```

### 4. Nested Structures

The macros work seamlessly with nested structures:

```rust
use dynamic_reactive::{list, map, dv};

let complex_structure = list![
    "start",                    // String
    42,                         // i32
    true,                       // bool
    3.14159,                    // f64
    list!["nested", 100],       // Nested list
    map!{                       // Nested map
        "key1" => "value1",
        "key2" => 200,
        "key3" => false
    }
];
```

### 5. Dynamic Map Property Manipulation

DynamicValue maps now support convenient property manipulation methods:

```rust
use dynamic_reactive::{map, dv};

// Create a map
let mut user = map!{
    "name" => "John",
    "age" => 30
};

// Check if property exists
assert!(user.has_prop("name"));
assert!(!user.has_prop("email"));

// Get property values
let name = user.get_prop("name").unwrap();
let name_str: String = name.convert_to().unwrap(); // Convert to specific type

// Set properties
user.set_prop("email", dv!("john@example.com"));
user.set_prop("active", dv!(true));

// Remove properties
user.remove_prop("age");

// Create empty map
let empty_map = DynamicValue::empty_map();
empty_map.set_prop("new_prop", dv!(42));
```

### 6. Property Access Macros (Simulating Dot Notation)

The crate provides macros that simulate dot notation for property access:

```rust
use dynamic_reactive::{map, dv, prop, set_prop, has_prop, remove_prop, get_nested_prop};

let mut obj = map!{
    "name" => "John",
    "age" => 30,
    "settings" => map!{
        "theme" => "dark",
        "notifications" => true
    }
};

// Check if property exists (simulates: obj.has("name"))
assert!(has_prop!(obj, "name"));

// Get property value (simulates: obj.name)
let name = prop!(obj, "name").unwrap();
let name_str: String = name.convert_to().unwrap();

// Set property value (simulates: obj.name = "Jane")
let _ = set_prop!(obj, "name", "Jane");

// Remove property (simulates: delete obj.age)
let removed = remove_prop!(obj, "age");

// Nested property access (simulates: obj.settings.theme)
let theme = get_nested_prop!(obj, "settings", "theme").unwrap();
let theme_str: String = theme.convert_to().unwrap();

// Setting nested properties
let mut nested_obj = map!{
    "user" => map!{
        "profile" => map!{
            "name" => "Alice"
        }
    }
};

// Get nested property
let nested_name = get_nested_prop!(nested_obj, "user", "profile", "name").unwrap();
```

### 7. Convenience Methods

Additional convenience methods are available on DynamicValue:

```rust
use dynamic_reactive::DynamicValue;

let int_val = DynamicValue::from_i32(42);
let str_val = DynamicValue::from_str("hello");
let bool_val = DynamicValue::from_bool(true);
let float_val = DynamicValue::from_f64(3.14);
let big_int = DynamicValue::from_i64(1000000i64);
let uint_val = DynamicValue::from_u32(888888u32);
```

### 8. Reactive Store Macros (Simulating Dot Notation on Stores)

The crate provides macros that simulate dot notation for reactive store property access:

```rust
use dynamic_reactive::{ReactiveStore, dv, rget, rset, rhas, r};

let store = ReactiveStore::new();

// Set properties (simulates: store.name = "John")
rset!(store, name, "John");
rset!(store, age, 30);
rset!(store, active, true);

// Get properties (simulates: store.name)
let name_result = rget!(store, name);
if let Ok(name_value) = name_result {
    let name: String = name_value.convert_to().unwrap();
    println!("Name: {}", name);
}

// Check if properties exist (simulates: "name" in store)
assert!(rhas!(store, name));
assert!(!rhas!(store, email)); // Non-existent property

// Alternative syntax using the 'r' macro:
// Get: r!(store, prop)
let age_result = r!(store, age);
if let Ok(age_value) = age_result {
    let age: i32 = age_value.convert_to().unwrap();
    println!("Age: {}", age);
}

// Set: r!(store, prop, value)
r!(store, email, "john@example.com");

// Working with the global R store:
use dynamic_reactive::R;

R::instance().set("counter".to_string(), dv!(42)).unwrap();
let counter: i32 = rget!(R::instance(), counter).unwrap().convert_to().unwrap();
println!("Counter: {}", counter);
```

## API Reference

### DynamicValue Methods

- `null()` - Create a null value
- `bool(value: bool)` - Create a boolean value
- `int32(value: i32)` - Create a 32-bit integer value
- `string<S: Into<String>>(value: S)` - Create a string value
- `list(values: Vec<DynamicValue>)` - Create a list value
- `map(values: HashMap<String, DynamicValue>)` - Create a map value
- `empty_map()` - Create an empty map DynamicValue
- `from_i32(val: i32)` - Convenience method to create i32 value
- `from_str(val: &str)` - Convenience method to create string value
- `from_bool(val: bool)` - Convenience method to create boolean value
- `from_f64(val: f64)` - Convenience method to create f64 value
- `from_i64(val: i64)` - Convenience method to create i64 value
- `from_u32(val: u32)` - Convenience method to create u32 value
- `has_prop(key: &str)` - Check if map contains a property
- `get_prop(key: &str)` - Get property value from map
- `set_prop(key: &str, value: DynamicValue)` - Set property in map
- `remove_prop(key: &str)` - Remove property from map
- `value_type()` - Get the runtime type of the value
- `is_type(value_type: ValueType)` - Check if value is of specific type
- `as_bool()`, `as_int32()`, `as_string()`, etc. - Extract typed values
- `convert_to<T>()` - Convert to a specific type using FromDynamicValue trait

### Macros

- `dv!(value)` - Convert primitive values to DynamicValue
- `list![...]` - Create a DynamicValue::List with mixed types
- `map!{...}` - Create a DynamicValue::Map with mixed value types
- `prop!(obj, key)` - Get property from map (simulates obj.key)
- `set_prop!(obj, key, value)` - Set property in map (simulates obj.key = value)
- `has_prop!(obj, key)` - Check if map has property (simulates key in obj)
- `remove_prop!(obj, key)` - Remove property from map (simulates delete obj.key)
- `get_nested_prop!(obj, key1, key2, ...)` - Get nested property (simulates obj.key1.key2...)
- `rget!(store, prop)` - Get property from reactive store (simulates store.prop)
- `rset!(store, prop, value)` - Set property in reactive store (simulates store.prop = value)
- `rhas!(store, prop)` - Check if reactive store has property (simulates prop in store)
- `r!(store, prop)` - Get property from reactive store (alternative syntax)
- `r!(store, prop, value)` - Set property in reactive store (alternative syntax)

### Reactive Store (R)

- `R::create(name, value)` - Create a new reactive property
- `R::get(name)` - Get a property value as DynamicValue
- `R::get_as<T>(name)` - Get and convert a property value
- `R::set(name, value)` - Set a property value

### FromDynamicValue Trait

The `FromDynamicValue` trait allows custom types to be converted from DynamicValue:

```rust
impl FromDynamicValue for MyType {
    fn from_dynamic_value(value: &DynamicValue) -> Result<Self, ConversionError> {
        // Implementation here
    }
}
```

## Error Handling

The crate uses the `ConversionError` enum for type conversion errors:

- `TypeMismatch` - When attempting to convert between incompatible types
- `NullValue` - When attempting to extract a value from a null DynamicValue
- `CustomType` - When attempting to convert a Custom type to a primitive
- `NumberConversion` - For specific number conversion errors

## Performance Benefits

1. **No Serialization Overhead**: Direct storage eliminates JSON parsing costs
2. **Type-Safe Operations**: Compile-time type checking where possible
3. **Memory Efficient**: No intermediate representations needed
4. **Fast Type Checking**: Direct enum variant matching

## Usage Examples

### Basic Usage

```rust
use dynamic_reactive::{DynamicValue, R, ReactiveStore};

// Create a reactive store
let store = ReactiveStore::new();

// Store different types of values
store.create("name".to_string(), DynamicValue::string("John"))?;
store.set("age".to_string(), DynamicValue::int32(30))?;

// Retrieve and convert values
let name: String = store.get_as("name")?;
let age: i32 = store.get_as("age")?;
```

### Complex Data Structures

```rust
use std::collections::HashMap;
use dynamic_reactive::DynamicValue;

// Create complex nested structures
let mut profile = HashMap::new();
profile.insert("name".to_string(), DynamicValue::string("Jane"));
profile.insert("age".to_string(), DynamicValue::int32(25));

let user = DynamicValue::map(profile);
```

## Limitations

1. **Custom Type Serialization**: Custom types cannot be serialized/deserialized
2. **Clone Limitation**: Custom types cannot be cloned
3. **Type Safety**: While type-safe, some operations still require runtime checks

## Comparison with Traditional Approaches

| Feature | Dynamic Reactive | JSON Approach |
|---------|------------------|---------------|
| Storage Efficiency | Direct | Serialized |
| Type Safety | Runtime/Compile-time | Runtime only |
| Performance | High | Lower (parsing) |
| Memory Usage | Low | Higher (strings) |
| Type Conversion | Type-aware | String-based |