# Extending Lua DSL for Reactive Promise Model

## Overview
This document outlines how to extend the Lua DSL to support a fire-and-forget reactive promise model while maintaining compatibility with standard Lua syntax. The goal is to enable reactive computations that automatically execute when dependencies change, without blocking the main execution thread.

## Core Concepts

### Reactive Properties
- Properties that can be observed for changes
- When a property value changes, dependent computations are automatically triggered
- Properties can be defined using `define_property()` function

### Reactive Computations
- Computations that depend on reactive properties
- Automatically re-execute when dependencies change
- Support both synchronous and asynchronous execution models

## Lua DSL Infrastructure for Pure Lua Syntax

### 1. Lua Reactive API
To enable pure Lua syntax, we need infrastructure that allows Lua code to work reactively without explicit Rust calls:

```lua
-- Define reactive properties using Lua syntax
local counter = reactive(0)

-- Define reactive computations using functions
local doubled = computed(function() 
    return counter.value * 2 
end)

local tripled = computed(function() 
    return counter.value * 3 
end)

-- React to changes
watch(function()
    print("Counter changed to " .. counter.value .. ", doubled is " .. doubled.value)
end)
```

### 2. Reactive Variable System
```lua
-- Infrastructure that makes Lua variables reactive
local count = ref(0)

-- Reactive computations that automatically track dependencies
local total = computed(function() 
    return count.value * 2 
end)

-- React to changes with side effects
effect(function()
    print("Count is now: " .. count.value)
end)
```

### 3. Pure Lua Reactive Syntax Implementation
The infrastructure should support:

```lua
-- Pure Lua reactive functions that work out of the box
local comp1 = computed(function()
    return some_value
end)

local comp2 = computed(function()
    -- This automatically depends on comp1's result
    return comp1.value + 10
end)

-- When comp1 changes, it automatically triggers comp2
count.value = 5  -- This triggers the entire reactive chain
```

### 4. Dependency Tracking Infrastructure
The infrastructure must:
- Intercept property access in reactive functions to track dependencies
- Maintain a reactive graph of dependencies
- Automatically re-execute dependent computations when values change
- Handle async patterns within reactive contexts

### 5. Reactive Context Manager
```lua
-- Batch updates without triggering intermediate computations
batch(function()
    prop1.value = new_val1
    prop2.value = new_val2
    -- Computations only triggered once after batch
end)
```

## Implementation Strategy for Pure Lua Syntax

### 1. Lua Module Infrastructure
Create a Lua module that provides the reactive functionality:

```lua
-- reactive-lua.lua
local reactive = require("reactive-core")
return reactive
```

### 2. Reactive Property Extensions
```lua
-- Infrastructure that creates reactive properties from Lua syntax
local value = reactive(42)  -- Creates a reactive property
print(value.value)          -- Access the current value
value.value = 100           -- Update the value, triggering dependencies
```

### 3. Reactive Computation Syntax
The infrastructure enables:

```lua
-- Pure Lua reactive functions
local calculate_total = computed(function()
    return item_count.value * price.value
end)

-- Dependency tracking happens automatically
-- When item_count or price changes, calculate_total re-executes
```

### 4. Asynchronous Reactive Execution
```lua
-- Support for async reactive functions (if supported by the runtime)
local async_computation = computed(function()
    local data = fetch_data()
    return process_data(data)
end)

-- Handle reactive results
local result = async_computation.value
print(result)
```

## Advanced Infrastructure Features

### 1. Conditional Reactivity Infrastructure
```lua
local conditional_computation = computed(function()
    if condition.value then
        return expensive_computation()
    else
        return nil
    end
end)

-- The condition dependency is tracked automatically
```

### 2. Throttling and Debouncing Infrastructure
```lua
-- Throttle to maximum 1 execution per second
local throttled_computation = computed(function()
    return process_input()
end, { throttle = 1.0 })

-- Debounce to only execute after 0.5s of inactivity
local debounced_computation = computed(function()
    return handle_typing()
end, { debounce = 0.5 })
```

### 3. Error Handling Infrastructure
```lua
local safe_computation = computed(function()
    local status, result = pcall(function()
        return risky_operation()
    end)
    
    if status then
        return result
    else
        return default_value  -- Fallback on error
    end
end)
```

## Integration with Rust Engine

### 1. Lua-to-Rust Bridge
The infrastructure should include:

```lua
-- Internal implementation that bridges to Rust reactive engine
ReactiveBridge = {}
function ReactiveBridge:new()
    local obj = {}
    setmetatable(obj, {__index = self})
    -- Initialize connection to Rust reactive engine
    return obj
end

function ReactiveBridge:create_property(name, initial_value)
    -- Create property in Rust engine
end

function ReactiveBridge:create_computation(name, code, dependencies)
    -- Create reactive computation in Rust engine
end
```

### 2. Automatic Dependency Tracking
```lua
-- Context manager that tracks which reactive properties are accessed
ReactiveScope = {}
function ReactiveScope:new()
    local obj = {tracked = {}}
    setmetatable(obj, {__index = self})
    return obj
end

function ReactiveScope:track(prop)
    -- Record that this property was accessed
    table.insert(self.tracked, prop)
end
```

## Syntax Differentiation

### Normal vs. Reactive Execution
```lua
-- Normal Lua execution
local function normal_function()
    return some_calculation()
end

local result = normal_function()  -- Executes immediately, returns value

-- Reactive Lua execution
local reactive_function = computed(function()
    return some_calculation()
end)

-- Function becomes a reactive computation
-- Result is a reactive reference that updates automatically
```

## Advanced Infrastructure Features

### 1. Reactive Collections
```lua
-- Reactive tables
local items = reactive({1, 2, 3})
table.insert(items.value, 4)  -- Triggers dependent computations

-- Reactive tables
local config = reactive({api_key = "secret"})
config.value.timeout = 5000  -- Triggers dependent computations
```

### 2. Lifecycle Management
```lua
-- Clean up reactive resources
local scope = reactive_scope()
-- Create reactive computations
local comp = computed(function() 
    return expensive_calculation() 
end)
-- Scope cleanup automatically unsubscribes when scope goes out of use
```

## Error Handling

### Reactive Error Propagation
- Infrastructure handles errors in reactive computations
- Provides fallback mechanisms for robust reactive systems
- Error boundaries prevent cascading failures

## Performance Considerations

### 1. Memory Management
- Proper cleanup of reactive subscriptions
- Efficient dependency tracking data structures
- Garbage collection of unused reactive computations

### 2. Execution Optimization
- Smart batching of dependent computations
- Prevention of infinite reactive loops
- Lazy evaluation where appropriate

## Testing Infrastructure

### Unit Testing
```lua
function test_reactive_function()
    -- Test reactive function behavior
    local value = reactive(0)
    
    local doubled = computed(function() 
        return value.value * 2 
    end)
    
    assert(doubled.value == 0)
    
    value.value = 5
    assert(doubled.value == 10)  -- Automatically updated
end
```