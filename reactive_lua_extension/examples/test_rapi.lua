-- Test script for RAPI (Reactive API) in Lua
-- This demonstrates all the RAPI functions available in Lua

print("=== Testing RAPI Property Management ===")

-- Define properties
RAPI.defineProperty("temperature", 25.0)
RAPI.defineProperty("humidity", 60)
RAPI.defineProperty("active", true)

-- Get properties
local temp = RAPI.getProperty("temperature")
local hum = RAPI.getProperty("humidity")
local active = RAPI.getProperty("active")

print(string.format("Temperature: %.1f, Humidity: %d, Active: %s", temp, hum, tostring(active)))

-- Set properties
RAPI.setProperty("temperature", 30.0)
RAPI.setProperty("humidity", 75)

-- Get all properties
local all_props = RAPI.getAllProperties()
print("All properties:")
for name, value in pairs(all_props) do
    print(string.format("  %s = %s", name, tostring(value)))
end

-- Subscribe to property changes
RAPI.subscribeToProperty("temperature", function(value)
    print(string.format("Temperature changed to: %.1f", value))
end)

print("\n=== Testing RAPI Computation Management ===")

-- Define computations
RAPI.defineComputation("heat_index", 
    "return temperature + (0.1 * humidity)",
    {"temperature", "humidity"}
)

RAPI.defineComputation("comfort_level",
    [[
        local heat_index = heat_index_calc
        if heat_index > 30 then
            return "hot"
        elseif heat_index < 20 then
            return "cold"
        else
            return "comfortable"
        end
    ]],
    {"heat_index_calc"}
)

-- Execute computations
local heat_index = RAPI.executeComputation("heat_index")
local comfort = RAPI.executeComputation("comfort_level")

print(string.format("Heat Index: %.1f, Comfort Level: %s", heat_index, comfort))

-- Get computation info
local comp = RAPI.getComputation("heat_index")
print(string.format("Computation name: %s", comp.name))

-- Check if computation is dirty
local is_dirty = RAPI.isComputationDirty("heat_index")
print(string.format("Is heat_index dirty? %s", tostring(is_dirty)))

-- Mark computation as dirty
RAPI.markComputationDirty("heat_index")

-- Get execution stats
local stats = RAPI.getExecutionStats("heat_index")
print(string.format("Execution count: %d", stats.execution_count))

print("\n=== Testing RAPI Lifecycle Management ===")

-- Get all computations
local all_comps = RAPI.getAllComputations()
print("All computations:")
for name, _ in pairs(all_comps) do
    print(string.format("  %s", name))
end

-- Get computation dependencies
local deps = RAPI.getComputationDependencies("heat_index")
print("Heat index dependencies:")
for i, dep in ipairs(deps) do
    print(string.format("  %d. %s", i, dep))
end

-- Get computation chain
local chain = RAPI.getComputationChain("heat_index")
print("Computation chain for heat_index:")
for i, dep in ipairs(chain) do
    print(string.format("  %d. %s", i, dep))
end

print("\n=== Testing RAPI Performance Management ===")

-- Set throttle on computation
RAPI.throttleComputation("heat_index", 100)  -- 100ms throttle

-- Set debounce on computation
RAPI.debounceComputation("comfort_level", 50)  -- 50ms debounce

-- Set hang timeout
RAPI.setHangTimeout("heat_index", 5000)  -- 5 second timeout

-- Check for hangs
local is_hanging = RAPI.checkHang("heat_index")
print(string.format("Is heat_index hanging? %s", tostring(is_hanging)))

print("\n=== Testing RAPI Snapshot Management ===")

-- Create snapshot
local snapshot = RAPI.createSnapshot(true)
print(string.format("Created snapshot at timestamp: %d", snapshot.timestamp))

-- Get and set context state
RAPI.setContextState("user_id", "12345")
local user_id = RAPI.getContextState("user_id")
print(string.format("User ID from context: %s", user_id))

print("\n=== Testing RAPI Error Handling ===")

-- Set error propagation
RAPI.setErrorPropagation("heat_index", false)

-- Define computation with fallback
RAPI.defineComputationWithFallback("risky_computation", 
    "return some_risky_operation()",
    "default_value"
)

-- Get hang report
local hang_report = RAPI.getHangReport()
print(string.format("Hang report status: %s", hang_report.status))

print("\n=== Testing RAPI Advanced Patterns ===")

-- Watch property changes
RAPI.watch("temperature", function(value)
    print(string.format("Watch: Temperature is now %.1f", value))
end)

-- Combine reactive sources
local combined = RAPI.combine(
    RAPI.getProperty("temperature"),
    RAPI.getProperty("humidity")
)
print("Combined reactive sources created")

-- Conditional computation
RAPI.conditionalCompute(
    active,
    function() return "system_active" end,
    function() return "system_inactive" end
)

-- Fire and forget computation
RAPI.fireAndForget("cleanup_computation")

print("\n=== Testing RAPI Batch Operations ===")

-- Start transaction
local tx_id = RAPI.startTransaction()
print(string.format("Started transaction: %d", tx_id))

-- Batch update
RAPI.batchUpdate({
    temperature = 35.0,
    humidity = 80,
    active = false
})

-- Commit transaction
RAPI.commitTransaction(tx_id)

-- Atomic swap
RAPI.atomicSwap({
    {operation = "setProperty", name = "temp1", value = 10},
    {operation = "setProperty", name = "temp2", value = 20}
})

print("\n=== RAPI Test Complete ===")
print("All RAPI functions have been tested successfully!")