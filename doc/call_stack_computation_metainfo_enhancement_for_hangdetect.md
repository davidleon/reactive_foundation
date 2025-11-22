# Call Stack Computation Meta-Information Enhancement for Hang Detection

## Overview
This document describes the enhancement to the hang detection system that leverages call stack sampling to reconstruct and identify circular dependency loops in reactive computation systems.

## Problem Statement
Traditional hang detection systems struggle to identify the exact circular dependency patterns that cause deadlocks in complex reactive systems. When computations form loops like `a->b->c->d->a` and `x->c->d->y->x`, the system needs to not only detect hanging operations but also reconstruct the exact loop patterns to provide meaningful debugging information.

## Core Concept: Single Stack Sampling for Arbitrary Depth Loop Analysis

### The Key Insight
**One call stack sample is sufficient for arbitrary depth loop analysis**, because each sampling provides a piece of the loop, and multiple samples can be used to rebuild the complete dead loop pattern.

### How It Works

1. **Periodic Sampling**: The hang detector takes regular samples of the call stack for each monitored operation
   - Sampling frequency: Every `sampling_frequency` seconds (typically half the hang timeout)
   - Each sample captures the current execution path

2. **Piece-by-Piece Reconstruction**: Different samples capture different segments of the same loop:
   ```
   Sample 1: [...main, computeA, computeB, computeC...]
   Sample 2: [...main, computeB, computeC, computeD...]
   Sample 3: [...main, computeC, computeD, computeA...]
   Sample 4: [...main, computeD, computeA, computeB...]
   ```

3. **Pattern Recognition**: By analyzing multiple samples over time, the system can:
   - Detect repeated function names that indicate cycles
   - Reconstruct the complete loop sequence: `computeA -> computeB -> computeC -> computeD -> computeA`

## Implementation Architecture

### Enhanced OperationInfo Structure
```rust
pub struct OperationInfo {
    pub start_time: u64,
    pub name: String,
    pub stack_trace: Vec<String>,           // Current stack trace
    pub sampled_traces: Vec<Vec<String>>,   // Historical samples
    pub last_sample_time: u64,
    pub call_stack_path: Vec<String>,       // Execution path info
    // ... other fields
}
```

### Sampling Process
1. **Intrusive Sampling**: When a hang is suspected, the system performs intrusive sampling
2. **Trace Collection**: Multiple stack trace samples are collected over time
3. **Analysis**: Patterns in the samples are analyzed to detect cycles

### Loop Reconstruction Algorithm

```rust
// Pseudo-code for loop detection
for trace in &sampled_traces {
    let mut seen_functions = HashSet::new();
    for (i, func_name) in trace.iter().enumerate() {
        if seen_functions.contains(func_name) {
            // Found cycle start point
            # Call Stack Computation Meta-Information Enhancement for Hang Detection

## Overview
This document describes the enhancement to the hang detection system that leverages call stack tracking to reconstruct and identify circular dependency loops in reactive computation systems. The implementation focuses on enhancing the `Promise` struct with a `caller` field to track the execution context, enabling the hang detector to identify circular dependencies between promises.

## Problem Statement
Traditional hang detection systems struggle to identify the exact circular dependency patterns that cause deadlocks in complex reactive systems. When computations form loops like `a->b->c->d->a` and `x->c->d->y->x`, the system needs to not only detect hanging operations but also reconstruct the exact loop patterns to provide meaningful debugging information.

## Core Concept: Promise Caller Tracking

### The Key Insight
**The `Promise` (as the runtime execution body) should track its caller information** to enable the hang detector to identify circular dependencies between execution contexts. This approach leverages the fact that promises are the actual execution units in reactive systems, while computations are just their definitions.

### How It Works

1. **Caller Tracking**: Each `Promise` tracks the identifier of its caller
   - The `caller` field stores the name or identifier of the function/operation that created this promise
   - This information is used to detect when a promise's caller is part of its dependency chain

2. **Dependency Chain Analysis**: The hang detector compares the `caller` with the `dependency_chain`
   - When a promise's caller appears in its dependency chain, a circular dependency is detected
   - This approach identifies loops that could cause hangs without requiring complex stack sampling

3. **Promise Meta-Information**: The enhanced `Promise` struct includes:
   - `caller`: The identifier of the entity that created this promise
   - `dependency_chain`: The chain of dependencies for circular dependency detection
   - `computation`: The computation associated with this promise
   - `promise_id`: For debugging and identification

## Implementation Architecture

### Enhanced Promise Structure
```rust
pub struct Promise {
    pub computation: Arc<Computation>,      // The computation associated with this promise
    pub dependency_chain: Arc<RwLock<Vec<String>>>, // For circular dependency detection
    pub promise_id: u64,                   // For debugging
    pub caller: Arc<RwLock<Option<String>>>, // The caller of this promise (for tracking call stack and hang detection)
    // ... other fields
}
```

### Promise Caller Management
1. **Caller Setting**: The `set_caller()` method allows setting the caller identifier
2. **Caller Retrieval**: The `get_caller()` method retrieves the caller identifier
3. **Analysis**: The hang detector uses this information for circular dependency detection

### Loop Detection Algorithm

```rust
// Pseudo-code for circular dependency detection
fn analyze_circular_dependencies_from_promise_meta(promise: &Promise) -> Vec<String> {
    let mut circular_hints = Vec::new();
    
    if let Some(caller) = promise.get_caller() {
        // Check if the caller is in the dependency chain which could indicate a circular call
        let dependency_chain = promise.dependency_chain.read().clone();
        if dependency_chain.contains(&caller) {
            circular_hints.push(format!("Potential circular dependency detected in promise #{} (computation '{}'): caller '{}' is in dependency chain {:?}", 
                promise.promise_id, promise.computation.name, caller, dependency_chain));
        }
    }
    
    circular_hints
}
```

## Benefits

### Simplicity
- Direct tracking of execution context relationships
- No complex stack sampling or reconstruction required
- Clear and straightforward implementation

### Accuracy
- Directly identifies circular dependencies between promises
- Provides specific information about the detected loops
- Enables precise debugging information

### Performance
- Minimal runtime overhead for tracking caller information
- Efficient detection algorithm without complex sampling
- Low memory footprint

## Usage in Reactive Systems

### Integration Points
1. **Promise Creation**: Caller information is set when promises are created
2. **Hang Detector**: Analyzes promise meta-information for circular dependencies
3. **Reporting System**: Displays detected circular dependency patterns

### Example Loop Patterns Detected
- `promise_a -> promise_b -> promise_c -> promise_a`: Simple 4-promise loop
- `promise_x -> promise_c -> promise_d -> promise_x`: Complex loop with shared dependencies
- Nested promise loops with multiple entry/exit points

## Advantages Over Traditional Methods

| Method | Memory Usage | Accuracy | Scalability | Real-time Detection |
|--------|--------------|----------|-------------|-------------------|
| Dependency Graph | High | Moderate | Limited | Yes |
| Promise Caller Tracking | Low | High | Excellent | Yes |
| Static Analysis | None | Low | Limited | No |

## Performance Considerations

### Memory Efficiency
- Minimal additional memory per promise (just the caller field)
- No complex sampling or trace storage required
- Efficient data structures for dependency tracking

### Runtime Efficiency
- Constant time caller setting and retrieval operations
- Efficient circular dependency detection
- No performance impact during normal operation

## Integration with Engine

The hang detector works closely with the reactive engine:
1. **Promise Creation**: Engine sets the caller field when creating promises
2. **Execution Tracking**: Promise caller information is maintained during execution
3. **Loop Detection**: Hang detector analyzes promise meta-information for circular dependencies
4. **Reporting**: Circular dependency patterns are reported for debugging

## Future Enhancements

### Advanced Pattern Recognition
- Enhanced analysis for complex multi-promise cycles
- Heuristic analysis for likely loop candidates
- Performance impact prediction

### Visualization
- Graphical representation of detected promise loops
- Interactive debugging tools
- Promise dependency mapping

## Conclusion

The Promise caller tracking approach provides an efficient, scalable solution for detecting circular dependencies in reactive systems. By enhancing the `Promise` struct with a `caller` field and leveraging the relationship between caller and dependency chain, the system can identify complex circular dependency patterns with minimal memory overhead and maximum accuracy. This approach maintains the separation of concerns where computations remain as definitions while promises handle the execution context tracking needed for effective hang detection.
            // Reconstruct complete loop pattern
        }
        seen_functions.insert(func_name.clone());
    }
}
```

## Benefits

### Memory Efficiency
- Only stores individual stack snapshots
- No need for complex dependency graphs
- Minimal memory overhead during normal operation

### Scalability
- Works with loops of arbitrary depth
- Handles multiple concurrent loops
- Scales with system complexity

### Accuracy
- Reconstructs exact loop patterns
- Identifies specific operations involved
- Provides actionable debugging information

## Usage in Reactive Systems

### Integration Points
1. **Computation Engine**: Provides real-time call stack information
2. **Hang Detector**: Performs sampling and analysis
3. **Reporting System**: Displays reconstructed loop patterns

### Example Loop Patterns Detected
- `a->b->c->d->a`: Simple 4-operation loop
- `x->c->d->y->x`: Complex loop with shared dependencies
- Nested loops with multiple entry/exit points

## Advantages Over Traditional Methods

| Method | Memory Usage | Accuracy | Scalability | Real-time Detection |
|--------|--------------|----------|-------------|-------------------|
| Dependency Graph | High | Moderate | Limited | Yes |
| Stack Sampling | Low | High | Excellent | Yes |
| Static Analysis | None | Low | Limited | No |

## Performance Considerations

### Sampling Frequency
- Default: `hang_timeout / 2` (sample twice as frequently as timeout)
- Adjust based on system responsiveness requirements
- Balance between detection speed and performance impact

### Memory Management
- Limit sample history to prevent memory bloat
- Use ring buffers for efficient sample storage
- Clear samples for completed operations

## Integration with Engine

The hang detector works closely with the reactive engine:
1. **Execution Tracking**: Engine provides call stack information during computation execution
2. **Sample Collection**: Hang detector samples the active call stacks periodically
3. **Loop Reconstruction**: Historical samples are analyzed to identify circular dependencies
4. **Reporting**: Complete loop patterns are reported for debugging

## Future Enhancements

### Advanced Pattern Recognition
- Machine learning for complex loop pattern detection
- Heuristic analysis for likely loop candidates
- Performance impact prediction

### Visualization
- Graphical representation of detected loops
- Interactive debugging tools
- Loop dependency mapping

## Conclusion

The sampling-based loop reconstruction approach provides an efficient, scalable solution for detecting circular dependencies in reactive systems. By leveraging individual stack trace samples and reconstructing the complete loop pattern over time, the system can identify complex circular dependency patterns with minimal memory overhead and maximum accuracy.