Reactive Python Trio: Fire-and-Forget Computation Model and System Features Design Document

Table of Contents
1. Introduction (#introduction)
2. System Architecture (#system-architecture)
3. Fire-and-Forget Computation Model (#fire-and-forget-computation-model)
4. Promise System and Deferred Execution (#promise-system-and-deferred-execution)
5. Promise-Level Dependency Tracking System (#promise-level-dependency-tracking-system)
6. Hang Detection and System Monitoring (#hang-detection-and-system-monitoring)
7. Periodic Computation System (#periodic-computation-system)
8. Macro System and AST Transformation (#macro-system-and-ast-transformation)
9. Advanced Features (#advanced-features)
10. System Services (#system-services)
11. Conclusion (#conclusion)

Introduction

The Reactive Python Trio library is a sophisticated reactive programming framework built on top of the Trio concurrency library. It provides a comprehensive system for reactive computations with automatic
dependency tracking, fire-and-forget execution model, and advanced features like AST macro transformation, hang detection, and periodic computation execution.

System Architecture

Core Components

The system is built around several key architectural components:

- ReactiveEngine: The main orchestrator managing the reactive store, computations, and lifecycle
- ReactiveProperty: Represents reactive state with promise-level dependency tracking
- Computation: Wraps user functions with caching, dirty state management, and execution coordination
- Promise System: Provides JavaScript-like Promise behavior with individual lifecycle management for computation results
- Engine Services: Specialized components for execution, concurrency, I/O, and lifecycle management

Service Architecture

The ReactiveEngine delegates responsibilities to specialized services:

- EngineExecutionService: Handles graph execution and computation spawning
- EngineConcurrencyService: Manages cross-thread communication and process pools
- EngineIOService: Handles I/O operations like streaming data and input binding
- EngineLifecycleService: Manages engine shutdown and cleanup operations
- GraphService: Manages the reactive computation graph
- PeriodicComputationManager: Manages periodic computations using different execution mechanisms

Fire-and-Forget Computation Model

Core Concept

The system implements a fire-and-forget computation model where computations start execution immediately when called (through the promise system) rather than when awaited. This approach provides several benefits:

1. Immediate Execution: Computations begin processing as soon as dependencies are resolved
2. Background Operation: Execution runs in background without blocking the main thread
3. Result Caching: Results are computed and cached for later retrieval
4. Promise-Level Dependency Propagation: Changes propagate automatically through promise-specific dependency tracking

Implementation Details

The fire-and-forget model is implemented through the _ComputationPromise class:

1 def _start_execution_immediately(self) -> None:
2     """Start the computation execution immediately in a background task."""
3     if not self.computation or not self._engine or self._execution_started:
4         return
5 
6     self._execution_started = True
7 
8     # Schedule the computation using the engine's scheduler
9     # This will mark the computation as pending and it will be executed
10     # when dependencies are resolved
11     try:
12         self._engine.schedule_computation(self.computation)
13 
14         # Also trigger the computation execution directly in a background task
15         # This ensures immediate execution when dependencies are ready
16         if self._engine._nursery:
17             self._engine._nursery.start_soon(
18                 self._execute_computation_task
19             )
20     except Exception as e:
21         logger.error(f"Error scheduling execution for computation '{self.computation.name}': {e}", exc_info=True)
22         self._exception = e

Execution Flow

1. Promise Creation: When a computation is called (e.g., R.my_computation()), a _ComputationPromise is created
2. Immediate Scheduling: The computation is scheduled for execution using engine.schedule_computation()
3. Background Execution: The computation runs in a background task without blocking the caller
4. Result Storage: Results are stored in the computation object when available
5. Await Resolution: When awaited, the promise returns the pre-computed result or waits if still processing

Benefits

- Performance: Computations start immediately, reducing overall latency
- Concurrency: Multiple computations can run concurrently in the background
- Responsiveness: Main thread remains responsive while computations execute
- Caching: Results are available immediately upon await if computation completed

Promise System and Deferred Execution

Promise Architecture

The _ComputationPromise class implements JavaScript-like Promise behavior with enhanced lifecycle management:

1 class _ComputationPromise(IComputationPromise[T]):
2     """JavaScript-like Promise that represents a pending computation result.
3 
4     This class implements behavior similar to JavaScript Promises for reactive computations:
5     1. Computations start immediately when called (fire-and-forget)
6     2. Only suspends execution when the result is actually needed
7     3. Caches results for subsequent accesses
8     4. Propagates errors properly when awaited
9     5. Manages individual promise lifecycle with self-removal after await
10     6. Tracks dependencies at the promise level for precise control
11     """

Key Features

1. Immediate Execution
- Promises start execution immediately upon creation
- No waiting until await is called
- Background execution ensures responsiveness

2. Result Caching
- Results are cached once computed
- Subsequent awaits return cached values
- Efficient for multiple consumers

3. Error Handling
- Comprehensive error propagation
- Fallback mechanisms with on_error_handler
- Exception groups for multiple errors

4. Chaining Support
- Pipe operator (|) for computation chaining
- then() method for JavaScript-style chaining
- Promise composition capabilities

Deferred Execution Mechanisms

The system supports multiple execution patterns:

- Immediate Fire-and-Forget: Computations start when called
- Conditional Execution: Computations execute when dependencies are resolved
- Background Execution: Computations run in Trio nursery tasks
- Isolated Execution: Computations run in separate processes when isolated

Promise-Level Dependency Tracking System

Overview

The system implements comprehensive promise-level dependency tracking to enable temporary promises to self-remove from the scheduling system after being awaited. This approach provides precise control over promise lifecycles and eliminates accumulation of used promises in the tracking system.

Core Architecture Changes

1. ReactiveProperty Class Modifications
- Replaced _dependents (computation list) with _dependent_promises (promise set)
- Updated add_dependent() to accept promises instead of computations
- Updated remove_dependent() to remove specific promises
- Updated notify_dependents() to mark specific promises dirty, not computations
- Enhanced dependency management methods to work with promise instances

2. Promise Class Enhancements
- Added _registered_properties to track which properties this promise depends on
- Added register_dependency() method to register with reactive properties
- Added unregister_dependency() method to cleanup after await
- Added _is_used flag to track if promise has been awaited
- Implemented promise-specific dirty tracking and execution logic

3. Computation Class Simplification
- Simplified dependency tracking (no need for temporary promise counting)
- Focused purely on function definition and execution coordination
- Removed temporary promise lifecycle management

4. Engine/Execution System Updates
- Updated schedule_computation() to work with promises
- Updated execution coordination to use promise instances
- Modified dependency propagation to work at promise level

Implementation Flow

Creation: await R.comp
1. Promise created with temporary flag
2. Promise registers dependencies with reactive properties
3. Promise participates in reactive system normally

Dirty Propagation: When dependency changes
1. Reactive property notifies specific dependent promises
2. Individual promises marked dirty and scheduled for execution

Usage: await promise
1. Promise executes and gets result
2. Promise unregisters itself from all dependency tracking
3. Promise no longer receives dirty notifications
4. Promise is effectively removed from scheduling system

Benefits

- Self-Removal: Promises automatically remove themselves after await
- No Rescheduling: Used temporary promises cannot be scheduled again
- Memory Efficiency: No accumulation of used promises in tracking system
- Precise Control: Each promise instance manages its own lifecycle
- Clean Semantics: True separation between computation definition and execution

### Principles of a Proper Reactive System

For a reactive system to function optimally, it must adhere to the following principles:

1.  **Dependency-Driven Scheduling**: Computations should only be scheduled for execution when their tracked dependencies explicitly change.
2.  **Explicit Execution for Dependency-Free Computations**: A computation that has no dependencies should only run when it is explicitly requested, not automatically.
3.  **Careful Initial Dirty State Handling**: The initial "dirty" state of computations must be managed meticulously to prevent unnecessary executions.

### Common Issues Leading to Excessive Execution

Two primary issues often lead to excessive computation execution counts in reactive systems:

1.  **Temporary Promises Not Fully Removed**: After being awaited, temporary promises must be completely removed from the dependency system. This prevents them from being inadvertently triggered by future dependency changes, which can lead to redundant executions.
2.  **Automatic Spawning of Dependency-Free Computations**: Computations should not be automatically scheduled if they lack changed dependencies. Re-execution should only occur when one of its tracked dependencies genuinely changes, avoiding unnecessary processing cycles.

These issues collectively contribute to an inflated execution count, indicating that the system might be:
-   Automatically scheduling computations that either have no dependencies or an unresolved dependency state.
-   Retaining temporary promises within the dependency system, causing them to be repeatedly triggered.

### Characteristics of a Properly Designed Reactive System

In a well-architected reactive system, these principles are upheld:

-   A computation with no dependencies should not be re-executed unless explicitly requested.
-   Temporary promises should be entirely removed from the reactive graph immediately after their single use.
-   Only computations whose dependencies have genuinely changed should be scheduled for re-execution.

Implementation Considerations

- System-wide changes required with phased implementation approach
- Optimized data structures and algorithms for performance
- Preservation of persistent promise functionality for backward compatibility

Hang Detection and System Monitoring

Comprehensive Hang Detection

The system implements a sophisticated hang detection mechanism with multiple approaches:

1. Traditional Trio-based Detection
- Uses Trio's task introspection for context reporting
- Monitors for hanging operations using real wall-clock time
- Provides detailed stack trace analysis

2. Periodic Computation-based Detection
- Implements hang detection as a normal periodic computation
- Allows customization of detection parameters
- Provides full-featured monitoring capabilities

Hang Detection Features

Operation Monitoring
1 def start_operation_monitor(self, operation_name: str, macro_info: dict = None) -> str:
2     """Start monitoring an expensive operation."""
3     operation_id = self._generate_operation_id()
4     start_time = self._monot_time_func()
5     self._operation_registry[operation_id] = {
6         'start_time': start_time,
7         'name': operation_name,
8         'stack_trace': get_detailed_stack_trace()[:-1],
9         'sampled_traces': [],
10         'last_sample_time': start_time,
11         'macro_info': macro_info or {},
12         'sampling_frequency': max(0.05, self._hang_timeout * 0.05)
13     }
14     return operation_id

Token-based Monitoring
- Tracks multiple Trio tokens for comprehensive coverage
- Detects timeouts in different execution contexts
- Provides source-specific analysis

Intrusive Sampling
- Performs detailed sampling when hangs are detected
- Collects multiple snapshots for pattern analysis
- Analyzes for circular dependency hints

System Monitoring Capabilities

Engine Behavior Logging
- Comprehensive logging of engine operations
- Token-specific context tracking
- Automatic cleanup to prevent memory issues

Computation Tracking
- Monitors computation start/end events
- Tracks execution patterns and dependencies
- Provides detailed behavioral analysis

Performance Monitoring
- Tracks execution times and performance metrics
- Monitors resource usage and system load
- Provides performance optimization insights

Periodic Computation System

Dual Execution Mechanisms

The system supports two distinct mechanisms for periodic execution:

1. Trio-based Execution (TRIO_SLEEP)
- Uses trio.sleep for async periodic execution
- Integrates with Trio's event loop
- Suitable for async operations and cooperative concurrency

2. Thread-based Execution (THREAD_WALLCLOCK)
- Uses real wall-clock timing in separate threads
- Provides consistent timing regardless of async load
- Suitable for operations requiring precise timing

Periodic Computation Manager

1 class PeriodicComputationManager:
2     """Manages periodic computations using either trio or thread-based mechanisms."""
3 
4     def add_periodic_computation(
5         self,
6         name: str,
7         function: Callable,
8         interval: float,
9         mechanism: PeriodicMechanism = PeriodicMechanism.TRIO_SLEEP,
10         enabled: bool = True
11     ) -> 'Computation':

Advanced Features

Flexible Configuration
- Configurable intervals and execution mechanisms
- Enable/disable controls for runtime management
- Shared global variable support

Execution Guarantees
- Proper Trio nursery integration
- Thread safety for wall-clock execution
- Graceful shutdown and cleanup

Integration with Reactive System
- Periodic computations integrate with reactive properties
- Dependency tracking for periodic operations
- Error handling and fallback mechanisms

Macro System and AST Transformation

Modern Macro Architecture

The system implements a sophisticated AST macro transformation system that replaces the legacy behavior system with pure AST expansion:

1. Template-Based Macros
- @macro_template: Function-based macro templates
- @macro_template_class: Stateful class-based macro templates
- @structure_template: AST structure generation functions

2. AST Emission System
- QUASI_QUOTE_BLOCK: Explicit AST emission command
- AST_ACCUMULATOR_BLOCK: Scope for AST accumulation
- quasi_quote_literal: Reliable AST capture for nested functions

Macro Extension System

Extension Architecture
1 reactive_python_trio/ext/
2 ├── timing/              # Time-based execution controls
3 │   ├── debounce.py      # @debounce(delay=...)
4 │   ├── throttle.py      # @throttle(rate=...)
5 │   └── cooldown.py      # @cooldown(min_delay=...)
6 ├── flow/                # Execution flow controls
7 ├── data/                # Data handling extensions
8 └── core/                # Core engine extensions

Registration and Loading
- Dynamic macro module loading
- Centralized extension registration
- Module-level registry isolation

AST Transformation Pipeline

1. Macro Detection
- Identifies macro decorators in source code
- Extracts macro arguments and parameters
- Prepares for transformation

2. Code Generation
- Generates specialized computation classes
- Creates behavior metadata
- Implements runtime functionality

3. Integration
- Registers generated code with engine
- Updates reactive store with new capabilities
- Maintains backward compatibility

Advanced Features

Reactive Collections
- ReactiveDict: Reactive dictionary with automatic dependency tracking
- ReactiveObject: Reactive object with property-level reactivity
- Dynamic Computations: Runtime computation generation based on collection changes

Error Handling and Recovery
- Fallback Values: Automatic fallback for failed computations
- Error Propagation Control: Configurable error propagation behavior
- Exception Groups: Proper handling of multiple exceptions in parallel execution
- Graceful Degradation: System continues operating despite individual failures

Performance Optimization
- Graph Execution: Execute computations in dependency order
- Parallel Execution: Execute independent computations in parallel
- Caching: Computations cache results until dependencies change
- Efficient Dependency Tracking: Automatic tracking with minimal overhead

Concurrency Management
- Process Pools: Configurable process pool management
- Cross-Thread Locks: Thread-safe access to shared resources
- Worker Offloading: Offload computations to worker threads
- Isolated Execution: Process-level isolation for CPU-intensive tasks

Snapshots and Recovery
- State Snapshots: Complete system state serialization
- State Restoration: Full state loading and recovery
- Incremental Snapshots: Change tracking and incremental updates
- Persistence: Checkpointing and recovery mechanisms

System Services

Engine Services Architecture

Execution Service
- Manages computation graph execution
- Handles parallel computation execution
- Schedules and spawns computation tasks
- Manages execution state and dependencies

Concurrency Service
- Provides cross-thread communication bridge
- Manages process pools and worker processes
- Handles isolated computation dispatching
- Manages cross-loop locks and synchronization

I/O Service
- Stream processing capabilities
- Input binding to reactive properties
- Dynamic computation creation based on data
- Data validation and processing

Lifecycle Service
- Engine startup and initialization
- Graceful shutdown procedures
- Resource cleanup and finalization
- Error handling during lifecycle events

Service Integration

Event-Driven Architecture
- Services communicate through events and callbacks
- Decoupled design enables independent development
- Service discovery and registration system

Configuration and Management
- Centralized configuration system
- Service-specific configuration options
- Dynamic service loading and unloading

Conclusion

The Reactive Python Trio system implements a sophisticated reactive programming model with a fire-and-forget computation approach that prioritizes performance, responsiveness, and developer experience. The
architecture combines several advanced features:

1. Fire-and-Forget Execution: Computations start immediately when called, providing optimal performance and responsiveness
2. Comprehensive Promise System: JavaScript-like promises with advanced chaining and error handling
3. Robust Hang Detection: Multi-layered hang detection with detailed analysis and reporting
4. Flexible Periodic Execution: Dual mechanism support for precise timing requirements
5. Modern Macro System: Pure AST transformation-based macros with extensible architecture
6. Advanced Service Architecture: Specialized services for different concerns with clean separation
7. Promise-Level Dependency Tracking: Fine-grained dependency management with automatic cleanup

The system is designed for high-performance reactive applications with automatic dependency tracking, sophisticated error handling, and comprehensive monitoring capabilities. The modular architecture allows for
extensive customization while maintaining a clean and intuitive API for developers.

Key strengths include:
- Immediate execution with background processing
- Sophisticated AST macro system for extensibility
- Comprehensive monitoring and debugging capabilities
- Robust error handling and recovery mechanisms
- Flexible concurrency and isolation options
- Efficient promise-level dependency tracking with automatic cleanup
