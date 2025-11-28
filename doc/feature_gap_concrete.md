Concrete Analysis of Feature Gaps Between Rust Implementation and Python DSL Requirements

1. Python AST Transformation & Macro System

Rust Implementation:
- Basic PythonRuntime::execute_code() that compiles Python code to bytecode
- No AST transformation capabilities
- No macro registration system
- No code rewriting of decorators like @history(maxlen=5)

Python DSL Requirements:
- @history(maxlen=5) decorator that transforms function to create both computation and history accessor
- @analyze(source="R.values", tool="slope", window=5) that transforms body to history_metric.get_slope(window=5)
- AST pattern matching to find R.value references and create dependency graphs
- Code injection for @engine.computation decorator during macro expansion

Code Gap:
1 // Rust: No AST transformation
2 impl PythonRuntime {
3     pub async fn execute_code(&self, code: &str) -> Result<DSLValue, anyhow::Error> {
4         // Just compiles and executes, no transformation
5     }
6 }

2. Python Reactive Value Infrastructure

Rust Implementation:
- Basic property access through R.prop_name = value and await R.prop_name()
- No Python ReactiveValue or ComputedValue class implementations

Python DSL Requirements:
1 # Python DSL needs this infrastructure:
2 class ReactiveValue:
3     def __init__(self, name, initial_value=None):
4         self._name = name
5         self._value = initial_value
6         self._subscribers = []
7         self._computed_by = set()  # Track computations that depend on this value
8 
9     def subscribe(self, callback):
10         self._subscribers.append(callback)
11 
12 class ComputedValue:
13     def __init__(self, compute_fn, dependencies=None):
14         self._compute_fn = compute_fn
15         self._value = None
16         self._subscribers = []
17         self._dependencies = dependencies or []
18         self._dirty = True
19 
20     def _evaluate(self):
21         # Track dependencies during execution
22         global _current_scope
23         if _current_scope:
24             _current_scope.track(self)
25         result = self._compute_fn()
26         self._value = result
27         self._dirty = False
28         return result

Code Gap:
- No _current_scope tracking in Rust/Python bridge
- No dependency tracking during Python computation execution
- No subscription system in Python DSL

3. Advanced Snapshot System with Promise States

Rust Implementation:
- Basic snapshot in reactive_trio crate only captures property values and computation results
- No promise state information (pending/fulfilled/rejected)
- No context state capture
- No enhanced metadata

Python DSL Requirements:
1 # Python needs enhanced snapshot data with:
2 class EnhancedSnapshotData:
3     def __init__(self, properties, computations, promise_states, context_state,
4                  computation_source_codes, computation_decorator_metadata,
5                  active_properties, metadata):
6         self.properties = properties
7         self.computations = computations
8         self.promise_states = promise_states  # SerializablePromiseState objects
9         self.context_state = context_state    # SerializableContextState
10         self.computation_source_codes = computation_source_codes
11         self.computation_decorator_metadata = computation_decorator_metadata
12         self.active_properties = active_properties
13         self.metadata = metadata
14 
15 class SerializablePromiseState:
16     def __init__(self, computation_name, state, result, exception, awaited,
17                  created_at, completion_time):
18         self.computation_name = computation_name
19         self.state = state  # "pending", "fulfilled", "rejected", "cancelled"
20         self.result = result
21         self.exception = exception
22         self.awaited = awaited
23         self.created_at = created_at
24         self.completion_time = completion_time

Code Gap:
1 // Rust: Only basic snapshot
2 pub fn create_snapshot(engine: Arc<ReactiveEngine>) -> SnapshotData {
3     let mut snapshot = SnapshotData::new();
4     // Only captures basic properties and computation results
5     for (name, prop) in engine.get_properties() {
6         snapshot.properties.insert(name, prop.to_json_serializable());
7     }
8     // No promise states, no context states, no enhanced metadata
9     snapshot
10 }

4. Nested Function Source Code Extraction

Rust Implementation:
- Uses inspect.getsource() which fails for nested functions
- No AST-based source code extraction for functions without file locations
- No fallback for functions created by exec()

Python DSL Requirements:
1 # Need to handle functions like:
2 def create_computation():
3     async def nested_func():
4         return await R.input_value * 2
5     return nested_func
6 
7 nested_func = create_computation()
8 # This function can't be inspected with inspect.getsource()

Code Gap:
- No define_computation_with_auto_source function in Rust bridge
- No source code extraction for dynamically created functions
- No AST-based source reconstruction

5. Python-Style Macro Expansion System

Rust Implementation:
- Python code execution through RustPython VM
- No macro expansion system accessible from Python

Python DSL Requirements:
1 # Python needs:
2 from py_ast_templates import MacroExpander
3 from py_ast_templates.registry import create_isolated_registry, registry_context
4 
5 # Registry system for macro definitions
6 registry = create_isolated_registry("test_history")
7 registry.register_template("history", history_macro)
8 
9 # Macro expansion during decorator application
10 with registry_context(registry):
11     expanded_code, _ = MacroExpander(macro_registry=registry).expand_macros(source_code)

Code Gap:
1 // No macro system in Rust bridge
2 pub struct PythonRuntime {
3     // Missing macro registry and expansion capabilities
4     macro_registry: Option<MacroRegistry>, // This doesn't exist
5     // ...
6 }

6. History Metric Analysis Methods

Rust Implementation:
- Basic property/computation tracking in Rust
- No Python-accessible statistical methods

Python DSL Requirements:
1 # Python HistoryMetric needs methods:
2 class HistoryMetric:
3     def get_slope(self, window=None):
4         """Calculate slope over time window"""
5         # Linear regression on timestamps and values
6 
7     def get_variance(self, window=None):
8         """Calculate variance of values in window"""
9         # Statistical variance calculation
10 
11     def get_sum(self, window=None):
12         """Sum of values in window"""
13         # Sum calculation
14 
15     def get_min(self, window=None):
16         """Minimum value in window"""
17         # Minimum calculation
18 
19     def get_max(self, window=None):
20         """Maximum value in window"""
21         # Maximum calculation
22 
23     def get_stats(self, window=None):
24         """Get all statistical values"""
25         # Mean, std, variance, etc.

Code Gap:
- No statistical methods exposed to Python
- No time-series analysis capabilities in Python DSL

7. Python Reactive Property/Computation API

Rust Implementation:
- Basic property access through define_property() and get_property()
- Limited Python-facing API

Python DSL Requirements:
1 # Python needs full reactive API:
2 R.input_value = 42  # Property definition
3 result = await R.input_value  # Property access
4 result = await R.computation_name()  # Computation execution
5 
6 # With dependency tracking:
7 async def my_computation():
8     # This should automatically track dependencies on R.input_value
9     value = await R.input_value
10     return value * 2

Code Gap:
1 // Limited API in Rust bridge
2 impl PythonRuntime {
3     pub async fn get_property(&self, name: &str) -> Result<DSLPropertyRef, anyhow::Error> {
4         // Basic property access, no dependency tracking during Python execution
5     }
6 
7     pub async fn define_computation(&self, name: &str, code: &str, dependencies: Vec<String>)
8         -> Result<DSLComputationRef, anyhow::Error> {
9         // Dependencies must be manually specified, not auto-tracked
10     }
11 }

8. Python Context Management and Scope Tracking

Rust Implementation:
- No Python context variable tracking
- No _current_scope system for dependency tracking

Python DSL Requirements:
1 # Python needs scope tracking:
2 _current_scope = ContextVar("current_scope", default=None)
3 
4 class ReactiveScope:
5     def __init__(self):
6         self.tracked = []
7 
8     def track(self, reactive_value):
9         """Track a reactive value as a dependency"""
10         if reactive_value not in self.tracked:
11             self.tracked.append(reactive_value)
12 
13 # During computation execution:
14 async def execute_computation():
15     token = _current_scope.set(ReactiveScope())
16     try:
17         result = await computation_fn()
18         # Dependencies are tracked in _current_scope.get()
19         dependencies = _current_scope.get().tracked
20         return result, dependencies
21     finally:
22         _current_scope.reset(token)

Code Gap:
- No scope tracking in Rust Python execution
- No automatic dependency tracking during Python computation execution
- No context variable system for Python code

✦ These are the concrete, specific technical gaps between what the Rust library provides and what the Python DSL tests require. Each gap represents a specific
missing functionality that prevents the Python DSL from operating as intended.
