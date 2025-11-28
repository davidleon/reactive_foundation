Universal Plan for All DSLs: Critical Infrastructure Exposure

1. Hang Detection (Universal - Rust Engine Side)

Current Status:
- Hang detection is already implemented in reactive_trio crate at Rust engine level
- Available through reactive_dsl_traits trait system
- All DSLs can access this via the common reactive engine

Implementation:
1 // All DSLs already inherit hang detection through:
2 pub trait DSLReactiveProperty {
3     // Properties are automatically tracked by engine's hang detector
4 }
5 
6 pub trait DSLReactiveComputation {
7     // Computations are automatically tracked by engine's hang detector  
8 }

Universal Exposure:
1 # Python, JavaScript, Lua DSLs all get:
2 R.property_name.hang_timeout = 5.0  # Configurable timeout
3 await R.computation_name.check_hang()  # Explicit hang check

2. Computation Lifecycle Management (Universal)

Current Rust Infrastructure:
1 pub trait DSLReactiveComputation {
2     fn is_dirty(&self) -> bool;           // Already available
3     async fn mark_dirty(&self);           // Already available  
4     fn get_result(&self) -> Option<DSLValue>;  // Needs implementation
5     fn get_exception(&self) -> Option<String>; // Needs implementation
6 }

Universal DSL Exposure:
1 # All DSLs should get:
2 await R.computation.mark_dirty()                    # Mark as needing re-computation
3 is_dirty = R.computation.is_dirty()                 # Check dirty state
4 result = R.computation.get_result()                 # Get cached result
5 exception = R.computation.get_exception()           # Get last exception

3. Subscription System (on_change) (Universal)

Current Rust Infrastructure:
1 pub trait DSLReactiveProperty {
2     async fn subscribe(&self, callback: Callback) -> Result<(), Error>;  // Already available
3 }

Universal DSL Exposure:
1 # All DSLs should get:
2 R.property.subscribe(lambda new_val, old_val: handler(new_val, old_val))  # Universal subscription
3 R.property.on_change(lambda val: handler(val))                            # Alternative syntax
4 R.computation.on_change(lambda result: handler(result))                   # For computations

4. Dynamic Topology Management (Universal)

Current Rust Capabilities:
1 pub trait DSLRuntime {
2     // All runtimes should support:
3     async fn swap_dependencies(&self, from_prop: &str, to_prop: &str) -> Result<(), Error>;
4     async fn bind_input(&self, property: &str, source: DataSource) -> Result<(), Error>;
5     async fn rebind_computation(&self, computation: &str, new_dependencies: Vec<String>) -> Result<(), Error>;
6 }

Universal DSL Exposure:
1 # All DSLs should get:
2 R.swap_dependents('prop_a', 'prop_b')           # Rebind all dependents
3 await R.bind_input('property_name', source)     # Dynamic input binding
4 R.rebind_computation('comp_name', ['new_prop']) # Change computation dependencies

Implementation Strategy

Phase 1: Core Infrastructure (All DSLs)
1 // Enhance DSL traits to expose lifecycle methods:
2 #[async_trait]
3 pub trait DSLReactiveComputation {
4     // ... existing methods ...
5 
6     // Add lifecycle methods:
7     fn is_dirty(&self) -> bool;
8     async fn mark_dirty(&self) -> Result<(), anyhow::Error>;
9     fn get_result(&self) -> Result<DSLValue, anyhow::Error>;
10     fn get_exception(&self) -> Result<Option<String>, anyhow::Error>;
11     fn get_dependencies(&self) -> Vec<String>;
12     fn get_dependents(&self) -> Vec<String>;
13 }

Phase 2: Subscription Enhancement (All DSLs)
1 #[async_trait]
2 pub trait DSLReactiveProperty {
3     // ... existing methods ...
4 
5     // Enhanced subscription:
6     async fn subscribe_with_context(
7         &self,
8         callback: Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>
9     ) -> Result<(), anyhow::Error>;
10 
11     async fn unsubscribe(&self, callback_id: usize) -> Result<(), anyhow::Error>;
12 }

Phase 3: Topology Management (All DSLs)
1 #[async_trait]
2 pub trait DSLRuntime {
3     // ... existing methods ...
4 
5     // Add topology methods:
6     async fn swap_dependencies(
7         &self,
8         old_property: &str,
9         new_property: &str
10     ) -> Result<(), anyhow::Error>;
11 
12     async fn bind_input_stream(
13         &self,
14         property_name: &str,
15         data_source: Box<dyn DataSource>
16     ) -> Result<(), anyhow::Error>;
17 
18     async fn rebind_computation(
19         &self,
20         computation_name: &str,
21         new_dependencies: &[String]
22     ) -> Result<(), anyhow::Error>;
23 }

Universal DSL Implementation:

Each DSL should implement the enhanced traits:

Python DSL: Already has PythonRuntime - enhance it
JavaScript DSL: Implement in reactive_javascript_dsl
Lua DSL: Implement in reactive_lua_dsl
Other DSLs: Follow same pattern
