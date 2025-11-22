# Hang Detection Test Cases

## Test Case 1: Simple Circular Dependency
**Description**: Creates a simple circular dependency between two reactive properties to trigger a hang.

**Setup**:
- Property A depends on Property B
- Property B depends on Property A
- Both properties are defined as reactive computations

**Expected Behavior**: 
- Hang detector should identify the circular dependency
- Generate a report showing A->B->A chain
- Report should include computation IDs and execution times

**Code**:
```rust
// Create circular dependency: A depends on B, B depends on A
let prop_a = engine.define_property("prop_a", 0i32);
let prop_b = engine.define_property("prop_b", 0i32);

let comp_a = Computation::new("comp_a", {
    move || {
        Box::pin(async move {
            // This will try to get prop_b which depends on prop_a - circular!
            let b_val = prop_b.get_value();  // This creates the cycle
            Ok(anyvalue_from(b_val + 1))
        })
    }
}, None, true);

let comp_b = Computation::new("comp_b", {
    move || {
        Box::pin(async move {
            let a_val = prop_a.get_value();  // This creates the cycle back to A
            Ok(anyvalue_from(a_val + 1))
        })
    }
}, None, true);

engine.define_computation(comp_a);
engine.define_computation(comp_b);
```

## Test Case 2: Complex Chain Circular Dependency
**Description**: Creates a longer chain of dependencies that forms a circular loop.

**Setup**:
- Property A depends on Property B
- Property B depends on Property C  
- Property C depends on Property D
- Property D depends back on Property A

**Expected Behavior**:
- Hang detector should identify the 4-computation circular chain
- Report should show A->B->C->D->A dependency chain
- Generate detailed analysis of the circular reference

## Test Case 3: Self-Referencing Computation
**Description**: Creates a computation that directly references itself.

**Setup**:
- Single computation that depends on its own output

**Expected Behavior**:
- Hang detector should identify self-referencing pattern
- Report should clearly indicate the self-reference
- Flag as highest severity hang

## Test Case 4: Indirect Circular Dependency via Intermediate Properties
**Description**: Creates circular dependency through intermediate properties.

**Setup**:
- Property A depends on intermediate I
- Intermediate I depends on Property B  
- Property B depends on Property A directly or indirectly

**Expected Behavior**:
- Hang detector should trace through intermediate properties
- Identify the full circular dependency chain
- Report should show the complete path A->I->B->A

## Test Case 5: Conditional Circular Dependency
**Description**: Creates a circular dependency that only occurs under certain conditions.

**Setup**:
- Conditional logic that creates circular dependency when condition is true
- Normal flow when condition is false

**Expected Behavior**:
- Hang detector should identify conditional hang patterns
- Report should include condition that triggers the hang
- Monitor for condition changes that create/clear hangs

## Test Case 6: DSL-Specific Circular Dependencies
**Description**: Creates circular dependencies between different DSLs.

**Setup**:
- JavaScript computation depends on Python property
- Python property depends on Lua computation
- Lua computation depends back on JavaScript property

**Expected Behavior**:
- Cross-DSL hang detection should identify the circular flow
- Report should show DSL boundaries in the dependency chain
- Identify potential integration issues between DSLs

## Test Case 7: Timing-Dependent Circular Dependency
**Description**: Creates a circular dependency that manifests only under specific timing conditions.

**Setup**:
- Multiple asynchronous computations with timing-sensitive dependencies
- Race conditions that create temporary circular dependencies

**Expected Behavior**:
- Hang detector should identify timing-based hangs
- Report should include timing information and race conditions
- Flag as intermittent hang pattern

## Test Case 8: Resource-Starvation Hang
**Description**: Creates a scenario where computations compete for resources, leading to potential deadlock.

**Setup**:
- Multiple computations competing for limited resources
- Resource acquisition patterns that could lead to deadlock
- Shared reactive properties with complex access patterns

**Expected Behavior**:
- Hang detector should identify resource contention patterns
- Report should highlight competing resource access
- Suggest resource management improvements

## Testing Methodology

### Validation Steps:
1. **Setup**: Create each test case with known circular dependency
2. **Activation**: Trigger the dependency chain to start the hang
3. **Monitoring**: Activate hang detector with appropriate timeout
4. **Detection**: Wait for hang detector to identify the issue
5. **Verification**: Validate the generated report contains correct information
6. **Cleanup**: Properly terminate test and clear resources

### Success Criteria:
- Hang detector identifies the circular dependency within timeout
- Generated report contains accurate dependency chain
- Report provides meaningful debugging information
- System remains stable during detection
- No false positives in normal operation

### Performance Metrics:
- Detection time: Time from hang start to detection
- Accuracy: Correct identification of dependency chains
- Overhead: Performance impact of hang detection
- False positive rate: Non-hang scenarios incorrectly flagged

These test cases will thoroughly validate the hang detection system's ability to identify various circular dependency patterns and generate meaningful debugging reports.