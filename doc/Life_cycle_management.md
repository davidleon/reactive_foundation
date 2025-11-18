# Reactive Promise Lifecycle Management Documentation (v2.0)

## Overview

This document outlines the sophisticated lifecycle management system for reactive promises in the `reactive_trio` framework. The system creates a **"Trident Model"** of memory management, distinguishing between Sources, Transformers, and Sinks to ensure optimal memory usage, glitch-free propagation, and safe "fire-and-forget" execution.

## Core Concepts

### 1\. Node Categories (The Trident Model)

To prevent race conditions and "spawn-and-die" errors, nodes are categorized into three tiers with distinct behaviors:

  * **Sources (Roots):** Origin points (e.g., User Input, Sockets). Explicitly persistent until closed.
  * **Transformers (Intermediate):** Pure logic nodes (`map`, `filter`). Ephemeral; they exist only to serve dependents.
  * **Sinks (Terminal Nodes):** Side-effect nodes (DB Write, Logging). Self-sustaining while executing; they anchor the upstream chain.

### 2\. Promise States

  * **Active/Dirty:** Computation complete, but value **not yet propagated** to dependents. (Cannot be recycled).
  * **Active/Clean:** Value propagated. Resting state.
  * **Executing:** Currently running internal logic or async payload.
  * **Recycled:** Memory freed, detached from graph.

### 3\. Propagation Consistency

  * **Glitch Freedom:** The system employs a **Propagation Manager** to ensure a node only executes when *all* its changed dependencies have settled (solving the Diamond Problem).

## Lifecycle Management Rules

### 1\. The "Unconsumed State" Rule (Fixes "Spawn & Die")

A promise **cannot** be recycled if it is "Dirty."

  * Even if `active_descendant_count == 0`, if a node holds a new value that has not been read or acknowledged by the system, it remains alive.
  * This prevents the race condition where a root calculates a value and dies before the reactive engine can propagate it.

### 2\. Ancestor Recycling Policy (Transformers)

  * **Rule:** `Recycle IF (Descendants == 0) AND (State == Clean)`.
  * When all downstream dependents complete or detach, the ancestor checks its state. If the state is propagated, the ancestor recycles itself to free memory.

### 3\. Terminal Node Anchoring (Sinks)

  * **Rule:** `Keep Alive IF (Upstream == Active) OR (Action == Pending)`.
  * Terminal nodes act as their own dependents during execution.
  * They explicitly "anchor" the upstream chain while performing side effects, preventing premature cleanup during async operations.

## API Reference

### Common Trait: `ReactiveNode`

All nodes share basic identity and graph traversal methods.

```rust
trait ReactiveNode {
    /// Returns a scoped handle. Node stays persistent as long as handle exists.
    fn keep_alive(&self) -> KeepAliveHandle;
    
    /// Checks if the node has unpropagated changes.
    fn is_dirty(&self) -> bool;
}
```

### Intermediate Nodes (Transformers)

Standard reactive operators.

```rust
impl<T> Promise<T> {
    /// Standard reactive chaining
    fn map<U, F>(self, f: F) -> Promise<U>;
    
    /// Explicitly mark this chain as a Side Effect (Terminal)
    /// Returns a TerminalNode, not a standard Promise.
    fn sink<F>(self, action: F) -> TerminalNode;
}
```

### Terminal Nodes (Sinks)

Nodes designed for "Fire and Forget" side effects.

```rust
impl TerminalNode {
    /// Activates the side effect. 
    /// The node self-sustains until the action completes.
    fn fire_and_forget(self) -> ErrorHandle;
    
    /// Standard await that returns the result of the side effect
    fn await_completion(&self) -> Result<(), ReactiveError>;
}
```

## Usage Patterns

### 1\. The RAII Pattern (Replacing Manual Flags)

Instead of `make_persistent()`, use scoped handles to prevent leaks.

```rust
{
    // Root is kept alive by the `_guard`
    let root = create_computation();
    let _guard = root.keep_alive(); 

    // Build chain
    let derived = root.map(|x| x * 2);
    
    // Do work...
} // _guard drops -> root checks dependent count -> 0 -> Recycles automatically
```

### 2\. Safe Fire-and-Forget (Terminal Nodes)

Using a Terminal Node ensures the chain stays alive during execution without manual intervention.

```rust
// 1. Create Chain
let data_stream = source.map(|x| complex_transform(x));

// 2. Attach Side Effect (Sink)
// The `.sink` creates a TerminalNode.
let db_writer = data_stream.sink(|data| {
    database.write(data) // Returns a Future
});

// 3. Fire
// The system anchors 'db_writer'. 
// 'db_writer' anchors 'data_stream'.
// 'data_stream' anchors 'source'.
// Once write completes, anchors release from bottom-up.
let _err_handle = db_writer.fire_and_forget();
```

## Advanced Lifecycle Logic

### The Cleanup Algorithm

When a node receives a "Dependent Detached" signal or completes execution:

```python
function check_recycle_eligibility(node):
    # 1. Check External Holds
    if node.has_active_keep_alive_handles():
        return False

    # 2. Check Downstream
    if node.active_descendant_count > 0:
        return False

    # 3. Check Internal State (The "Unconsumed" Fix)
    if node.is_dirty():
        return False # Value exists but hasn't been read yet

    # 4. Check Terminal State (For Sinks)
    if node.is_terminal() and node.action_is_pending():
        return False # Still writing to DB/Network

    # 5. Safe to Recycle
    node.recycle()
    node.parent.decrement_dependent_count() # Propagate up
    check_recycle_eligibility(node.parent)
    return True
```

### Dependency Chain & Glitch Freedom

  * **Topological Id:** Each node stores a `rank`. A node can only process if all input nodes with `rank < self.rank` are stable.
  * **Atomic Counting:** Reference counting remains thread-safe using `AtomicUsize`.

## Error Handling in Fire-and-Forget

Since terminal nodes may run effectively "detached," errors must be captured via a specialized channel.

  * **`ErrorHandle`:** Returned by `fire_and_forget()`. Allows the user to subscribe to errors that occur in the background.
  * **Panic Safety:** If a generic computation panics, the graph marks the subtree as "Poisoned" and notifies the `ErrorHandle`.

## Design Philosophy

1.  **Consumption Tracking:** Memory is freed only when data is both *computed* AND *consumed*.
2.  **Structural Safety:** RAII (Handles) over Manual Management (Flags).
3.  **Explicit Intent:** Distinguishing "Transformers" (data flow) from "Sinks" (actions) prevents logic errors.
4.  **Glitch Freedom:** Guaranteed consistency of state before side effects execute.

## Potential Improvements

  * **Visual Debugger:** Highlight "Dirty" nodes that are preventing recycling.
  * **Backpressure:** Allow Sinks to signal upstream to pause generation if the side-effect is slow.
  * **Priority Queues:** Allow Terminal Nodes to have priority execution tiers (e.g., UI updates \> Analytics logging).