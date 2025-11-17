# Rust Reactive System - Lean Starting Point

## Core Design Philosophy

A lean, idiomatic Rust implementation that embraces ownership, async/await, and trait-based extensibility while preserving the core reactive concepts from the Python version.

## Core Architecture (Lean & Rustified)

### 1. Reactive Engine (Minimal Core)

```rust
use std::sync::Arc;
use tokio::sync::{RwLock, broadcast};
use std::collections::HashMap;

pub struct ReactiveEngine {
    properties: Arc<RwLock<HashMap<String, Box<dyn Any + Send + Sync>>>>,
    computations: Arc<RwLock<HashMap<String, Arc<dyn Computation>>>>,
    shutdown_tx: broadcast::Sender<()>,
}

impl ReactiveEngine {
    pub fn new() -> Self {
        Self {
            properties: Arc::new(RwLock::new(HashMap::new())),
            computations: Arc::new(RwLock::new(HashMap::new())),
            shutdown_tx: broadcast::channel(1).0,
        }
    }
    
    pub fn define_property<T: Clone + Send + Sync + 'static>(&self, name: &str, value: T) -> ReactiveProperty<T> {
        let prop = ReactiveProperty::new(name.to_string(), value, self.clone());
        self.properties.write().await.insert(name.to_string(), Box::new(value));
        prop
    }
    
    pub fn define_computation<F, Fut, T>(&self, name: &str, f: F) -> ComputationHandle<T>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = T> + Send + 'static,
        T: Clone + Send + Sync + 'static,
    {
        let computation = Computation::new(f);
        let handle = ComputationHandle::new(computation, self.clone());
        self.computations.write().await.insert(name.to_string(), Box::new(handle.clone()));
        handle
    }
}
```

### 2. Reactive Property (Ownership-Focused)

```rust
use std::sync::Arc;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

pub struct ReactiveProperty<T> {
    value: Arc<RwLock<T>>,
    dependents: Arc<RwLock<HashSet<Weak<Promise>>>>,
    dirty: Arc<AtomicBool>,
}

impl<T: Clone + Send + Sync> ReactiveProperty<T> {
    pub fn new(name: String, initial: T, engine: ReactiveEngine) -> Self {
        Self {
            value: Arc::new(RwLock::new(initial)),
            dependents: Arc::new(RwLock::new(HashSet::new())),
            dirty: Arc::new(AtomicBool::new(false)),
        }
    }
    
    pub async fn get(&self) -> T {
        self.value.read().await.clone()
    }
    
    pub async fn set(&self, new_value: T) {
        *self.value.write().await = new_value;
        self.dirty.store(true, Ordering::Relaxed);
        self.notify_dependents().await;
    }
    
    pub async fn subscribe(&self, promise: &Promise) {
        self.dependents.write().await.insert(Arc::downgrade(&promise.inner));
    }
    
    async fn notify_dependents(&self) {
        let dependents = self.dependents.read().await.clone();
        for weak_promise in dependents {
            if let Some(promise) = weak_promise.upgrade() {
                promise.mark_dirty();
            }
        }
    }
}
```

### 3. Promise (Idiomatic Async)

```rust
use std::future::Future;
use std::pin::Pin;

pub struct Promise<T> {
    inner: Arc<PromiseInner<T>>,
}

struct PromiseInner<T> {
    computation: Arc<dyn Computation<Output = T>>,
    result: Arc<RwLock<Option<T>>>,
    ready: Arc<tokio::sync::Notify>,
    dirty: Arc<AtomicBool>,
    used: Arc<AtomicBool>,
}

impl<T: Clone + Send + Sync + 'static> Promise<T> {
    pub fn new(computation: Arc<dyn Computation<Output = T>>) -> Self {
        let inner = Arc::new(PromiseInner {
            computation,
            result: Arc::new(RwLock::new(None)),
            ready: Arc::new(tokio::sync::Notify::new()),
            dirty: Arc::new(AtomicBool::new(true)),
            used: Arc::new(AtomicBool::new(false)),
        });
        
        // Fire-and-forget execution
        let inner_clone = inner.clone();
        tokio::spawn(async move {
            let result = inner_clone.computation.execute().await;
            *inner_clone.result.write().await = Some(result);
            inner_clone.dirty.store(false, Ordering::Relaxed);
            inner_clone.ready.notify_waiters();
        });
        
        Self { inner }
    }
    
    pub async fn await_result(&self) -> T {
        self.inner.used.store(true, Ordering::Relaxed);
        
        if self.inner.dirty.load(Ordering::Relaxed) {
            self.inner.ready.notified().await;
        }
        
        self.inner.result.read().await.clone().unwrap()
    }
}

impl<T> Future for Promise<T> {
    type Output = T;
    
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Implementation for async await
        Poll::Pending
    }
}
```

### 4. Computation (Trait-Based)

```rust
use std::future::Future;

pub trait Computation: Send + Sync {
    type Output: Send + Sync;
    fn execute(&self) -> Pin<Box<dyn Future<Output = Self::Output> + Send>>;
}

pub struct AsyncComputation<F, Fut, T>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = T> + Send,
    T: Send + Sync,
{
    func: Arc<F>,
}

impl<F, Fut, T> AsyncComputation<F, Fut, T>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = T> + Send + 'static,
    T: Send + Sync + 'static,
{
    pub fn new(func: F) -> Self {
        Self { func: Arc::new(func) }
    }
}

impl<F, Fut, T> Computation for AsyncComputation<F, Fut, T>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = T> + Send + 'static,
    T: Send + Sync + 'static,
{
    type Output = T;
    
    fn execute(&self) -> Pin<Box<dyn Future<Output = Self::Output> + Send>> {
        Box::pin((self.func)())
    }
}
```

## Lean Implementation Strategy

### 1. Minimal Core (100 LOC)
- ReactiveEngine with properties and computations
- Basic ReactiveProperty with get/set
- Simple Promise with fire-and-forget execution
- Trait-based Computation system

### 2. Extensibility Points
```rust
// Extension traits for additional functionality
pub trait ReactiveExt {
    type Error;
    fn with_periodic<F>(&self, interval: Duration, f: F) -> Result<(), Self::Error>
    where
        F: Fn() -> Box<dyn Future<Output = ()> + Send> + Send + Sync + 'static;
    
    fn with_validation<F, T>(&self, property: &str, validator: F) -> Result<(), Self::Error>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
        T: Send + Sync;
}

// Async traits for macro system
#[async_trait]
pub trait Macro: Send + Sync {
    async fn transform(&self, input: &str) -> Result<String, MacroError>;
}
```

### 3. Idiomatic Rust Patterns

**Generics over Type Erasure:**
```rust
// Instead of trait objects everywhere, use generics where possible
pub struct TypedReactiveProperty<T> {
    value: Arc<RwLock<T>>,
    // Type-specific logic instead of Any
}
```

**Builder Pattern:**
```rust
pub struct ReactiveEngineBuilder {
    properties: HashMap<String, Box<dyn Any + Send + Sync>>,
    // ... configurations
}

impl ReactiveEngineBuilder {
    pub fn with_property<T: Clone + Send + Sync + 'static>(mut self, name: &str, value: T) -> Self {
        self.properties.insert(name.to_string(), Box::new(value));
        self
    }
    
    pub fn build(self) -> ReactiveEngine {
        // Build engine
        todo!()
    }
}
```

**Zero-Cost Abstractions:**
- Use enums instead of trait objects when possible
- Leverage const generics for compile-time optimizations
- Use `Pin<Box<dyn Future>>` only where necessary

## Extensibility Architecture

### 1. Plugin System
```rust
pub trait ReactivePlugin: Send + Sync {
    fn init(&self, engine: &ReactiveEngine) -> Result<(), ReactiveError>;
    fn name(&self) -> &'static str;
}

// Periodic computation plugin
pub struct PeriodicPlugin;

impl ReactivePlugin for PeriodicPlugin {
    fn init(&self, engine: &ReactiveEngine) -> Result<(), ReactiveError> {
        // Add periodic functionality to engine
        Ok(())
    }
    
    fn name(&self) -> &'static str { "periodic" }
}
```

### 2. Macro System (Compile-time)
```rust
// Procedural macros for reactive transformations
#[proc_macro_attribute]
pub fn reactive(_args: TokenStream, input: TokenStream) -> TokenStream {
    // Transform regular functions into reactive computations
    input
}

#[proc_macro]
pub fn reactive_dict(input: TokenStream) -> TokenStream {
    // Generate reactive dictionary code
    input
}
```

## Memory Efficiency

### 1. Ownership Patterns
- Use `Arc` only where shared ownership is needed
- Prefer stack allocation for small, temporary data
- Use `SmallVec` for collections that rarely grow large

### 2. Zero-Cost Abstractions
```rust
// Use enums instead of trait objects when possible
pub enum ComputationType<T> {
    Async(Pin<Box<dyn Future<Output = T> + Send>>),
    Sync(Box<dyn Fn() -> T + Send + Sync>),
}
```

### 3. Async Optimization
- Use `tokio::sync::OnceCell` for lazy initialization
- Use `tokio::sync::Semaphore` for resource limiting
- Prefer `RwLock` over `Mutex` for read-heavy workloads

## Starting Implementation

1. **Core Engine** (50 LOC) - Basic property/computation management
2. **Reactive Property** (30 LOC) - Get/set with simple dependency tracking  
3. **Simple Computation** (20 LOC) - Basic async execution
4. **Promise** (40 LOC) - Fire-and-forget with await

Total: ~140 LOC for minimal viable system that can be extended with all features.

This approach provides:
- **Lean**: Minimal core with clear extension points
- **Rustified**: Uses idiomatic Rust patterns (ownership, traits, async)
- **Extensible**: Plugin system and trait-based architecture for all Python features
- **Efficient**: Zero-cost abstractions where possible, optimized data structures