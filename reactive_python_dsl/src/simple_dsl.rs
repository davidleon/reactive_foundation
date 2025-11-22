use std::sync::Arc;
use reactive_trio::{ReactiveEngine, ReactiveProperty};
use tokio;

// Simplified version that demonstrates the concept without full RustPython integration
pub struct SimplePythonReactiveDSL {
    engine: Arc<ReactiveEngine>,
}

impl SimplePythonReactiveDSL {
    pub fn new(engine: Arc<ReactiveEngine>) -> Self {
        Self { engine }
    }
    
    /// Execute Python-like reactive code
    pub async fn execute_reactive_code(&self, code_description: &str) {
        match code_description {
            "create input_a=5" => {
                let prop: Arc<ReactiveProperty<i32>> = self.engine.r().input(5);
                println!("Created reactive property input_a with value: {}", prop.get_value());
            },
            "create input_b=3" => {
                let prop: Arc<ReactiveProperty<i32>> = self.engine.r().input(3);
                println!("Created reactive property input_b with value: {}", prop.get_value());
            },
            "add_computation" => {
                // Create reactive properties
                let input_a: Arc<ReactiveProperty<i32>> = self.engine.r().input(5);
                let input_b: Arc<ReactiveProperty<i32>> = self.engine.r().input(3);
                
                // Create a computation that adds them
                let result = input_a.map(|a| input_b.map(move |b| a + b));
                
                // Wait for the computation to complete
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                
                println!("Result of addition: {}", result.get_value());
            },
            _ => println!("Unknown command: {}", code_description),
        }
    }
    
    pub fn engine(&self) -> &Arc<ReactiveEngine> {
        &self.engine
    }
}

#[tokio::test]
async fn test_simple_dsl() {
    let engine = Arc::new(ReactiveEngine::new_arc());
    let dsl = SimplePythonReactiveDSL::new(engine);
    
    // Test reactive property creation
    dsl.execute_reactive_code("create input_a=5").await;
    dsl.execute_reactive_code("create input_b=3").await;
    dsl.execute_reactive_code("add_computation").await;
    
    println!("Simple Python reactive DSL example completed!");
}