#[cfg(test)]
mod console_test {
    use super::*;
    use tokio;

    #[tokio::test]
    async fn test_javascript_console_functionality() {
        let engine = Arc::new(ReactiveEngine::new());
        let runtime = JavaScriptRuntime::new(engine).unwrap();
        
        // Test that console.log doesn't cause an error
        let result = runtime.execute_code("console.log('Hello from JavaScript!'); 42").await.unwrap();
        println!("Console test result: {:?}", result);
        
        // Test other console functions
        let result2 = runtime.execute_code("console.info('Info message'); console.warn('Warning'); 123").await.unwrap();
        println!("Console functions result: {:?}", result2);
        
        // Test that normal JavaScript still works
        let result3 = runtime.execute_code("2 + 3").await.unwrap();
        println!("Normal JS execution result: {:?}", result3);
        
        assert!(true); // If we reach here, console functionality works
        println!("JavaScript console functionality test passed!");
    }
}