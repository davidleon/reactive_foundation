use dynamic_reactive::{R, ReactiveStore, dv, rget, rset, rhas, r};

#[tokio::test]
async fn test_reactive_store_macros() {
    let store = ReactiveStore::new();
    
    // Test rset! macro to set properties
    let _ = rset!(store, name, "John");
    let _ = rset!(store, age, 30);
    let _ = rset!(store, score, 95.5);
    let _ = rset!(store, active, true);
    
    // Test rget! macro to get properties
    let name_result = rget!(store, name);
    assert!(name_result.is_ok());
    let name: String = name_result.unwrap().convert_to().unwrap();
    assert_eq!(name, "John");
    
    let age_result = rget!(store, age);
    assert!(age_result.is_ok());
    let age: i32 = age_result.unwrap().convert_to().unwrap();
    assert_eq!(age, 30);
    
    let score_result = rget!(store, score);
    assert!(score_result.is_ok());
    let score: f64 = score_result.unwrap().convert_to().unwrap();
    assert!((score - 95.5).abs() < f64::EPSILON);
    
    let active_result = rget!(store, active);
    assert!(active_result.is_ok());
    let active: bool = active_result.unwrap().convert_to().unwrap();
    assert_eq!(active, true);
    
    // Test rhas! macro to check if properties exist
    assert!(rhas!(store, name));
    assert!(rhas!(store, age));
    assert!(rhas!(store, score));
    assert!(rhas!(store, active));
    assert!(!rhas!(store, email)); // Non-existent property
    
    // Test the more advanced 'r' macro
    let name_result2 = r!(store, name);
    assert!(name_result2.is_ok());
    let name2: String = name_result2.unwrap().convert_to().unwrap();
    assert_eq!(name2, "John");
    
    // Test r macro with setter syntax
    let store2 = ReactiveStore::new();
    let _ = r!(store2, email, "test@example.com");
    let email_result = rget!(store2, email);
    assert!(email_result.is_ok());
    let email: String = email_result.unwrap().convert_to().unwrap();
    assert_eq!(email, "test@example.com");
    
    // Test r_has macro
    assert!(rhas!(store2, email));
    assert!(!rhas!(store2, phone));
}

#[tokio::test]
async fn test_global_reactive_store_macros() {
    // Test with the global R store
    R::instance().set("counter".to_string(), dv!(42)).unwrap();
    R::instance().set("message".to_string(), dv!("Hello World")).unwrap();
    
    // Get values back using the macros (they use get which is available on ReactiveStore)
    let counter: i32 = rget!(R::instance(), counter).unwrap().convert_to().unwrap();
    assert_eq!(counter, 42);
    
    let message: String = rget!(R::instance(), message).unwrap().convert_to().unwrap();
    assert_eq!(message, "Hello World");
    
    // Check existence
    assert!(rhas!(R::instance(), counter));
    assert!(rhas!(R::instance(), message));
    assert!(!rhas!(R::instance(), nonexistent));
    
    // Test advanced r macro with global store
    let counter2: i32 = r!(R::instance(), counter).unwrap().convert_to().unwrap();
    assert_eq!(counter2, 42);
    
    let message2: String = r!(R::instance(), message).unwrap().convert_to().unwrap();
    assert_eq!(message2, "Hello World");
    
    assert!(rhas!(R::instance(), counter));
    assert!(!rhas!(R::instance(), nonexistent));
}