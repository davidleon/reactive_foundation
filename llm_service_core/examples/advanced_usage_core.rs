use llm_service::{ModelExtractor};  // This provides the derive macro
use llm_service_core::{LLMService, ModelExtractor as _};  // This provides the trait (imported for derive to work)
use serde::{Deserialize, Serialize};

/// A simple product structure for demonstration
#[derive(Debug, Clone, Serialize, Deserialize, ModelExtractor)]
pub struct Product {
    /// Product name
    pub name: String,
    /// Product description
    pub description: String,
    /// Product price
    pub price: f64,
    /// Product categories
    pub categories: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Example of using the LLM service with a real OpenAI API key
    // In practice, you'd get this from environment variables or configuration
    let api_key = std::env::var("OPENAI_API_KEY").ok();
    
    let config = llm_service_core::LLMServiceConfig {
        api_key,
        endpoint: None, // Use default OpenAI endpoint
        model: "gpt-3.5-turbo".to_string(),
    };
    
    let _service = LLMService::new(config)?
        .with_max_retries(3)
        .with_retry_delay(std::time::Duration::from_secs(2));
    
    // Example prompt to extract product information
    let prompt = r#"Extract product information from the following text:
    
    Introducing the UltraBook Pro, our premium laptop featuring a 15-inch 4K display, 
    Intel Core i7 processor, 16GB RAM, and 512GB SSD. Priced at $1,299.99, this laptop 
    is perfect for professionals and content creators. It comes with a 1-year warranty 
    and is currently in stock. Categories include: laptops, computers, electronics."#;
    
    println!("Attempting to extract product information...");
    println!("Prompt: {}", prompt);
    
    // In a real implementation, this would call the LLM and extract the Product struct
    // let product = service.extract_struct_with_retry::<Product>(prompt).await?;
    // println!("Extracted product: {:#?}", product);
    
    // For demonstration, let's just show how the model definition looks
    let product_def = Product::get_model_definition();
    println!("Product model definition:\n{:#?}", product_def);
    
    Ok(())
}