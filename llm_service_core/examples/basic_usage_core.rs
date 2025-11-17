use llm_service::ModelExtractor;  // This provides the derive macro
use llm_service_core::ModelExtractor as _;  // This provides the trait (imported for derive to work)
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// A person with name, age, and contact information
#[derive(Debug, Clone, Serialize, Deserialize, ModelExtractor)]
pub struct Person {
    /// The person's full name
    pub name: String,
    /// The person's age in years
    pub age: u32,
    /// The person's email address
    pub email: String,
    /// The person's optional address
    pub address: Option<String>,
    /// The person's phone numbers
    pub phone_numbers: Vec<String>,
}

/// A company with employees and metadata
#[derive(Debug, Clone, Serialize, Deserialize, ModelExtractor)]
pub struct Company {
    /// The company's name
    pub name: String,
    /// The company's employees
    pub employees: Vec<Person>,
    /// The company's address
    pub address: String,
    /// The company's metadata
    pub metadata: HashMap<String, String>,
}

fn main() {
    // Example usage of the model extraction functionality
    println!("LLM Service Example");
    println!("==================");
    
    // Show how to extract model definitions
    let person_def = Person::get_model_definition();
    println!("Person model definition: {:#?}", person_def);
    
    let company_def = Company::get_model_definition();
    println!("Company model definition: {:#?}", company_def);
    
    println!("\nFormatted output:");
    println!("Person:");
    println!("  - name: String");
    println!("  - age: u32");
    println!("  - email: String");
    println!("  - address: Option<String>");
    println!("  - phone_numbers: Vec<String>");
    
    println!("\nCompany:");
    println!("  - name: String");
    println!("  - employees: Vec<Person>");
    println!("  - address: String");
    println!("  - metadata: HashMap<String, String>");
}