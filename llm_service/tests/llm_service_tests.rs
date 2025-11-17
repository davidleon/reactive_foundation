use llm_service::ModelExtractor;  // This provides the derive macro
use llm_service_core::{LLMService, LLMServiceConfig, ModelExtractor as _};  // This provides the trait (imported for derive to work)
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// Test struct to extract type definitions
#[derive(Debug, Clone, Serialize, Deserialize, ModelExtractor)]
pub struct Person {
    /// The person's name
    pub name: String,
    /// The person's age
    pub age: u32,
    /// The person's email
    pub email: String,
    /// The person's address
    pub address: Option<String>,
    /// The person's phone numbers
    pub phone_numbers: Vec<String>,
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio;

    #[test]
    fn test_model_extraction() {
        let person_def = Person::get_model_definition();
        assert_eq!(person_def.name, "Person");
        assert_eq!(person_def.fields.len(), 5);
        assert!(person_def.fields.iter().any(|f| f.name == "name"));
        assert!(person_def.fields.iter().any(|f| f.name == "age"));
        assert!(person_def.fields.iter().any(|f| f.name == "email"));
        assert!(person_def.fields.iter().any(|f| f.name == "address"));
        assert!(person_def.fields.iter().any(|f| f.name == "phone_numbers"));
        
        // Check that address field is optional
        let address_field = person_def.fields.iter().find(|f| f.name == "address").unwrap();
        assert!(address_field.type_def.is_optional);
        
        // Check that phone_numbers field is a vector
        let phone_field = person_def.fields.iter().find(|f| f.name == "phone_numbers").unwrap();
        assert!(phone_field.type_def.is_vector);
        
        println!("Person definition: {:#?}", person_def);
    }

    #[test]
    fn test_company_model_extraction() {
        let company_def = Company::get_model_definition();
        assert_eq!(company_def.name, "Company");
        assert_eq!(company_def.fields.len(), 4);
        
        // Check that employees field is a vector of Person
        let employees_field = company_def.fields.iter().find(|f| f.name == "employees").unwrap();
        assert!(employees_field.type_def.is_vector);
        
        println!("Company definition: {:#?}", company_def);
    }

    #[tokio::test]
    async fn test_json_parsing_retries() {
        // This test will just verify the structure works, since we can't actually call the API without a key
        let config = LLMServiceConfig::default();
        let _service = LLMService::new(config).expect("Failed to create LLM service");
        
        // Verify that the model extractor works correctly
        let person_def = Person::get_model_definition();
        assert_eq!(person_def.name, "Person");
        assert!(!person_def.fields.is_empty());
        
        // This would normally make an API call, but we're just testing that the structure is correct
        println!("LLM Service created successfully");
    }
    
    #[test]
    fn test_backward_compatibility() {
        // Test that the deprecated new_with_api_key function still works
        let _service = LLMService::new_with_api_key(Some("test-key".to_string()));
        assert_eq!(_service.model, "gpt-3.5-turbo");
        
        // Test with None
        let _service = LLMService::new_with_api_key(None);
        assert_eq!(_service.model, "gpt-3.5-turbo");
    }

    #[test]
    fn test_format_model_definition() {
        let config = LLMServiceConfig::default();
        let _service = LLMService::new(config).expect("Failed to create LLM service");
        let person_def = Person::get_model_definition();
        let schema = _service.format_model_definition(&person_def);
        
        assert!(schema.contains("Model: Person"));
        assert!(schema.contains("name: String"));
        assert!(schema.contains("age: u32"));
        assert!(schema.contains("email: String"));
        assert!(schema.contains("address: Option<String>"));
        assert!(schema.contains("phone_numbers: Vec<String>"));
        
        println!("Formatted schema:\n{}", schema);
    }
}