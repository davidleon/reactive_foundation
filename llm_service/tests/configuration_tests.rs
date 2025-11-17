use llm_service_core::{LLMService, LLMServiceConfig, LLMError};
use std::fs;

#[derive(serde::Deserialize)]
struct TestConfig {
    valid_api_key: String,
    valid_endpoint: String,
    valid_model: String,
    test_endpoint: String,
    test_model: String,
    #[allow(dead_code)]
    alternative_model: String,
}

fn load_test_config() -> TestConfig {
    // Try reading from the current directory first (when running tests from project root)
    let config_content = if let Ok(content) = fs::read_to_string("llm_service/test_config.json") {
        content
    } else if let Ok(content) = fs::read_to_string("test_config.json") {
        // For when running from the llm_service directory
        content
    } else {
        panic!("Failed to read test_config.json. Please ensure the file exists in the llm_service directory. See test_config.json.example for the expected format.");
    };
    
    serde_json::from_str(&config_content)
        .expect("Failed to parse test_config.json. Ensure the file contains valid JSON in the expected format.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_valid_configuration() {
        let test_config = load_test_config();
        let config = LLMServiceConfig {
            api_key: Some(test_config.valid_api_key),
            endpoint: Some(test_config.valid_endpoint),
            model: test_config.valid_model,
        };
        
        let service = LLMService::new(config);
        assert!(service.is_ok());
    }

    #[test]
    fn test_empty_endpoint_fails() {
        let test_config = load_test_config();
        let config = LLMServiceConfig {
            api_key: Some(test_config.valid_api_key),
            endpoint: Some("".to_string()),
            model: test_config.valid_model,
        };
        
        let result = LLMService::new(config);
        assert!(result.is_err());
        
        match result {
            Err(LLMError::ConfigError(msg)) => {
                assert!(msg.contains("Endpoint URL cannot be empty"));
            }
            _ => panic!("Expected ConfigError"),
        }
    }

    #[test]
    fn test_empty_api_key_fails() {
        let test_config = load_test_config();
        let config = LLMServiceConfig {
            api_key: Some("".to_string()),
            endpoint: Some(test_config.valid_endpoint),
            model: test_config.valid_model,
        };
        
        let result = LLMService::new(config);
        assert!(result.is_err());
        
        match result {
            Err(LLMError::ConfigError(msg)) => {
                assert!(msg.contains("API key cannot be empty"));
            }
            _ => panic!("Expected ConfigError"),
        }
    }

    #[test]
    fn test_empty_model_name_fails() {
        let test_config = load_test_config();
        let config = LLMServiceConfig {
            api_key: Some(test_config.valid_api_key),
            endpoint: Some(test_config.valid_endpoint),
            model: "".to_string(),
        };
        
        let result = LLMService::new(config);
        assert!(result.is_err());
        
        match result {
            Err(LLMError::ConfigError(msg)) => {
                assert!(msg.contains("Model name cannot be empty"));
            }
            _ => panic!("Expected ConfigError"),
        }
    }

    #[test]
    fn test_none_values_pass_validation() {
        let test_config = load_test_config();
        // None values should be allowed (they use defaults)
        let config = LLMServiceConfig {
            api_key: None,
            endpoint: None,
            model: test_config.valid_model,
        };
        
        let service = LLMService::new(config);
        assert!(service.is_ok());
    }

    #[test]
    fn test_default_config_works() {
        let config = LLMServiceConfig::default();
        let service = LLMService::new(config);
        assert!(service.is_ok());
    }

    #[test]
    fn test_with_model_method() {
        let test_config = load_test_config();
        let config = LLMServiceConfig {
            api_key: None,
            endpoint: None,
            model: test_config.valid_model,
        };
        let service = LLMService::new(config).expect("Failed to create service");
        let service_with_model = service.with_model(test_config.test_model.clone());
        
        assert_eq!(service_with_model.model, test_config.test_model);
    }
    
    #[test]
    fn test_config_with_custom_endpoint() {
        let test_config = load_test_config();
        let config = LLMServiceConfig {
            api_key: Some(test_config.valid_api_key),
            endpoint: Some(test_config.test_endpoint),
            model: test_config.test_model,
        };
        
        let service = LLMService::new(config);
        assert!(service.is_ok());
    }
}