// Copyright 2020 Cognite AS

//! Runs the Unleash provided client conformance tests.

mod tests {
    use std::fs;
    use std::path::PathBuf;

    use enum_map::Enum;
    use serde::Deserialize;
    use unleash_api_client::client::FeatureKey;
    use unleash_yggdrasil::UpdateMessage;

    use unleash_api_client::{client, context};

    #[derive(Debug, Deserialize)]
    struct Test {
        description: String,
        context: context::Context,
        #[serde(rename = "toggleName")]
        toggle_name: String,
        #[serde(rename = "expectedResult")]
        expected_result: bool,
    }

    #[derive(Debug, Deserialize)]
    struct Payload {
        #[serde(rename = "type")]
        _type: String,
        #[serde(rename = "value")]
        _value: String,
    }

    #[derive(Debug, Deserialize)]
    struct VariantResult {
        #[serde(rename = "name")]
        _name: String,
        #[serde(rename = "payload")]
        _payload: Option<Payload>,
        enabled: bool,
    }

    impl PartialEq<client::Variant> for VariantResult {
        fn eq(&self, other: &client::Variant) -> bool {
            let payload_matches = match &self._payload {
                Some(payload) => match (other.payload.get("type"), other.payload.get("value")) {
                    (Some(_type), Some(value)) => {
                        &payload._type == _type && &payload._value == value
                    }
                    _ => false,
                },
                None => !other.payload.contains_key("type") && !other.payload.contains_key("value"),
            };
            self.enabled == other.enabled && self._name == other.name && payload_matches
        }
    }

    #[derive(Debug, Deserialize)]
    struct VariantTest {
        description: String,
        context: context::Context,
        #[serde(rename = "toggleName")]
        toggle_name: String,
        #[serde(rename = "expectedResult")]
        expected_result: VariantResult,
    }

    #[derive(Debug, Deserialize)]
    enum Tests {
        #[serde(rename = "tests")]
        Tests(Vec<Test>),
        #[serde(rename = "variantTests")]
        VariantTests(Vec<VariantTest>),
    }

    #[derive(Debug, Deserialize)]
    struct Suite {
        #[serde(rename = "name")]
        _name: String,
        state: UpdateMessage,
        #[serde(flatten)]
        tests: Tests,
    }

    #[derive(Debug, Deserialize)]
    struct SpecPackage {
        version: String,
    }

    #[test]
    fn spec_under_test_matches_reported_spec_version(
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
        let package = fs::read(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../client-specification/package.json"),
        )?;
        let package: SpecPackage = serde_json::from_slice(&package)?;
        assert_eq!(package.version, unleash_yggdrasil::SUPPORTED_SPEC_VERSION);
        Ok(())
    }

    #[test]
    fn test_client_specification() -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>>
    {
        let _ = simple_logger::SimpleLogger::new()
            .with_utc_timestamps()
            .with_module_level("isahc::agent", log::LevelFilter::Off)
            .with_module_level("tracing::span", log::LevelFilter::Off)
            .with_module_level("tracing::span::active", log::LevelFilter::Off)
            .init();
        let spec_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../client-specification/specifications/");

        log::info!("Loading tests from {}", spec_dir.display());
        let index = fs::read(spec_dir.join("index.json"))?;
        let suite_names: Vec<String> = serde_json::from_slice(&index)?;
        for suite_name in suite_names {
            log::info!("Running suite {suite_name}");
            let suite_content = fs::read(spec_dir.join(&suite_name))?;
            let suite: Suite = serde_json::from_slice(&suite_content)?;

            #[allow(non_camel_case_types)]
            #[derive(Debug, Enum, Clone, Copy)]
            enum NoFeatures {}

            impl FeatureKey for NoFeatures {
                fn name(self) -> &'static str {
                    unreachable!()
                }
            }

            let c = client::ClientBuilder::default()
                .enable_string_features()
                .into_client::<NoFeatures>("http://127.0.0.1:1234/", "foo", "test", None)
                .unwrap();
            log::info!("Using update message");
            c.memoize_update_message(suite.state);

            match suite.tests {
                Tests::Tests(tests) => {
                    for test in tests {
                        assert_eq!(
                            test.expected_result,
                            c.is_enabled_str(&test.toggle_name, Some(&test.context), false),
                            "Test '{}' in suite '{}' failed: got {} instead of {}",
                            test.description,
                            suite_name,
                            !test.expected_result,
                            test.expected_result
                        );
                    }
                }
                Tests::VariantTests(variant_tests) => {
                    for test in variant_tests {
                        let result = c.get_variant_str(&test.toggle_name, &test.context);

                        assert_eq!(
                            test.expected_result, result,
                            "Test '{}' in suite '{}' failed: got {:?} instead of {:?}",
                            test.description, suite_name, result, test.expected_result
                        );
                    }
                }
            }
        }
        Ok(())
    }
}
