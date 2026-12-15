/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! Unit tests for [`BatchBounds`], [`InferenceArgs`], [`ModelHandler`] defaults,
//! [`KeyedModelHandler`] and [`PredictionResultCoder`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use beam::coders::{Coder, CoderRegistry, Context, DefaultCoder, URN_KV};
use beam::schema::{Field, FieldType, FieldValue, Row, Schema};
use beam::transforms::VecBatchConverter;
use beam_ml::{
    BatchBounds, FnModelHandler, InferenceArgs, KeyedModelHandler, ModelHandler, PredictionResult,
    PredictionResultCoder,
};

/// Handler relying on every provided `ModelHandler` method.
#[derive(Clone, Debug)]
struct DefaultsHandler;

impl ModelHandler<String, String> for DefaultsHandler {
    type Model = ();
    type Batch = Vec<String>;
    type Converter = VecBatchConverter<String>;

    fn load_model(&self) -> beam::Result<Self::Model> {
        Ok(())
    }

    fn run_inference(
        &self,
        batch: &Self::Batch,
        _model: &Self::Model,
        _inference_args: Option<&InferenceArgs>,
    ) -> beam::Result<Vec<String>> {
        Ok(batch.clone())
    }

    fn get_batch_converter(&self) -> Self::Converter {
        VecBatchConverter::new()
    }
}

/// Records registrations and hands out sequential ids.
#[derive(Default)]
struct RecordingRegistry {
    calls: Mutex<Vec<(String, Vec<String>)>>,
}

impl CoderRegistry for RecordingRegistry {
    fn register_coder_with_payload(
        &self,
        urn: &str,
        component_coder_ids: Vec<String>,
        _payload: Vec<u8>,
    ) -> String {
        let mut calls = self.calls.lock().expect("registry lock");
        calls.push((urn.to_string(), component_coder_ids));
        format!("coder_{}", calls.len())
    }
}

#[test]
fn test_batch_bounds_with_duration_keeps_sizes() {
    let bounds = BatchBounds::new(2, 8).with_duration(Duration::from_millis(7));
    assert_eq!(
        bounds,
        BatchBounds {
            min_batch_size: 2,
            max_batch_size: 8,
            max_batch_duration: Some(Duration::from_millis(7)),
        }
    );
}

#[test]
fn test_batch_bounds_with_duration_secs() {
    let bounds = BatchBounds::new(3, 4).with_duration_secs(0.25);
    assert_eq!(bounds.min_batch_size, 3);
    assert_eq!(bounds.max_batch_size, 4);
    assert_eq!(bounds.max_batch_duration, Some(Duration::from_millis(250)));
}

#[test]
fn test_batch_bounds_new_has_no_duration() {
    assert_eq!(BatchBounds::new(1, 1).max_batch_duration, None);
}

#[test]
#[should_panic(expected = "min_batch_size must be >= 1")]
fn test_batch_bounds_rejects_zero_min() {
    BatchBounds::new(0, 4);
}

#[test]
#[should_panic(expected = "max_batch_size must be >= min_batch_size")]
fn test_batch_bounds_rejects_max_below_min() {
    BatchBounds::new(5, 4);
}

#[test]
fn test_inference_args_store_and_lookup() {
    let args = InferenceArgs::new()
        .with("temperature", "0.5")
        .with("top_k", "40");
    assert_eq!(args.get("temperature"), Some("0.5"));
    assert_eq!(args.get("top_k"), Some("40"));
    assert_eq!(args.get("missing"), None);

    let expected: HashMap<String, String> = [("temperature", "0.5"), ("top_k", "40")]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    assert_eq!(args.all(), &expected);
    assert!(InferenceArgs::new().all().is_empty());
}

#[test]
fn test_inference_args_later_value_wins() {
    let args = InferenceArgs::new().with("k", "a").with("k", "b");
    assert_eq!(args.get("k"), Some("b"));
    assert_eq!(args.all().len(), 1);
}

#[test]
fn test_model_handler_defaults() {
    let handler = DefaultsHandler;
    assert_eq!(handler.get_batch_bounds(), BatchBounds::default());
    assert_eq!(handler.model_id(), None);
}

#[test]
fn test_batch_bounds_default_values() {
    assert_eq!(
        BatchBounds::default(),
        BatchBounds {
            min_batch_size: 1,
            max_batch_size: 64,
            max_batch_duration: Some(Duration::from_millis(50)),
        }
    );
}

#[test]
fn test_keyed_model_handler_debug_and_inner() {
    let keyed: KeyedModelHandler<String, String, String, DefaultsHandler> =
        KeyedModelHandler::new(DefaultsHandler);
    assert_eq!(
        format!("{keyed:?}"),
        "KeyedModelHandler { inner: DefaultsHandler }"
    );
    assert_eq!(keyed.inner().model_id(), None);
}

#[test]
fn test_fn_model_handler_loads_infers_and_configures_builders() {
    let bounds = BatchBounds::new(2, 16);
    let handler = FnModelHandler::new(
        || Ok(10i64),
        |batch: &[i64], bias: &i64, args| {
            let scale = args
                .and_then(|a| a.get("scale"))
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(1);
            Ok(batch.iter().map(|x| x * scale + bias).collect())
        },
    )
    .with_batch_bounds(bounds)
    .with_model_id("linear-v1");

    let cloned = handler.clone();
    assert_eq!(cloned.get_batch_bounds(), bounds);
    assert_eq!(cloned.model_id().as_deref(), Some("linear-v1"));
    assert!(format!("{cloned:?}").contains("FnModelHandler"));

    let model = cloned.load_model().expect("load model");
    let args = InferenceArgs::new().with("scale", "3");
    let out = cloned
        .run_inference(&vec![1, 2, 3], &model, Some(&args))
        .expect("run inference");
    assert_eq!(out, vec![13, 16, 19]);
}

#[test]
fn test_prediction_result_coder_urn_and_roundtrip() {
    let coder = PredictionResult::<String, i64>::coder();
    assert_eq!(Coder::<PredictionResult<String, i64>>::urn(&coder), URN_KV);

    let value = PredictionResult::new("input".to_string(), -42i64);
    for context in [Context::Nested, Context::WholeStream] {
        let mut buf = Vec::new();
        coder.encode(&value, &mut buf, context).expect("encode");
        assert!(!buf.is_empty());
        let decoded = coder.decode(&mut buf.as_slice(), context).expect("decode");
        assert_eq!(decoded, value);
    }
}

#[test]
fn test_prediction_result_coder_new_matches_default() {
    let coder = PredictionResultCoder::new(String::coder(), String::coder());
    let value = PredictionResult::new("a".to_string(), "b".to_string());
    let mut via_new = Vec::new();
    coder
        .encode(&value, &mut via_new, Context::Nested)
        .expect("encode");
    let mut via_element = Vec::new();
    value.encode_element(&mut via_element).expect("encode");
    assert_eq!(via_new, via_element);
    assert_eq!(
        PredictionResult::<String, String>::decode_element(&mut via_element.as_slice())
            .expect("decode"),
        value
    );
}

#[test]
fn test_prediction_result_registers_kv_of_components() {
    let registry = RecordingRegistry::default();
    let id = PredictionResult::<String, String>::register_coder(&registry);
    let calls = registry.calls.lock().expect("registry lock");
    let (urn, components) = calls.last().expect("kv registration");
    assert_eq!(urn, URN_KV);
    assert_eq!(components.len(), 2);
    assert_eq!(id, format!("coder_{}", calls.len()));
}

#[test]
fn test_prediction_result_propagates_field_map_conflicts() {
    use std::sync::Arc;

    use beam::coders::{CoderError, FieldMap, UnitCoder};
    use beam::schema::{Schema, SchemaError};

    struct MapSame;
    struct MapByName;

    struct StubCoder<T>(std::marker::PhantomData<T>);

    impl<T: Send + Sync + 'static> Coder<T> for StubCoder<T> {
        fn urn(&self) -> &'static str {
            UnitCoder.urn()
        }

        fn encode(
            &self,
            _value: &T,
            writer: &mut Vec<u8>,
            context: Context,
        ) -> Result<(), CoderError> {
            UnitCoder.encode(&(), writer, context)
        }

        fn decode(&self, _reader: &mut &[u8], _context: Context) -> Result<T, CoderError> {
            unreachable!("test only checks resolve_field_map")
        }
    }

    macro_rules! stub_default_coder {
        ($ty:ty, $resolve:expr) => {
            impl DefaultCoder for $ty {
                type Coder = StubCoder<$ty>;

                fn coder() -> Self::Coder {
                    StubCoder(std::marker::PhantomData)
                }

                fn encode_element(&self, writer: &mut Vec<u8>) -> Result<(), CoderError> {
                    ().encode_element(writer)
                }

                fn decode_element(reader: &mut &[u8]) -> Result<Self, CoderError> {
                    let () = <()>::decode_element(reader)?;
                    Ok(Self)
                }

                fn resolve_field_map(schema: &Schema) -> Result<Option<FieldMap>, SchemaError> {
                    let f: fn(&Schema) -> Result<Option<FieldMap>, SchemaError> = $resolve;
                    f(schema)
                }

                fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
                    <()>::register_coder(registry)
                }
            }
        };
    }

    stub_default_coder!(MapSame, |_| Ok(Some(FieldMap::Same)));
    stub_default_coder!(MapByName, |_| Ok(Some(FieldMap::ByName(Arc::from([
        Some(0)
    ])))));

    let schema = Schema::default();
    assert_eq!(
        PredictionResult::<MapSame, i64>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        PredictionResult::<MapSame, MapByName>::resolve_field_map(&schema).unwrap(),
        None
    );
    assert_eq!(
        <(PredictionResult<MapSame, i64>, MapSame)>::resolve_field_map(&schema).unwrap(),
        Some(FieldMap::Same)
    );
    assert_eq!(
        <(PredictionResult<MapSame, MapByName>, MapSame)>::resolve_field_map(&schema).unwrap(),
        None
    );
}

/// A `Row` part gets the schema that the caller of the with-context decode gives.
#[test]
fn test_prediction_result_with_a_row_part_decodes_with_context() {
    let schema =
        Arc::new(Schema::new(vec![Field::new("id", FieldType::int64())]).expect("test schema"));
    let row = Row::new(Arc::clone(&schema), vec![Some(FieldValue::Int64(7))]).expect("row");
    let value = PredictionResult::new(row, "label".to_string());
    let mut bytes = Vec::new();
    value.encode_element(&mut bytes).expect("encode");
    let decoded = PredictionResult::<Row, String>::decode_in_context(
        &mut bytes.as_slice(),
        Context::Nested,
        &beam::coders::DecodeContext::new().with_schema(&schema),
    )
    .expect("decode");
    assert_eq!(decoded, value);
}

#[cfg(feature = "candle")]
mod vector_embedding_tests {
    use beam::coders::{Coder, CoderError, Context, DefaultCoder, URN_KV};
    use beam_ml::candle::VectorEmbedding;

    #[test]
    fn test_vector_embedding_coder_roundtrip() {
        let coder = VectorEmbedding::coder();
        assert_eq!(Coder::<VectorEmbedding>::urn(&coder), URN_KV);

        for value in [
            VectorEmbedding {
                doc_id: "doc-empty".to_string(),
                embedding: Vec::new(),
            },
            VectorEmbedding {
                doc_id: "doc-1".to_string(),
                embedding: vec![0.25, -1.5, 3.125],
            },
        ] {
            for context in [Context::Nested, Context::WholeStream] {
                let mut buf = Vec::new();
                coder.encode(&value, &mut buf, context).expect("encode");
                let mut slice = buf.as_slice();
                let decoded = coder.decode(&mut slice, context).expect("decode");
                assert!(slice.is_empty());
                assert_eq!(decoded, value);
            }
        }
    }

    #[test]
    fn test_vector_embedding_decode_rejects_trailing_bytes() {
        for trailing in 1..=3usize {
            let mut buf = Vec::new();
            "doc-bad".to_string().encode_element(&mut buf).expect("id");
            let mut raw = vec![0u8; 8 + trailing];
            raw[..4].copy_from_slice(&1.0_f32.to_le_bytes());
            raw[4..8].copy_from_slice(&2.0_f32.to_le_bytes());
            raw.encode_element(&mut buf).expect("bytes");

            let mut slice = buf.as_slice();
            let err = VectorEmbedding::decode_element(&mut slice)
                .expect_err("trailing bytes must fail decoding");
            assert!(
                matches!(err, CoderError::Format(ref msg) if msg.contains("not a multiple of 4")),
                "unexpected error for {trailing} trailing byte(s): {err:?}"
            );
        }
    }
}
