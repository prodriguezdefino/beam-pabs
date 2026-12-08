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

//! Side input protocol tests against a strict runner mock: cache, framing and errors.

use std::collections::HashMap;

use beam::coders::{PaneInfo, WindowedHeader};
use beam::internals::{
    HandlerContext, PipelineInternals, ScopedSideInputReader, SideInputError, SideInputReader,
    SingletonBytes,
};
use beam::pipeline::{
    Pipeline, UNEXPANDED_PLACEHOLDER_ID, URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS,
};
use beam::values::{IsBounded, SideInputWindowing, URN_SIDE_INPUT_MULTIMAP};
use beam_harness::state::{FnApiSideInputReader, StateClients};
use beam_model::fn_execution::ProcessBundleDescriptor;
use beam_model::pipeline::{self as proto, ApiServiceDescriptor, FunctionSpec};
use beam_test_utils::with_timeout;

use crate::common::side_input_reader;
use crate::protocol_specs::{coder, pardo};
use crate::state_mock::{Call, FullKey, Op, StrictStateServer};

/// Reads every element of a side input lookup, failing the test on any error.
fn collect_elements(
    lookup: Result<beam::internals::SideInputElements<'_>, SideInputError>,
) -> Vec<Vec<u8>> {
    lookup
        .unwrap()
        .map(|element| element.unwrap().to_vec())
        .collect()
}

/// A transform `t_side` with an iterable side input of varints (`si_iter`) and a
/// multimap side input of `KV<string, varint>` (`si_map`).
fn side_input_descriptor(endpoint: Option<&str>) -> ProcessBundleDescriptor {
    let pcoll = |coder_id: &str| proto::PCollection {
        coder_id: coder_id.to_string(),
        ..Default::default()
    };
    ProcessBundleDescriptor {
        id: "desc_side".to_string(),
        state_api_service_descriptor: endpoint.map(|url| ApiServiceDescriptor {
            url: url.to_string(),
            ..Default::default()
        }),
        transforms: HashMap::from([(
            "t_side".to_string(),
            proto::PTransform {
                spec: pardo(&proto::ParDoPayload {
                    side_inputs: HashMap::from([
                        ("si_iter".to_string(), proto::SideInput::default()),
                        (
                            "si_map".to_string(),
                            proto::SideInput {
                                access_pattern: Some(FunctionSpec {
                                    urn: URN_SIDE_INPUT_MULTIMAP.to_string(),
                                    payload: Vec::new(),
                                }),
                                ..Default::default()
                            },
                        ),
                    ]),
                    ..Default::default()
                }),
                inputs: HashMap::from([
                    ("main".to_string(), "pc_main".to_string()),
                    ("si_iter".to_string(), "pc_iter".to_string()),
                    ("si_map".to_string(), "pc_map".to_string()),
                ]),
                ..Default::default()
            },
        )]),
        pcollections: HashMap::from([
            ("pc_iter".to_string(), pcoll("varint_coder")),
            ("pc_map".to_string(), pcoll("kv_coder")),
        ]),
        coders: HashMap::from([
            (
                "varint_coder".to_string(),
                coder("beam:coder:varint:v1", &[]),
            ),
            (
                "string_coder".to_string(),
                coder("beam:coder:string_utf8:v1", &[]),
            ),
            (
                "kv_coder".to_string(),
                coder("beam:coder:kv:v1", &["string_coder", "varint_coder"]),
            ),
        ]),
        ..Default::default()
    }
}

#[test]
fn side_input_reads_are_cached_per_window_and_key() {
    with_timeout("side_input_reads_are_cached_per_window_and_key", || {
        let server = StrictStateServer::start();
        let backend = &server.backend;
        let iter_w1 = FullKey::iterable_side_input("t_side", "si_iter", b"w1");
        let iter_w2 = FullKey::iterable_side_input("t_side", "si_iter", b"w2");
        let map_a = FullKey::multimap_side_input("t_side", "si_map", b"w1", b"\x01a");
        backend.preload(iter_w1.clone(), &[1, 2, 3]);
        backend.preload(iter_w2.clone(), &[4]);
        backend.preload(map_a.clone(), &[7, 8]);
        // Side-input values also arrive paged.
        backend.set_page_size(2);

        let descriptor = side_input_descriptor(Some(server.endpoint()));
        let channel = StateClients::new("worker".to_string()).channel("inst_side", &descriptor);
        let reader = side_input_reader(&descriptor, channel).unwrap();

        assert_eq!(
            collect_elements(reader.get_iterable_for_transform("t_side", "si_iter", b"w1")),
            [[1], [2], [3]]
        );
        let first_read = backend.take_calls();
        assert_eq!(
            first_read,
            [
                Call::get_page(iter_w1.clone(), b""),
                Call::get_page(iter_w1, b"2")
            ]
        );

        // Repeated reads, including by tag alone, are served from the cache.
        assert_eq!(
            collect_elements(reader.get_iterable_for_transform("t_side", "si_iter", b"w1")),
            [[1], [2], [3]]
        );
        assert_eq!(
            collect_elements(reader.get_iterable("si_iter", b"w1")),
            [[1], [2], [3]]
        );
        assert_eq!(backend.take_calls(), [], "cache hits make no RPC");

        // Another window is another cache entry.
        assert_eq!(
            collect_elements(reader.get_iterable("si_iter", b"w2")),
            [[4]]
        );
        assert_eq!(backend.take_calls(), [Call::get(iter_w2)]);

        // Multimap side inputs frame values with the KV's value coder.
        assert_eq!(
            collect_elements(
                reader.get_multimap_for_transform("t_side", "si_map", b"w1", b"\x01a")
            ),
            [[7], [8]]
        );
        assert_eq!(
            collect_elements(reader.get_multimap("si_map", b"w1", b"\x01a")),
            [[7], [8]]
        );
        assert_eq!(
            backend.take_calls(),
            [Call::get_page(map_a, b"")],
            "second multimap read is a cache hit"
        );
        // An absent key reads as empty and is cached too.
        assert!(collect_elements(reader.get_multimap("si_map", b"w1", b"\x01b")).is_empty());
        assert!(collect_elements(reader.get_multimap("si_map", b"w1", b"\x01b")).is_empty());
        assert_eq!(backend.take_calls().len(), 1);

        assert_eq!(
            match reader.get_iterable("nope", b"w1") {
                Err(e) => e.to_string(),
                Ok(_) => panic!(),
            },
            "Missing active SideInputReader for 'nope'"
        );
    });
}

#[test]
fn multimap_side_input_keys_are_read_with_the_keys_state_key_and_split_by_the_key_coder() {
    with_timeout(
        "multimap_side_input_keys_are_read_with_the_keys_state_key",
        || {
            let server = StrictStateServer::start();
            let backend = &server.backend;
            let keys = FullKey::multimap_keys_side_input("t_side", "si_map", b"w1");
            // Two nested UTF-8 keys, `a` and `bc`, split across pages.
            backend.preload(keys.clone(), b"\x01a\x02bc");
            backend.set_page_size(2);

            let descriptor = side_input_descriptor(Some(server.endpoint()));
            let channel = StateClients::new("worker".to_string()).channel("inst_side", &descriptor);
            let reader = side_input_reader(&descriptor, channel).unwrap();

            let expected: [&[u8]; 2] = [b"\x01a", b"\x02bc"];
            let read = |reader: &dyn SideInputReader| {
                reader
                    .get_multimap_keys("si_map", b"w1")
                    .unwrap()
                    .map(|key| key.unwrap().to_vec())
                    .collect::<Vec<_>>()
            };
            assert_eq!(read(&reader), expected);
            assert_eq!(
                backend.take_calls(),
                [
                    Call::get_page(keys.clone(), b""),
                    Call::get_page(keys.clone(), b"2"),
                    Call::get_page(keys, b"4"),
                ]
            );
            assert_eq!(read(&reader), expected);
            assert_eq!(
                backend.take_calls(),
                [],
                "a second keys read is a cache hit"
            );

            let not_a_multimap = match reader.get_multimap_keys("si_iter", b"w1") {
                Err(e) => e.to_string(),
                Ok(_) => panic!("an iterable side input has no keys"),
            };
            assert!(
                not_a_multimap.contains("not a multimap"),
                "{not_a_multimap}"
            );
        },
    );
}

#[test]
fn side_input_reader_needs_a_state_endpoint_to_fetch() {
    let descriptor = side_input_descriptor(None);
    let reader = side_input_reader(&descriptor, None).unwrap();
    assert_eq!(
        match reader.get_iterable("si_iter", b"w") {
            Err(e) => e.to_string(),
            Ok(_) => panic!(),
        },
        "Failed to read side input 'si_iter': ProcessBundleDescriptor has no state_api_service_descriptor"
    );

    // A bundle declaring no side inputs gets no reader at all.
    let mut plain = side_input_descriptor(None);
    plain.transforms.clear();
    assert!(side_input_reader(&plain, None).is_none());
}

#[test]
fn a_view_after_an_unexpanded_placeholder_maps_windows_with_the_descriptor() {
    with_timeout(
        "a_view_after_an_unexpanded_placeholder_maps_windows_with_the_descriptor",
        || {
            let view = Pipeline::new()
                .add_pcollection_with_windowing::<i64>(
                    "pc_xlang",
                    "varint_coder",
                    IsBounded::Bounded,
                    UNEXPANDED_PLACEHOLDER_ID,
                )
                .as_iter();
            let server = StrictStateServer::start();
            let cell = FullKey::iterable_side_input("t_side", view.tag(), b"");
            server.backend.preload(cell.clone(), &[5]);

            let mut descriptor = side_input_descriptor(Some(server.endpoint()));
            let side = descriptor.transforms.get_mut("t_side").unwrap();
            side.spec = pardo(&proto::ParDoPayload {
                side_inputs: HashMap::from([(
                    view.tag().to_string(),
                    proto::SideInput {
                        window_mapping_fn: Some(SideInputWindowing::Global.to_proto()),
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            });
            side.inputs
                .insert(view.tag().to_string(), "pc_iter".to_string());
            let channel = StateClients::new("worker".to_string()).channel("inst_xl", &descriptor);
            let reader = side_input_reader(&descriptor, channel).unwrap();
            let scoped = ScopedSideInputReader::new(&reader, "t_side");
            let header = WindowedHeader::global(0, PaneInfo::NO_FIRING);
            let mut sink: Vec<Vec<u8>> = Vec::new();
            let mut hctx = HandlerContext::new(&mut sink)
                .with_side_inputs(Some(&scoped))
                .with_header(&header);
            let ctx = hctx.as_process_context::<i64>();

            assert_eq!(ctx.side_input(&view).unwrap().to_vec().unwrap(), [5]);
            assert_eq!(server.backend.calls(), [Call::get(cell)]);
        },
    );
}

#[test]
fn a_side_input_without_a_window_mapping_fn_reports_it() {
    let descriptor = side_input_descriptor(None);
    let reader = side_input_reader(&descriptor, None).unwrap();
    assert_eq!(
        match reader.window_mapping_for_transform("t_side", "si_iter") {
            Err(e) => e.to_string(),
            Ok(windowing) => panic!("{windowing:?}"),
        },
        "Failed to read the window mapping of side input 'si_iter': the descriptor has no \
         window_mapping_fn"
    );
}

#[test]
fn side_input_reader_from_descriptor_uses_the_advertised_endpoint() {
    with_timeout(
        "side_input_reader_from_descriptor_uses_the_advertised_endpoint",
        || {
            let server = StrictStateServer::start();
            let cell = FullKey::iterable_side_input("t_side", "si_iter", b"w");
            server.backend.preload(cell.clone(), &[1, 2]);

            let descriptor = side_input_descriptor(Some(server.endpoint()));
            let reader = side_input_reader(
                &descriptor,
                StateClients::new("worker".to_string()).channel("inst_si_desc", &descriptor),
            )
            .expect("the descriptor declares side inputs");

            assert_eq!(
                collect_elements(reader.get_iterable("si_iter", b"w")),
                [[1], [2]]
            );
            assert_eq!(server.backend.calls(), [Call::get(cell)]);
            assert_eq!(server.backend.instruction_ids(), ["inst_si_desc"]);
        },
    );
}

#[test]
fn side_input_tags_resolve_per_transform_when_tags_collide() {
    with_timeout(
        "side_input_tags_resolve_per_transform_when_tags_collide",
        || {
            let server = StrictStateServer::start();
            let mut descriptor = side_input_descriptor(Some(server.endpoint()));
            let twin = descriptor.transforms["t_side"].clone();
            descriptor.transforms.insert("t_twin".to_string(), twin);
            for (transform, value) in [("t_side", 1), ("t_twin", 2)] {
                server.backend.preload(
                    FullKey::iterable_side_input(transform, "si_iter", b"w"),
                    &[value],
                );
                server.backend.preload(
                    FullKey::multimap_side_input(transform, "si_map", b"w", b"\x01a"),
                    &[value + 10],
                );
            }

            let channel =
                StateClients::new("worker".to_string()).channel("inst_twins", &descriptor);
            let reader = side_input_reader(&descriptor, channel).unwrap();
            for (transform, value) in [("t_side", 1), ("t_twin", 2)] {
                assert_eq!(
                    collect_elements(reader.get_iterable_for_transform(transform, "si_iter", b"w")),
                    [[value]],
                    "iterable side input of {transform}"
                );
                assert_eq!(
                    collect_elements(
                        reader.get_multimap_for_transform(transform, "si_map", b"w", b"\x01a")
                    ),
                    [[value + 10]],
                    "multimap side input of {transform}"
                );
            }
        },
    );
}

#[test]
fn the_process_stage_of_a_splittable_dofn_reads_its_side_inputs() {
    with_timeout(
        "the_process_stage_of_a_splittable_dofn_reads_its_side_inputs",
        || {
            let server = StrictStateServer::start();
            let cell = FullKey::iterable_side_input("t_side", "si_iter", b"w");
            server.backend.preload(cell.clone(), &[7]);
            // The runner expands a splittable ParDo, so the stage keeps the payload but not
            // the ParDo URN.
            let mut descriptor = side_input_descriptor(Some(server.endpoint()));
            let side = descriptor.transforms.get_mut("t_side").unwrap();
            side.spec.as_mut().unwrap().urn =
                URN_SDF_PROCESS_SIZED_ELEMENT_AND_RESTRICTIONS.to_string();

            let channel = StateClients::new("worker".to_string()).channel("inst_sdf", &descriptor);
            let reader = side_input_reader(&descriptor, channel)
                .expect("the SDF process stage declares side inputs");

            assert_eq!(
                collect_elements(reader.get_iterable("si_iter", b"w")),
                [[7]]
            );
            assert_eq!(server.backend.calls(), [Call::get(cell)]);
        },
    );
}

#[test]
fn a_runner_error_on_a_side_input_page_ends_the_read_and_is_not_cached() {
    with_timeout(
        "a_runner_error_on_a_side_input_page_ends_the_read_and_is_not_cached",
        || {
            let server = StrictStateServer::start();
            let cell = FullKey::iterable_side_input("t_side", "si_iter", b"w");
            server.backend.preload(cell.clone(), &[1, 2]);
            server.backend.set_page_size(1);
            server.backend.fail_next(Op::Get, None, "boom");
            let descriptor = side_input_descriptor(Some(server.endpoint()));
            let channel =
                StateClients::new("worker".to_string()).channel("inst_si_err", &descriptor);
            let reader = side_input_reader(&descriptor, channel).unwrap();
            let read = || -> Vec<Result<Vec<u8>, String>> {
                reader
                    .get_iterable("si_iter", b"w")
                    .unwrap()
                    .map(|element| element.map(|e| e.to_vec()).map_err(|e| e.to_string()))
                    .collect()
            };
            let failed =
                |reason: &str| Err(format!("Failed to read side input 'si_iter': {reason}"));

            assert_eq!(read(), [failed("Runner state error: boom")], "first page");
            server.backend.fail_next(Op::Get, Some(b"1"), "page gone");
            assert_eq!(
                read(),
                [Ok(vec![1]), failed("Runner state error: page gone")],
                "second page"
            );
            assert_eq!(read(), [Ok(vec![1]), Ok(vec![2])], "no error is cached");
            assert_eq!(
                server.backend.calls(),
                [
                    Call::get_page(cell.clone(), b""),
                    Call::get_page(cell.clone(), b""),
                    Call::get_page(cell.clone(), b"1"),
                    Call::get_page(cell, b"1"),
                ]
            );
        },
    );
}

/// The `si_iter` side input of [`side_input_descriptor`], recoded as length-prefixed bytes.
fn length_prefixed_side_input(server: &StrictStateServer, data: &[u8]) -> FnApiSideInputReader {
    let mut descriptor = side_input_descriptor(Some(server.endpoint()));
    descriptor
        .pcollections
        .get_mut("pc_iter")
        .expect("side_input_descriptor defines pc_iter")
        .coder_id = "lp_coder".to_string();
    descriptor.coders.extend([
        (
            "lp_coder".to_string(),
            coder("beam:coder:length_prefix:v1", &["bytes_coder"]),
        ),
        ("bytes_coder".to_string(), coder("beam:coder:bytes:v1", &[])),
    ]);
    server.backend.preload(
        FullKey::iterable_side_input("t_side", "si_iter", b"w"),
        data,
    );
    let channel = StateClients::new("worker".to_string()).channel("inst_lp", &descriptor);
    side_input_reader(&descriptor, channel).expect("the descriptor declares side inputs")
}

#[test]
fn length_prefixed_side_input_elements_are_split_on_their_prefixes() {
    with_timeout(
        "length_prefixed_side_input_elements_are_split_on_their_prefixes",
        || {
            let cases: [(&[u8], &[&[u8]]); 3] = [
                (
                    &[2, b'a', b'b', 0, 3, b'c', b'd', b'e'],
                    &[b"ab", b"", b"cde"],
                ),
                (&[1, b'x'], &[b"x"]),
                (&[0], &[b""]),
            ];
            for (data, expected) in cases {
                let server = StrictStateServer::start();
                let reader = length_prefixed_side_input(&server, data);
                assert_eq!(
                    collect_elements(reader.get_iterable("si_iter", b"w")),
                    expected,
                    "{data:?}"
                );
            }
        },
    );
}

#[test]
fn a_truncated_length_prefixed_side_input_is_an_error() {
    with_timeout("a_truncated_length_prefixed_side_input_is_an_error", || {
        let server = StrictStateServer::start();
        let reader = length_prefixed_side_input(&server, &[1, b'a', 5, b'b', b'c']);
        let elements: Vec<_> = reader
            .get_iterable("si_iter", b"w")
            .unwrap()
            .map(|element| element.map_err(|e| e.to_string()))
            .collect();
        assert_eq!(
            elements,
            [
                Ok(bytes::Bytes::from_static(b"a")),
                Err("Failed to frame elements of side input 'si_iter': \
                     Length prefix 5 exceeds remaining data length 2"
                    .to_string()),
            ],
            "the complete element comes first, then one error, then the end"
        );
    });
}

/// The varint encoding of `n` (< 2^14).
fn varint(n: u16) -> Vec<u8> {
    if n < 0x80 {
        vec![n as u8]
    } else {
        vec![(n & 0x7f) as u8 | 0x80, (n >> 7) as u8]
    }
}

/// The cache must compare whole keys, not just hashes, and never serve another window's entry.
#[test]
fn side_input_cache_keeps_many_windows_apart() {
    with_timeout("side_input_cache_keeps_many_windows_apart", || {
        const WINDOWS: u16 = 500;
        let server = StrictStateServer::start();
        let window = |i: u16| format!("w{i}").into_bytes();
        for i in 0..WINDOWS {
            server.backend.preload(
                FullKey::iterable_side_input("t_side", "si_iter", &window(i)),
                &varint(i),
            );
        }
        let descriptor = side_input_descriptor(Some(server.endpoint()));
        let channel = StateClients::new("worker".to_string()).channel("inst_windows", &descriptor);
        let reader = side_input_reader(&descriptor, channel).unwrap();

        for pass in ["fetch", "cached"] {
            for i in 0..WINDOWS {
                assert_eq!(
                    reader
                        .get_iterable("si_iter", &window(i))
                        .unwrap()
                        .map(|x| x.unwrap().to_vec())
                        .collect::<Vec<_>>(),
                    [varint(i)],
                    "window {i} ({pass})"
                );
            }
        }
        assert_eq!(
            server.backend.calls().len(),
            usize::from(WINDOWS),
            "one fetch per window"
        );
    });
}

#[test]
fn a_side_input_element_can_span_pages() {
    with_timeout("a_side_input_element_can_span_pages", || {
        // Length-prefixed elements: the pages are [2 a b] [0 3 c] [d e].
        let server = StrictStateServer::start();
        server.backend.set_page_size(3);
        let reader = length_prefixed_side_input(&server, &[2, b'a', b'b', 0, 3, b'c', b'd', b'e']);
        assert_eq!(
            collect_elements(reader.get_iterable("si_iter", b"w")),
            [&b"ab"[..], b"", b"cde"]
        );
        assert_eq!(server.backend.take_calls().len(), 3, "one GET per page");

        // Varint elements framed by their coder: 300 is two bytes, one per page.
        let server = StrictStateServer::start();
        server.backend.set_page_size(1);
        let descriptor = side_input_descriptor(Some(server.endpoint()));
        server.backend.preload(
            FullKey::iterable_side_input("t_side", "si_iter", b"w"),
            &[0xac, 0x02, 0x05],
        );
        let channel = StateClients::new("worker".to_string()).channel("inst_span", &descriptor);
        let reader = side_input_reader(&descriptor, channel).unwrap();
        assert_eq!(
            collect_elements(reader.get_iterable("si_iter", b"w")),
            [vec![0xac, 0x02], vec![0x05]]
        );
    });
}

#[test]
fn reading_the_first_side_input_element_fetches_only_the_first_page() {
    with_timeout(
        "reading_the_first_side_input_element_fetches_only_the_first_page",
        || {
            let server = StrictStateServer::start();
            server.backend.set_page_size(2);
            let reader = length_prefixed_side_input(&server, &[1, b'a', 1, b'b', 1, b'c']);
            let key = FullKey::iterable_side_input("t_side", "si_iter", b"w");

            let first: Vec<_> = reader
                .get_iterable("si_iter", b"w")
                .unwrap()
                .take(1)
                .map(Result::unwrap)
                .collect();
            assert_eq!(first, [bytes::Bytes::from_static(b"a")]);
            assert_eq!(server.backend.take_calls(), [Call::get(key.clone())]);

            // A full read takes the first page from the cache and fetches the rest.
            assert_eq!(
                collect_elements(reader.get_iterable("si_iter", b"w")),
                [b"a", b"b", b"c"]
            );
            assert_eq!(
                server.backend.take_calls(),
                [Call::get_page(key.clone(), b"2"), Call::get_page(key, b"4")]
            );
        },
    );
}

#[test]
fn a_side_input_larger_than_the_cache_streams_and_is_read_again() {
    with_timeout(
        "a_side_input_larger_than_the_cache_streams_and_is_read_again",
        || {
            // 72 elements of 1 MiB, larger than the 64 MiB page cache of a bundle. The page size
            // is not a multiple of the element size, so most elements span two pages.
            const ELEMENT_BYTES: usize = 1 << 20;
            const ELEMENTS: usize = 72;
            let element =
                |i: usize| vec![u8::try_from(i).expect("fewer than 256 elements"); ELEMENT_BYTES];
            let data: Vec<u8> = (0..ELEMENTS)
                .flat_map(|i| {
                    let mut framed = Vec::with_capacity(ELEMENT_BYTES + 3);
                    beam::coders::VarIntCoder::encode_varint(ELEMENT_BYTES as i64, &mut framed)
                        .expect("a varint encodes into a Vec");
                    framed.extend(element(i));
                    framed
                })
                .collect();
            let page_bytes = ELEMENT_BYTES;
            let pages = data.len().div_ceil(page_bytes);

            let server = StrictStateServer::start();
            server.backend.set_page_size(page_bytes);
            let reader = length_prefixed_side_input(&server, &data);
            let key = FullKey::iterable_side_input("t_side", "si_iter", b"w");

            let read_all = || {
                reader
                    .get_iterable("si_iter", b"w")
                    .unwrap()
                    .enumerate()
                    .for_each(|(i, item)| assert!(item.unwrap() == element(i), "element {i}"));
            };
            read_all();
            assert_eq!(server.backend.take_calls().len(), pages, "one GET per page");

            // Pages that do not fit in the 64 MiB cache are fetched again on the second read.
            // How many depends on when the cache applies its pending evictions.
            read_all();
            let second = server.backend.take_calls();
            assert!(!second.is_empty(), "evicted pages are fetched again");
            assert!(
                second.len() <= pages,
                "{} GETs for {pages} pages",
                second.len()
            );
            assert!(second.iter().all(|c| c.op == Op::Get && c.key == key));
        },
    );
}

#[test]
fn get_singleton_for_transform_handles_empty_one_multiple_multipage_and_errors() {
    with_timeout(
        "get_singleton_for_transform_handles_empty_one_multiple_multipage_and_errors",
        || {
            // Single-page empty cell.
            let server = StrictStateServer::start();
            let reader = length_prefixed_side_input(&server, &[]);
            assert!(matches!(
                reader.get_singleton_for_transform("t_side", "si_iter", b"w"),
                Ok(SingletonBytes::Empty)
            ));

            // Single-page singleton: cold fetch then memo hit with one runner GET total.
            let server = StrictStateServer::start();
            let reader = length_prefixed_side_input(&server, &[3, b'a', b'b', b'c']);
            for _ in 0..2 {
                match reader.get_singleton_for_transform("t_side", "si_iter", b"w") {
                    Ok(SingletonBytes::One(bytes)) => assert_eq!(bytes.as_ref(), b"abc"),
                    Ok(SingletonBytes::Empty) => panic!("expected one element, got empty"),
                    Ok(SingletonBytes::Multiple) => panic!("expected one element, got multiple"),
                    Err(err) => panic!("unexpected error: {err}"),
                }
            }
            assert_eq!(server.backend.take_calls().len(), 1);

            // Single-page multiple elements.
            let server = StrictStateServer::start();
            let reader = length_prefixed_side_input(&server, &[1, b'a', 1, b'b']);
            assert!(matches!(
                reader.get_singleton_for_transform("t_side", "si_iter", b"w"),
                Ok(SingletonBytes::Multiple)
            ));

            // Multi-page single element spanning pages.
            let server = StrictStateServer::start();
            server.backend.set_page_size(2);
            let reader = length_prefixed_side_input(&server, &[3, b'a', b'b', b'c']);
            match reader.get_singleton_for_transform("t_side", "si_iter", b"w") {
                Ok(SingletonBytes::One(bytes)) => assert_eq!(bytes.as_ref(), b"abc"),
                Ok(SingletonBytes::Empty) => panic!("expected one element, got empty"),
                Ok(SingletonBytes::Multiple) => panic!("expected one element, got multiple"),
                Err(err) => panic!("unexpected error: {err}"),
            }

            // Multi-page multiple elements.
            let server = StrictStateServer::start();
            server.backend.set_page_size(2);
            let reader = length_prefixed_side_input(&server, &[1, b'a', 1, b'b']);
            assert!(matches!(
                reader.get_singleton_for_transform("t_side", "si_iter", b"w"),
                Ok(SingletonBytes::Multiple)
            ));

            // Framing error on truncated first element.
            let server = StrictStateServer::start();
            let reader = length_prefixed_side_input(&server, &[5, b'a', b'b']);
            assert!(matches!(
                reader.get_singleton_for_transform("t_side", "si_iter", b"w"),
                Err(SideInputError::Framing { .. })
            ));

            // Framing error on truncated trailing bytes after a complete first element.
            let server = StrictStateServer::start();
            let reader = length_prefixed_side_input(&server, &[1, b'a', 5, b'b']);
            assert!(matches!(
                reader.get_singleton_for_transform("t_side", "si_iter", b"w"),
                Err(SideInputError::Framing { .. })
            ));
        },
    );
}
