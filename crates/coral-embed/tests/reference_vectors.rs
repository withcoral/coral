//! The real model against the bench harness's vectors.
//!
//! These tests load the 133 MB model, so `cargo test` skips them. Run them
//! with the model's files in one folder:
//!
//! ```text
//! CORAL_EMBED_MODEL_DIR=<folder with model.onnx and tokenizer.json> \
//!   cargo test -p coral-embed -- --ignored
//! ```
#![allow(
    unused_crate_dependencies,
    reason = "integration targets inherit the library's direct dependency set"
)]

use std::num::NonZeroUsize;
use std::path::PathBuf;

use coral_embed::{Embed as _, MANIFEST, Model};
use serde::Deserialize;

/// The largest difference allowed in one component of a vector.
const TOLERANCE: f32 = 1e-5;

#[derive(Deserialize)]
struct Reference {
    documents: Vec<Case>,
    queries: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    text: String,
    vector: Vec<f32>,
}

fn reference() -> Reference {
    serde_json::from_str(include_str!("fixtures/reference-vectors.json"))
        .expect("the fixture is valid")
}

#[expect(
    clippy::disallowed_methods,
    reason = "the test reads where the developer put the model's files"
)]
fn model_dir() -> PathBuf {
    std::env::var_os("CORAL_EMBED_MODEL_DIR")
        .map(PathBuf::from)
        .expect("set CORAL_EMBED_MODEL_DIR to a folder with model.onnx and tokenizer.json")
}

fn assert_matches(label: &str, actual: &[f32], expected: &[f32]) {
    assert_eq!(actual.len(), MANIFEST.dimension, "{label}: dimension");
    assert_eq!(
        expected.len(),
        MANIFEST.dimension,
        "{label}: fixture dimension"
    );
    let norm = actual.iter().map(|x| x * x).sum::<f32>().sqrt();
    assert!((norm - 1.0).abs() < TOLERANCE, "{label}: norm {norm}");
    let largest = actual
        .iter()
        .zip(expected)
        .map(|(a, e)| (a - e).abs())
        .fold(0.0_f32, f32::max);
    assert!(largest <= TOLERANCE, "{label}: differs by {largest}");
}

#[test]
#[ignore = "loads the model; set CORAL_EMBED_MODEL_DIR"]
fn documents_and_queries_match_the_harness() {
    let model = Model::load(&model_dir(), NonZeroUsize::MIN).expect("the model loads");
    let reference = reference();
    for (index, case) in reference.documents.iter().enumerate() {
        let vector = model
            .embed_document(&case.text)
            .expect("the document embeds");
        assert_matches(&format!("document {index}"), &vector, &case.vector);
    }
    for (index, case) in reference.queries.iter().enumerate() {
        let vector = model.embed_query(&case.text).expect("the query embeds");
        assert_matches(&format!("query {index}"), &vector, &case.vector);
    }
}

/// Two threads embed the documents on a model of two sessions, and each
/// gets the harness's vectors. That the two calls can run at once is the
/// gate's rule, tested beside it.
#[test]
#[ignore = "loads the model; set CORAL_EMBED_MODEL_DIR"]
fn two_threads_on_two_sessions_get_the_harness_vectors() {
    let sessions = NonZeroUsize::new(2).expect("two is not zero");
    let model = Model::load(&model_dir(), sessions).expect("the model loads");
    let reference = reference();
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                for (index, case) in reference.documents.iter().enumerate() {
                    let vector = model
                        .embed_document(&case.text)
                        .expect("the document embeds");
                    assert_matches(&format!("document {index}"), &vector, &case.vector);
                }
            });
        }
    });
}

#[test]
#[ignore = "loads the model; set CORAL_EMBED_MODEL_DIR"]
fn two_models_load_in_one_process() {
    let first = Model::load(&model_dir(), NonZeroUsize::MIN).expect("the first model loads");
    let second = Model::load(&model_dir(), NonZeroUsize::MIN).expect("the second model loads");
    let reference = reference();
    let text = reference.queries.first().expect("the fixture has a query");
    for model in [&first, &second] {
        let vector = model.embed_query(&text.text).expect("the query embeds");
        assert_matches("query", &vector, &text.vector);
    }
}

#[test]
#[ignore = "loads the model; set CORAL_EMBED_MODEL_DIR"]
fn model_counts_and_slices_tokens_through_embed_without_truncating() {
    let model: std::sync::Arc<dyn coral_embed::Embed> =
        std::sync::Arc::new(Model::load(&model_dir(), NonZeroUsize::MIN).expect("the model loads"));
    assert_eq!(model.count_tokens("", false).unwrap(), 0);
    assert_eq!(model.count_tokens("", true).unwrap(), 2);

    let long = vec!["forecast"; 600].join(" ");
    assert_eq!(model.count_tokens(&long, false).unwrap(), 600);
    assert_eq!(model.count_tokens(&long, true).unwrap(), 602);
    let sliced = model.slice_content_tokens(&long, 510).unwrap();
    assert_eq!(model.count_tokens(sliced, false).unwrap(), 510);
    assert_eq!(model.count_tokens(sliced, true).unwrap(), 512);

    let slice_cases = [
        ("zero budget returns empty", "café résumé naïve", 0, ""),
        (
            "under budget returns original text",
            "café résumé",
            5,
            "café résumé",
        ),
        (
            "exact token count returns original text",
            "café résumé   ",
            2,
            "café résumé   ",
        ),
        (
            "over budget trims trailing whitespace at cut",
            "alpha   beta   gamma",
            2,
            "alpha   beta",
        ),
        (
            "accented UTF-8 boundary",
            "café résumé naïve",
            2,
            "café résumé",
        ),
        (
            "em-dash and emoji UTF-8 boundary",
            "alpha — 🚀 beta",
            3,
            "alpha — 🚀",
        ),
        ("CJK UTF-8 boundary", "alpha 中文 beta", 3, "alpha 中文"),
    ];
    for (case, text, max_tokens, expected) in slice_cases {
        assert_eq!(
            model.slice_content_tokens(text, max_tokens).unwrap(),
            expected,
            "{case}"
        );
    }

    // Concurrent tokenization runs beside ONNX inference on a single session.
    let reference = reference();
    std::thread::scope(|scope| {
        let embed_model = std::sync::Arc::clone(&model);
        scope.spawn(move || {
            for case in &reference.documents {
                embed_model
                    .embed_document(&case.text)
                    .expect("document embeds");
            }
        });
        for _ in 0..4 {
            let tok_model = std::sync::Arc::clone(&model);
            let long_ref = &long;
            scope.spawn(move || {
                for _ in 0..20 {
                    assert_eq!(tok_model.count_tokens(long_ref, false).unwrap(), 600);
                    assert_eq!(
                        tok_model
                            .slice_content_tokens("café résumé naïve", 2)
                            .unwrap(),
                        "café résumé"
                    );
                }
            });
        }
    });
}
