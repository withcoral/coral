//! The model in an ONNX Runtime session, behind the text-to-vector interface.

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use ort::environment::Environment;
use ort::session::Session;
use ort::session::builder::{AutoDevicePolicy, GraphOptimizationLevel, SessionBuilder};
use ort::value::Tensor;
use tokenizers::{Tokenizer, TruncationDirection, TruncationParams, TruncationStrategy};

use crate::cpu::{CpuTooOld, check_cpu};
use crate::manifest::{MANIFEST, Pooling};
use crate::query_first::QueryFirst;

/// Text in, vector out. Search code takes this interface, so its tests can
/// give fixed vectors and load no model.
///
/// A vector has [`MANIFEST`]'s dimension and an L2 norm of 1.
pub trait Embed: Send + Sync {
    /// The vector of a search request's query text. The manifest's query
    /// prefix goes before the text.
    ///
    /// # Errors
    ///
    /// [`EmbedError`] when the text cannot become a vector.
    fn embed_query(&self, text: &str) -> Result<Vec<f32>, EmbedError>;

    /// The vector of a Search Entity's index text. The manifest's document
    /// prefix goes before the text.
    ///
    /// # Errors
    ///
    /// [`EmbedError`] when the text cannot become a vector.
    fn embed_document(&self, text: &str) -> Result<Vec<f32>, EmbedError>;

    /// Counts the tokens in `text` without truncating at [`MANIFEST`]'s token
    /// limit. When `add_special_tokens` is `true`, prepends
    /// [`MANIFEST`]'s document prefix and includes special tokens.
    ///
    /// The default counts whitespace-delimited words (plus two special tokens
    /// when `add_special_tokens` is `true`), so test doubles work without
    /// loading a tokenizer.
    ///
    /// # Errors
    ///
    /// [`EmbedError`] when the tokenizer rejects `text`.
    fn count_tokens(&self, text: &str, add_special_tokens: bool) -> Result<usize, EmbedError> {
        let words = if add_special_tokens && !MANIFEST.document_prefix.is_empty() {
            format!("{}{text}", MANIFEST.document_prefix)
                .split_whitespace()
                .count()
        } else {
            text.split_whitespace().count()
        };
        Ok(words + if add_special_tokens { 2 } else { 0 })
    }

    /// Returns the prefix of `text` that holds at most `max_tokens` content
    /// tokens (encoded with `add_special_tokens = false`). Returns `""` when
    /// `max_tokens` is zero, `text` when it already fits in `max_tokens`, or
    /// the sliced prefix trimmed of trailing whitespace.
    ///
    /// The default slices at the end of the `max_tokens`-th
    /// whitespace-delimited word and trims trailing whitespace, so test
    /// doubles work without loading a tokenizer.
    ///
    /// # Errors
    ///
    /// [`EmbedError`] when the tokenizer rejects `text` or produces an
    /// invalid UTF-8 byte boundary.
    fn slice_content_tokens<'a>(
        &self,
        text: &'a str,
        max_tokens: usize,
    ) -> Result<&'a str, EmbedError> {
        if max_tokens == 0 {
            return Ok("");
        }
        let mut words = 0;
        let mut in_word = false;
        let mut cut_end = None;
        for (byte_index, ch) in text.char_indices() {
            if ch.is_whitespace() {
                if in_word {
                    in_word = false;
                    if words == max_tokens {
                        cut_end = Some(byte_index);
                    }
                }
            } else if !in_word {
                in_word = true;
                words += 1;
                if words > max_tokens {
                    let end = cut_end.unwrap_or(0);
                    return Ok(text.get(..end).unwrap_or(text).trim_end());
                }
            }
        }
        Ok(text)
    }
}

/// A text did not become a vector.
#[derive(Debug, thiserror::Error)]
pub enum EmbedError {
    /// The tokenizer refused the text.
    #[error("tokenize the text")]
    Tokenize(#[source] tokenizers::Error),
    /// ONNX Runtime failed to run the model.
    #[error("run the model")]
    Inference(#[source] ort::Error),
    /// The model's output is not a vector of the manifest's dimension.
    #[error("the model gave an unexpected output: {0}")]
    Output(String),
}

/// The model did not load.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// The CPU is below the floor, so no file was read.
    #[error(transparent)]
    CpuTooOld(#[from] CpuTooOld),
    /// The tokenizer file did not load.
    #[error("load the tokenizer {}", .path.display())]
    Tokenizer {
        /// The tokenizer file.
        path: PathBuf,
        /// What failed.
        #[source]
        source: tokenizers::Error,
    },
    /// ONNX Runtime did not load the model file.
    #[error("load the model {}", .path.display())]
    Session {
        /// The model file.
        path: PathBuf,
        /// What failed.
        #[source]
        source: ort::Error,
    },
}

/// The manifest's model, loaded from its files into one or more sessions.
///
/// Each call runs on one session, on the calling thread: a session has one
/// intra-op thread, so the caller's thread priority applies. Calls run at
/// once on as many sessions as there are. A query goes before every
/// document that has not started, so it waits for at most the first running
/// document to end. Documents wait while queries keep coming.
pub struct Model {
    /// Untruncated, unpadded tokenizer kept outside [`QueryFirst`] so token
    /// counting and slicing never wait on ONNX inference sessions.
    tokenizer: Tokenizer,
    inference: QueryFirst<Inference>,
}

struct Inference {
    tokenizer: Tokenizer,
    session: Session,
    takes_token_type_ids: bool,
}

impl std::fmt::Debug for Model {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Model").finish_non_exhaustive()
    }
}

impl Model {
    /// Loads the manifest's files from `dir`, where they have the
    /// manifest's names, into `sessions` sessions. Each session holds its
    /// own copy of the model. It does not check the files' digests; the
    /// caller that found the files does.
    ///
    /// # Errors
    ///
    /// [`LoadError::CpuTooOld`] below the CPU floor, before any file is
    /// read; otherwise the file that did not load.
    pub fn load(dir: &Path, sessions: NonZeroUsize) -> Result<Self, LoadError> {
        check_cpu()?;
        let path = dir.join(MANIFEST.tokenizer_file.name);
        let tokenizer =
            load_untruncated_tokenizer(&path).map_err(|source| LoadError::Tokenizer {
                path: path.clone(),
                source,
            })?;
        let inference_tokenizer =
            with_manifest_truncation(tokenizer.clone()).map_err(|source| LoadError::Tokenizer {
                path: path.clone(),
                source,
            })?;
        let path = dir.join(MANIFEST.model_file.name);
        let inferences = (0..sessions.get())
            .map(|_| {
                let session = session_builder()
                    .and_then(|mut builder| builder.commit_from_file(&path))
                    .map_err(|source| LoadError::Session {
                        path: path.clone(),
                        source,
                    })?;
                let takes_token_type_ids = session
                    .inputs()
                    .iter()
                    .any(|input| input.name() == "token_type_ids");
                Ok(Inference {
                    tokenizer: inference_tokenizer.clone(),
                    session,
                    takes_token_type_ids,
                })
            })
            .collect::<Result<Vec<_>, LoadError>>()?;
        Ok(Self {
            tokenizer,
            inference: QueryFirst::new(inferences),
        })
    }
}

impl Embed for Model {
    fn embed_query(&self, text: &str) -> Result<Vec<f32>, EmbedError> {
        let text = format!("{}{text}", MANIFEST.query_prefix);
        self.inference.query(|inference| inference.embed(&text))
    }

    fn embed_document(&self, text: &str) -> Result<Vec<f32>, EmbedError> {
        let text = format!("{}{text}", MANIFEST.document_prefix);
        self.inference.document(|inference| inference.embed(&text))
    }

    fn count_tokens(&self, text: &str, add_special_tokens: bool) -> Result<usize, EmbedError> {
        count_tokens_with_tokenizer(
            &self.tokenizer,
            MANIFEST.document_prefix,
            text,
            add_special_tokens,
        )
    }

    fn slice_content_tokens<'a>(
        &self,
        text: &'a str,
        max_tokens: usize,
    ) -> Result<&'a str, EmbedError> {
        slice_content_tokens_with_tokenizer(&self.tokenizer, text, max_tokens)
    }
}

impl Inference {
    /// One text, one run: special tokens added, cut at the manifest's
    /// maximum tokens on the right, pooled and normalized.
    fn embed(&mut self, text: &str) -> Result<Vec<f32>, EmbedError> {
        let encoding = self
            .tokenizer
            .encode(text, true)
            .map_err(EmbedError::Tokenize)?;
        let ids: Vec<i64> = encoding.get_ids().iter().map(|&id| i64::from(id)).collect();
        let mask: Vec<i64> = encoding
            .get_attention_mask()
            .iter()
            .map(|&bit| i64::from(bit))
            .collect();
        let tokens = ids.len();
        let shape = [1_usize, tokens];
        let ids = Tensor::from_array((shape, ids)).map_err(EmbedError::Inference)?;
        let mask = Tensor::from_array((shape, mask)).map_err(EmbedError::Inference)?;
        let outputs = if self.takes_token_type_ids {
            let types =
                Tensor::from_array((shape, vec![0_i64; tokens])).map_err(EmbedError::Inference)?;
            self.session.run(ort::inputs![
                "input_ids" => ids,
                "attention_mask" => mask,
                "token_type_ids" => types,
            ])
        } else {
            self.session.run(ort::inputs![
                "input_ids" => ids,
                "attention_mask" => mask,
            ])
        }
        .map_err(EmbedError::Inference)?;
        let output = outputs
            .values()
            .next()
            .ok_or_else(|| EmbedError::Output("no output".to_owned()))?;
        let (shape, data) = output
            .try_extract_tensor::<f32>()
            .map_err(EmbedError::Inference)?;
        let dimension = MANIFEST.dimension;
        let width = match &**shape {
            [_, _, width] => usize::try_from(*width).ok(),
            _ => None,
        };
        if width != Some(dimension) {
            return Err(EmbedError::Output(format!(
                "shape {shape:?}, expected [1, tokens, {dimension}]"
            )));
        }
        let mut vector = match MANIFEST.pooling {
            Pooling::Cls => data
                .get(..dimension)
                .ok_or_else(|| EmbedError::Output(format!("{} values", data.len())))?
                .to_vec(),
        };
        let norm = vector.iter().map(|x| x * x).sum::<f32>().sqrt();
        if !norm.is_normal() {
            return Err(EmbedError::Output(format!("vector norm {norm}")));
        }
        for x in &mut vector {
            *x /= norm;
        }
        Ok(vector)
    }
}

fn count_tokens_with_tokenizer(
    tokenizer: &Tokenizer,
    document_prefix: &str,
    text: &str,
    add_special_tokens: bool,
) -> Result<usize, EmbedError> {
    let encoding = if add_special_tokens && !document_prefix.is_empty() {
        let prefixed = format!("{document_prefix}{text}");
        tokenizer.encode(prefixed, true)
    } else {
        tokenizer.encode(text, add_special_tokens)
    }
    .map_err(EmbedError::Tokenize)?;
    Ok(encoding.len())
}

fn slice_content_tokens_with_tokenizer<'a>(
    tokenizer: &Tokenizer,
    text: &'a str,
    max_tokens: usize,
) -> Result<&'a str, EmbedError> {
    if max_tokens == 0 {
        return Ok("");
    }
    let encoding = tokenizer
        .encode(text, false)
        .map_err(EmbedError::Tokenize)?;
    let offsets = encoding.get_offsets();
    if offsets.len() <= max_tokens {
        return Ok(text);
    }
    let Some(&(_start, end)) = offsets.get(max_tokens - 1) else {
        return Ok(text);
    };
    let prefix = text.get(..end).ok_or_else(|| {
        EmbedError::Output(format!(
            "tokenizer byte offset {end} is not a UTF-8 boundary of a {}-byte text",
            text.len()
        ))
    })?;
    Ok(prefix.trim_end())
}

fn load_untruncated_tokenizer(path: &Path) -> Result<Tokenizer, tokenizers::Error> {
    let mut tokenizer = Tokenizer::from_file(path)?;
    configure_untruncated(&mut tokenizer)?;
    Ok(tokenizer)
}

fn configure_untruncated(tokenizer: &mut Tokenizer) -> Result<(), tokenizers::Error> {
    tokenizer.with_truncation(None)?;
    tokenizer.with_padding(None);
    Ok(())
}

fn with_manifest_truncation(mut tokenizer: Tokenizer) -> Result<Tokenizer, tokenizers::Error> {
    tokenizer.with_truncation(Some(TruncationParams {
        max_length: MANIFEST.max_tokens,
        strategy: TruncationStrategy::LongestFirst,
        stride: 0,
        direction: TruncationDirection::Right,
    }))?;
    tokenizer.with_padding(None);
    Ok(tokenizer)
}

/// Every session starts here. `PreferCPU` keeps ONNX Runtime from placing
/// part of the graph on another device: its default puts nodes on `CoreML` on
/// macOS, four times slower with about seven times the memory (#2867). One
/// intra-op thread runs the model on the caller's thread.
fn session_builder() -> Result<SessionBuilder, ort::Error> {
    Ok(Session::builder(&environment()?)?
        .with_auto_device(AutoDevicePolicy::PreferCPU)?
        .with_optimization_level(GraphOptimizationLevel::All)?
        .with_intra_threads(1)?)
}

/// ONNX Runtime allows one environment per process. `ort` refuses a second
/// one, even after the first is dropped. So every session shares this one,
/// which lives as long as the process.
fn environment() -> Result<Environment, ort::Error> {
    static ENVIRONMENT: Mutex<Option<Environment>> = Mutex::new(None);
    let mut slot = ENVIRONMENT.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(environment) = slot.as_ref() {
        return Ok(environment.clone());
    }
    let environment = ort::init().with_name("coral-embed").build()?;
    *slot = Some(environment.clone());
    Ok(environment)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use tokenizers::models::wordpiece::WordPiece;
    use tokenizers::normalizers::BertNormalizer;
    use tokenizers::pre_tokenizers::bert::BertPreTokenizer;
    use tokenizers::processors::template::TemplateProcessing;

    use super::*;

    /// A minimal `Embed` double that relies on the trait's whitespace-word
    /// default methods for counting and slicing tokens.
    struct WhitespaceDouble;

    impl Embed for WhitespaceDouble {
        fn embed_query(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
            Ok(vec![0.0; MANIFEST.dimension])
        }

        fn embed_document(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
            Ok(vec![0.0; MANIFEST.dimension])
        }
    }

    /// Builds a small in-memory BERT `WordPiece` tokenizer matching the shipped
    /// model's pipeline (`BertNormalizer`, `BertPreTokenizer`, `[CLS]`/`[SEP]`
    /// `TemplateProcessing`, `WordPiece`) with truncation and padding disabled.
    fn synthetic_bert_tokenizer() -> Tokenizer {
        let vocab = [
            ("[PAD]", 0),
            ("[UNK]", 100),
            ("[CLS]", 101),
            ("[SEP]", 102),
            ("alpha", 103),
            ("beta", 104),
            ("gamma", 105),
            ("cafe", 106),
            ("resume", 107),
            ("naive", 108),
            ("un", 109),
            ("##bel", 110),
            ("##iev", 111),
            ("##able", 112),
            ("passage", 113),
            (":", 114),
            ("—", 115),
            ("中", 116),
            ("文", 117),
            ("word", 118),
        ]
        .map(|(token, id)| (token.to_owned(), id));
        let model = WordPiece::builder()
            .vocab(vocab)
            .unk_token("[UNK]".to_owned())
            .build()
            .unwrap();
        let mut tokenizer = Tokenizer::new(model);
        tokenizer
            .with_normalizer(Some(BertNormalizer::new(true, true, None, true)))
            .unwrap();
        tokenizer.with_pre_tokenizer(Some(BertPreTokenizer));
        tokenizer.with_post_processor(Some(
            TemplateProcessing::builder()
                .try_single("[CLS] $A [SEP]")
                .unwrap()
                .special_tokens(vec![("[CLS]", 101), ("[SEP]", 102)])
                .build()
                .unwrap(),
        ));
        // Configure truncation first to verify `configure_untruncated` clears it.
        tokenizer
            .with_truncation(Some(TruncationParams {
                max_length: 8,
                strategy: TruncationStrategy::LongestFirst,
                stride: 0,
                direction: TruncationDirection::Right,
            }))
            .unwrap();
        configure_untruncated(&mut tokenizer).unwrap();
        tokenizer
    }

    #[test]
    fn default_embed_counts_whitespace_words_and_special_tokens() {
        let embed: Arc<dyn Embed> = Arc::new(WhitespaceDouble);
        let cases = [
            ("", false, 0),
            ("", true, 2),
            ("   \t\n  ", false, 0),
            ("   \t\n  ", true, 2),
            ("alpha beta gamma", false, 3),
            ("alpha beta gamma", true, 5),
            ("  alpha\tbeta\n  gamma  ", false, 3),
            ("  alpha\tbeta\n  gamma  ", true, 5),
            ("café — 🚀 delta", false, 4),
            ("café — 🚀 delta", true, 6),
        ];
        for (text, add_special_tokens, expected) in cases {
            assert_eq!(
                embed.count_tokens(text, add_special_tokens).unwrap(),
                expected,
                "text={text:?} add_special_tokens={add_special_tokens}"
            );
        }
    }

    #[test]
    fn default_embed_slices_whitespace_words_safely() {
        let embed: Arc<dyn Embed> = Arc::new(WhitespaceDouble);
        let cases = [
            ("zero budget returns empty", "alpha beta gamma", 0, ""),
            ("empty text with zero budget", "", 0, ""),
            ("empty text with budget", "", 3, ""),
            ("whitespace-only fits budget", "   ", 2, "   "),
            (
                "fewer words than budget returns text",
                "alpha beta",
                5,
                "alpha beta",
            ),
            (
                "exact word count returns text unchanged",
                "alpha beta   ",
                2,
                "alpha beta   ",
            ),
            (
                "more words than budget slices and trims",
                "alpha   beta   gamma",
                2,
                "alpha   beta",
            ),
            (
                "leading whitespace preserved while trailing trimmed",
                "  alpha\tbeta \ngamma",
                2,
                "  alpha\tbeta",
            ),
            (
                "multi-byte UTF-8 boundaries",
                "café résumé naïve",
                2,
                "café résumé",
            ),
            (
                "four-byte emoji at slice boundary",
                "héllo wörld🚀 next",
                2,
                "héllo wörld🚀",
            ),
            (
                "CJK words at slice boundary",
                "日本語 テスト 漢字",
                2,
                "日本語 テスト",
            ),
        ];
        for (case, text, max_tokens, expected) in cases {
            assert_eq!(
                embed.slice_content_tokens(text, max_tokens).unwrap(),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn untruncated_tokenizer_counts_tokens_with_prefix_and_past_max_tokens() {
        let tokenizer = synthetic_bert_tokenizer();
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "", "", false).unwrap(),
            0
        );
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "", "", true).unwrap(),
            2
        );
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "", "alpha unbelievable", false).unwrap(),
            5
        );
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "", "alpha unbelievable", true).unwrap(),
            7
        );
        // Document prefix applies only when `add_special_tokens` is `true`.
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "passage: ", "alpha", false).unwrap(),
            1
        );
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "passage: ", "alpha", true).unwrap(),
            5
        );
        // Exceeding `MANIFEST.max_tokens` (512) must not truncate.
        let long = vec!["word"; 600].join(" ");
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "", &long, false).unwrap(),
            600
        );
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "", &long, true).unwrap(),
            602
        );
    }

    #[test]
    fn untruncated_tokenizer_slices_at_utf8_byte_offsets_and_trims() {
        let tokenizer = synthetic_bert_tokenizer();
        let cases = [
            ("zero budget returns empty", "alpha beta", 0, ""),
            ("empty text with budget", "", 4, ""),
            ("fits under budget", "alpha beta", 5, "alpha beta"),
            (
                "exact token count returns original text",
                "alpha beta   ",
                2,
                "alpha beta   ",
            ),
            (
                "trims trailing whitespace at cut",
                "alpha   beta   gamma",
                2,
                "alpha   beta",
            ),
            (
                "slices mid-wordpiece cleanly",
                "alpha unbelievable gamma",
                3,
                "alpha unbel",
            ),
            (
                "multi-byte accented UTF-8 boundaries",
                "café résumé naïve",
                2,
                "café résumé",
            ),
            (
                "decomposed combining accent stops at a valid UTF-8 boundary",
                "cafe\u{0301} re\u{0301}sume\u{0301} naive",
                2,
                // `BertNormalizer` strips the trailing combining acute accent,
                // so the second token's byte span ends after `'e'`.
                "cafe\u{0301} re\u{0301}sume",
            ),
            (
                "em-dash and emoji UTF-8 boundaries",
                "alpha — 🚀 beta",
                3,
                "alpha — 🚀",
            ),
            (
                "CJK character splitting",
                "alpha 中文 beta",
                3,
                "alpha 中文",
            ),
        ];
        for (case, text, max_tokens, expected) in cases {
            assert_eq!(
                slice_content_tokens_with_tokenizer(&tokenizer, text, max_tokens).unwrap(),
                expected,
                "{case}"
            );
        }
        // Slicing past 512 tokens stays untruncated.
        let long = vec!["word"; 600].join(" ");
        let sliced = slice_content_tokens_with_tokenizer(&tokenizer, &long, 550).unwrap();
        assert_eq!(
            count_tokens_with_tokenizer(&tokenizer, "", sliced, false).unwrap(),
            550
        );
    }

    #[test]
    fn tokenizer_slice_trims_trailing_whitespace_inside_token_offset() {
        // When a token's byte offset includes trailing whitespace, slicing trims it.
        let vocab = [("alpha   ", 0), ("beta", 1)].map(|(token, id)| (token.to_owned(), id));
        let model = WordPiece::builder().vocab(vocab).build().unwrap();
        let mut tokenizer = Tokenizer::new(model);
        tokenizer.with_pre_tokenizer(Some(
            tokenizers::pre_tokenizers::split::Split::new(
                "beta",
                tokenizers::SplitDelimiterBehavior::Isolated,
                false,
            )
            .unwrap(),
        ));
        configure_untruncated(&mut tokenizer).unwrap();

        assert_eq!(
            slice_content_tokens_with_tokenizer(&tokenizer, "alpha   beta", 1).unwrap(),
            "alpha"
        );
    }

    #[test]
    fn model_is_send_and_sync() {
        const fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Model>();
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

    /// Without `PreferCPU`, ONNX Runtime puts part of the graph on `CoreML` on
    /// macOS. Elsewhere no other device is registered, so this test can fail
    /// only on macOS.
    #[test]
    #[ignore = "loads the model; set CORAL_EMBED_MODEL_DIR"]
    fn every_node_runs_on_the_cpu() {
        let dir = model_dir();
        let profile = tempfile::tempdir().unwrap();
        let session = session_builder()
            .unwrap()
            .with_profiling(profile.path().join("profile"))
            .unwrap()
            .commit_from_file(dir.join(MANIFEST.model_file.name))
            .unwrap();
        let tokenizer =
            load_untruncated_tokenizer(&dir.join(MANIFEST.tokenizer_file.name)).unwrap();
        let mut inference = Inference {
            tokenizer: with_manifest_truncation(tokenizer).unwrap(),
            session,
            takes_token_type_ids: true,
        };
        inference
            .embed("List the open pull requests of a repository.")
            .unwrap();
        let file = inference.session.end_profiling().unwrap();
        let events: Vec<serde_json::Value> =
            serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
        let providers: std::collections::BTreeSet<&str> = events
            .iter()
            .filter(|event| event.get("cat").and_then(serde_json::Value::as_str) == Some("Node"))
            .filter_map(|event| event.pointer("/args/provider")?.as_str())
            .collect();
        assert_eq!(
            providers,
            std::collections::BTreeSet::from(["CPUExecutionProvider"])
        );
    }
}
