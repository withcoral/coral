//! The nearest Discoverable Call Paths to a path that names nothing the
//! caller can call, so a Program can correct a guessed path without a
//! separate search. Only Tools of the path's own Call Root are suggested,
//! and only ones the caller can already discover: under `coral.private`,
//! the caller's own Private Tools, and under `coral.shared`, the Workspace's
//! Shared Tools.

use std::collections::BTreeSet;
use std::sync::Arc;

use coral_db::Transaction;
use coral_telemetry::safe;

use crate::retriever::{
    EntityRetriever, LexicalReason, QueryError, QueryRequest, RequestContext, VisibilitySnapshot,
    abandon_query, begin_query, end_query,
};
use crate::{CallPath, EntityKind, Error, ProviderCallRoot, ProviderFilter, query_terms};

/// The most Call Paths one missing path names.
pub const SUGGESTIONS_MAX: usize = 3;

/// Words that change no name's meaning, so `retrievePage` and
/// `retrieveAPage` name the same words.
const FILLER_WORDS: [&str; 3] = ["a", "an", "the"];

/// The shortest word that matches a longer one it starts.
const SHORTEST_WORD_STEM: usize = 3;

/// Up to [`SUGGESTIONS_MAX`] Call Paths near `written`, nearest first:
/// each Tool of its Call Root whose last segment has the same words, in
/// Call Path order, then the Tools a ranked query of its words under that
/// root finds: first those whose own path shares a word with `written`,
/// then the rest, each in rank order. None when the root is not one the
/// caller can search.
///
/// The ranked query reads every text of a Tool, its schema text too, so a
/// Tool whose types merely mention a word can rank first. A path names a
/// Tool, so a Tool named with one of its words is nearer.
///
/// The exact match reads the catalog, not the index, so it still answers
/// while ranking is down; a ranking failure leaves only the exact matches.
pub(crate) async fn suggestions(
    transaction: &mut Transaction<'_>,
    context: RequestContext<'_>,
    retrievers: &[Arc<dyn EntityRetriever>],
    visibility: &mut VisibilitySnapshot,
    written: &str,
) -> Result<Vec<String>, Error> {
    let Some((call_root, relative_path)) = ProviderCallRoot::split_call_path(written) else {
        return Ok(Vec::new());
    };
    let kind = match call_root {
        ProviderCallRoot::Owner(_)
        | ProviderCallRoot::CoralDefined(coral_provider::CoralDefinedProvider::Builtin) => {
            EntityKind::ProviderTool
        }
        // The caller's own Private Tools are the Entities under its Private
        // root.
        ProviderCallRoot::CoralDefined(coral_provider::CoralDefinedProvider::Private) => {
            EntityKind::PrivateTool
        }
        // Every Principal of the Workspace discovers its Shared Tools.
        ProviderCallRoot::CoralDefined(coral_provider::CoralDefinedProvider::Shared) => {
            EntityKind::SharedTool
        }
    };
    let Some(tools) = retrievers.iter().find(|retriever| retriever.kind() == kind) else {
        return Ok(Vec::new());
    };
    let Some(listed) =
        listed_paths(transaction, context, tools.as_ref(), &call_root, visibility).await?
    else {
        return Ok(Vec::new());
    };
    let leaf = leaf_words(relative_path);
    let mut exact = listed
        .iter()
        .map(CallPath::as_str)
        .filter(|path| {
            *path != written
                && ProviderCallRoot::split_call_path(path)
                    .is_some_and(|(_root, relative)| leaf_words(relative) == leaf)
        })
        .map(str::to_owned)
        .collect::<Vec<_>>();
    exact.sort();
    let mut suggested = exact;
    suggested.truncate(SUGGESTIONS_MAX);
    if suggested.len() == SUGGESTIONS_MAX {
        return Ok(suggested);
    }
    let words = words(relative_path);
    if words.is_empty() {
        return Ok(suggested);
    }
    let terms = query_terms(&words.join(" "));
    begin_query(transaction).await?;
    let provider_filter = ProviderFilter::one(&call_root);
    let window = match tools
        .query(
            transaction,
            context,
            &QueryRequest {
                terms: &terms,
                // A path near a missing one is near by its words.
                vector: Err(LexicalReason::Disabled),
                provider_filter: &provider_filter,
                window: SUGGESTIONS_MAX * 2,
            },
            visibility,
        )
        .await
    {
        Ok(answer) => {
            end_query(transaction).await?;
            answer.window
        }
        Err(QueryError::Retriever(error)) => {
            abandon_query(transaction).await?;
            tracing::error!(
                coral.search.retriever = safe::kind(tools.kind().as_str()),
                coral.workspace.id = safe::id(&context.workspace_id),
                error.type = safe::kind(error.code()),
                "a Universal Search retriever could not rank the paths near a missing one"
            );
            Vec::new()
        }
        Err(QueryError::Shared(error)) => return Err(error),
    };
    let written_words = path_words(relative_path);
    let (named, others): (Vec<_>, Vec<_>) = window.into_iter().partition(|entry| {
        ProviderCallRoot::split_call_path(entry.entity.call_path().as_str()).is_some_and(
            |(_root, relative)| {
                path_words(relative)
                    .iter()
                    .any(|word| written_words.iter().any(|written| same_word(word, written)))
            },
        )
    });
    for entry in named.into_iter().chain(others) {
        let path = entry.entity.call_path().as_str();
        if suggested.len() == SUGGESTIONS_MAX {
            break;
        }
        if path != written && !suggested.iter().any(|known| known == path) {
            suggested.push(path.to_owned());
        }
    }
    Ok(suggested)
}

/// The Call Path of every Entity that `tools` lists under `call_root`, listed
/// once per request. `None` when the caller cannot search the root.
async fn listed_paths(
    transaction: &mut Transaction<'_>,
    context: RequestContext<'_>,
    tools: &dyn EntityRetriever,
    call_root: &ProviderCallRoot,
    visibility: &mut VisibilitySnapshot,
) -> Result<Option<Arc<[CallPath]>>, Error> {
    if let Some(listed) = visibility.suggestion_paths.get(call_root) {
        return Ok(Some(Arc::clone(listed)));
    }
    let listed = match tools
        .list(
            transaction,
            context,
            &ProviderFilter::one(call_root),
            visibility,
        )
        .await
    {
        Ok(listing) => listing
            .entities
            .iter()
            .map(|entity| entity.call_path().clone())
            .collect::<Arc<[_]>>(),
        Err(Error::UnknownProviderCallRoot { .. }) => return Ok(None),
        Err(error) => return Err(error),
    };
    visibility
        .suggestion_paths
        .insert(call_root.clone(), Arc::clone(&listed));
    Ok(Some(listed))
}

/// The distinct words of a Call Path's last segment, without filler words.
fn leaf_words(relative_path: &str) -> BTreeSet<String> {
    let leaf = relative_path.rsplit('.').next().unwrap_or(relative_path);
    path_words(leaf)
}

/// The distinct words of every segment of `relative_path`, without filler
/// words.
fn path_words(relative_path: &str) -> BTreeSet<String> {
    words(relative_path)
        .into_iter()
        .filter(|word| !FILLER_WORDS.contains(&word.as_str()))
        .collect()
}

/// Whether two path words are one word: equal, or one starts with the other
/// and is at least [`SHORTEST_WORD_STEM`] characters long, as `repo` and
/// `repos`, or `org` and `organization`, are.
fn same_word(one: &str, other: &str) -> bool {
    let (shorter, longer) = if one.len() <= other.len() {
        (one, other)
    } else {
        (other, one)
    };
    shorter == longer
        || (shorter.chars().count() >= SHORTEST_WORD_STEM && longer.starts_with(shorter))
}

/// The lowercase words of `text`: split on every character that is not a
/// letter or digit, and where camelCase starts a word. A run of capitals is
/// one word, apart from a last capital that starts a lowercase word, so
/// `retrieveAPage` is `retrieve a page`, `getHTTPStatus` is
/// `get http status`, and `listURLs` is `list urls`.
fn words(text: &str) -> Vec<String> {
    let mut words = Vec::new();
    for part in text
        .split(|character: char| !character.is_alphanumeric())
        .filter(|part| !part.is_empty())
    {
        let characters = part.chars().collect::<Vec<_>>();
        let mut word = String::new();
        for (index, &character) in characters.iter().enumerate() {
            let previous = index.checked_sub(1).and_then(|at| characters.get(at));
            let next = characters.get(index + 1);
            let starts_word = character.is_uppercase()
                && previous.is_some_and(|previous| {
                    previous.is_lowercase()
                        || previous.is_numeric()
                        || (previous.is_uppercase()
                            && next.is_some_and(|next| next.is_lowercase())
                            // A plural `s` after an acronym ends it: `URLs`.
                            && !(next == Some(&'s') && characters.get(index + 2).is_none()))
                });
            if starts_word && !word.is_empty() {
                words.push(std::mem::take(&mut word));
            }
            word.extend(character.to_lowercase());
        }
        if !word.is_empty() {
            words.push(word);
        }
    }
    words
}

#[cfg(test)]
mod tests {
    use super::{leaf_words, same_word, words};

    #[test]
    fn words_split_separators_and_camel_case() {
        for (text, expected) in [
            ("retrieveAPage", &["retrieve", "a", "page"][..]),
            ("retrievePage", &["retrieve", "page"]),
            ("get_repo-content", &["get", "repo", "content"]),
            ("getHTTPStatus", &["get", "http", "status"]),
            ("listURLs", &["list", "urls"]),
            ("v2Get", &["v2", "get"]),
            ("", &[]),
        ] {
            assert_eq!(words(text), expected, "{text}");
        }
    }

    #[test]
    fn a_leaf_matches_without_filler_words_or_its_namespace() {
        assert_eq!(
            leaf_words("retrievePage"),
            leaf_words("pages.retrieveAPage")
        );
        assert_ne!(leaf_words("getRepo"), leaf_words("repos.get"));
    }

    #[test]
    fn a_word_matches_the_longer_word_it_starts() {
        for (one, other, same) in [
            ("repo", "repos", true),
            ("organization", "org", true),
            ("policy", "policy", true),
            ("retrieve", "retrievers", true),
            ("get", "getter", true),
            ("a", "add", false),
            ("ge", "get", false),
            ("policy", "providers", false),
            // Characters count, not bytes: `é` and `你` are one each.
            ("é", "éte", false),
            ("你", "你好", false),
            ("你好吗", "你好吗们", true),
        ] {
            assert_eq!(same_word(one, other), same, "{one} {other}");
        }
    }
}
