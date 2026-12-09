use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;

use serde_json::Value;

use crate::{
    CatalogDiagnostic, DeclarationPath, ExecutionBinding, SchemaGraph, SchemaId, SearchableTool,
};

const MAX_SEARCH_FIELDS: usize = 8_192;
const MAX_SCHEMA_DEPTH: usize = 64;

/// One typed declaration-path contributor in prepared search material.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclarationIndexEntry {
    path: DeclarationPath,
    text: String,
    is_success_output: bool,
}

impl DeclarationIndexEntry {
    fn new(path: DeclarationPath, text: impl Into<String>, is_success_output: bool) -> Self {
        Self {
            path,
            text: text.into(),
            is_success_output,
        }
    }

    /// Returns the validated callable-rooted public path.
    #[must_use]
    pub const fn path(&self) -> &DeclarationPath {
        &self.path
    }

    /// Returns lexical material associated with this path.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Returns whether this path was reached from a 2xx HTTP response or a
    /// declared MCP or Built-in output schema.
    #[must_use]
    pub const fn is_success_output(&self) -> bool {
        self.is_success_output
    }
}

/// A stored Generation's schema graph, ready to rebuild the declaration
/// fields of any of its Tools by the current rules: the TypeScript
/// projection materialization uses, then the breadth-first walk. Only Universal
/// Search runs the walk, after the Generation is stored (ADR 0017).
///
/// Loading and naming a large graph costs far more than one Tool's walk,
/// so a caller that needs several Tools of one Generation keeps one of
/// these. The names are built on first use.
pub struct StoredDeclarationFields {
    graph: SchemaGraph,
    openapi_names: OnceCell<crate::schema::TypeScriptNames>,
    mcp_names: OnceCell<crate::schema::TypeScriptNames>,
}

impl StoredDeclarationFields {
    /// Prepares fields from one stored Generation's schema graph.
    #[must_use]
    pub const fn new(graph: SchemaGraph) -> Self {
        Self {
            graph,
            openapi_names: OnceCell::new(),
            mcp_names: OnceCell::new(),
        }
    }

    /// Rebuilds the declaration fields of a Tool as the search index reads
    /// it, and the warnings its walk left.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::CorruptData`] when the stored Tool's input
    /// declaration can no longer be read.
    pub fn searchable_tool(
        &self,
        tool: &SearchableTool,
    ) -> Result<PreparedDeclarationFields, crate::Error> {
        self.fields(tool.execution_binding(), tool.input_schema())
    }

    fn fields(
        &self,
        binding: &ExecutionBinding,
        input_schema: &SchemaId,
    ) -> Result<PreparedDeclarationFields, crate::Error> {
        let graph = &self.graph;
        let input_declared = match binding {
            ExecutionBinding::Http(binding) => crate::openapi::declares_input(
                input_schema,
                binding,
                graph,
                self.openapi_names
                    .get_or_init(|| crate::openapi::typescript_names(graph)),
            ),
            ExecutionBinding::Mcp(binding) => crate::mcp::declares_input(
                input_schema,
                binding,
                graph,
                self.mcp_names
                    .get_or_init(|| crate::mcp::typescript_names(graph)),
            ),
            // A built-in Tool's input is one object, whose members, if it
            // has any, are indexed; a Private Tool's declaration is its own.
            ExecutionBinding::Builtin(_) | ExecutionBinding::Code(_) => Ok(true),
        };
        input_declared
            .map(|input_declared| {
                prepare_tool_declaration_fields(binding, input_schema, input_declared, graph)
            })
            .map_err(|_diagnostic| {
                crate::Error::CorruptData(
                    "a stored Tool's input declaration cannot be read".to_string(),
                )
            })
    }
}

#[derive(Clone, Copy)]
struct EvidenceProjection {
    direction: crate::schema::Direction,
    honor_property_access: bool,
    is_success_output: bool,
}

/// Declaration fields for one Tool, and the warnings the walk left:
/// at most one for a schema it could not read and one for the field bound.
/// The warnings concern search only; they never reach the Tool (ADR 0017).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedDeclarationFields {
    pub(crate) entries: Vec<DeclarationIndexEntry>,
    pub(crate) warnings: Vec<CatalogDiagnostic>,
}

impl PreparedDeclarationFields {
    /// Returns the readable declaration paths with the values the schema lists.
    #[must_use]
    pub fn entries(&self) -> &[DeclarationIndexEntry] {
        &self.entries
    }

    /// Returns the warnings the walk left.
    #[must_use]
    pub fn warnings(&self) -> &[CatalogDiagnostic] {
        &self.warnings
    }

    /// Returns the fields without the warnings.
    #[must_use]
    pub fn into_entries(self) -> Vec<DeclarationIndexEntry> {
        self.entries
    }
}

/// Indexes a Tool's input and output declarations breadth-first.
///
/// The walk never fails the Tool (ADR 0017). When the field bound is
/// reached it stops and keeps the shallower fields. When the schema graph
/// cannot be read it stops and keeps the fields indexed so far. Each case
/// leaves its own warning, both when both apply, and the Tool stays
/// available.
pub(crate) fn prepare_tool_declaration_fields(
    binding: &ExecutionBinding,
    input_schema: &SchemaId,
    input_declared: bool,
    graph: &SchemaGraph,
) -> PreparedDeclarationFields {
    let mut walk = DeclarationWalk::new(graph);
    let mut warnings = Vec::new();
    if let Err(unreadable) = walk_declarations(&mut walk, binding, input_schema, input_declared) {
        warnings.push(unreadable);
    }
    if walk.omitted {
        warnings.push(truncation_warning());
    }
    let entries = walk
        .fields
        .into_iter()
        .map(|(path, field)| {
            let text = field.values.into_iter().collect::<Vec<_>>().join("\n");
            DeclarationIndexEntry::new(path, text, field.is_success_output)
        })
        .collect();
    PreparedDeclarationFields { entries, warnings }
}

/// Walks every root of the Tool. `Err` carries the warning for a schema
/// graph the walk cannot read, never an Error diagnostic; the fields indexed
/// before it stay in `walk`.
fn walk_declarations(
    walk: &mut DeclarationWalk<'_>,
    binding: &ExecutionBinding,
    input_schema: &SchemaId,
    input_declared: bool,
) -> Result<(), CatalogDiagnostic> {
    let honor_property_access = matches!(binding, ExecutionBinding::Http(_));
    if input_declared {
        walk.index_root(
            input_schema,
            &DeclarationPath::input(),
            EvidenceProjection {
                direction: crate::schema::Direction::Input,
                honor_property_access,
                is_success_output: false,
            },
        )?;
    }
    match binding {
        ExecutionBinding::Http(binding) => {
            let output_path = DeclarationPath::result()
                .property("data")
                .ok_or_else(invalid_index)?;
            // Walk 2xx roots before non-2xx roots so every `(SchemaId, DeclarationPath)`
            // reached from a 2xx response is visited once with `is_success_output = true`
            // before non-2xx siblings at the same breadth-first level.
            for is_success_output in [true, false] {
                let output_projection = EvidenceProjection {
                    direction: crate::schema::Direction::Output,
                    honor_property_access,
                    is_success_output,
                };
                for response in binding
                    .responses()
                    .iter()
                    .filter(|response| response.status().is_success() == is_success_output)
                {
                    for content in response.content() {
                        walk.index_root(content.schema(), &output_path, output_projection)?;
                    }
                }
            }
        }
        ExecutionBinding::Mcp(binding) => {
            if let Some(output_schema) = binding.output_schema() {
                let output_path = DeclarationPath::result()
                    .property("data")
                    .and_then(|path| path.property("structuredContent"))
                    .ok_or_else(invalid_index)?;
                walk.index_root(
                    output_schema,
                    &output_path,
                    EvidenceProjection {
                        direction: crate::schema::Direction::Output,
                        honor_property_access,
                        is_success_output: true,
                    },
                )?;
            }
        }
        ExecutionBinding::Builtin(binding) => {
            let output_path = DeclarationPath::result()
                .property("data")
                .ok_or_else(invalid_index)?;
            walk.index_root(
                binding.output_schema(),
                &output_path,
                EvidenceProjection {
                    direction: crate::schema::Direction::Output,
                    honor_property_access,
                    is_success_output: true,
                },
            )?;
        }
        // Universal Search finds Private Tools through coral-tools.
        ExecutionBinding::Code(_) => {}
    }
    walk.drain()
}

/// The field bound stopped the walk; the shallower fields are indexed.
fn truncation_warning() -> CatalogDiagnostic {
    CatalogDiagnostic::warning(
        "tool_search_material_truncated",
        "a Tool exceeds the Universal Search bound; only its shallower fields are indexed",
    )
}

/// One schema reference being resolved, linked to the references above it.
///
/// Queued nodes each carry their own ancestry; the shared tail avoids copying
/// a set per node.
struct Ancestor {
    schema: SchemaId,
    parent: Ancestry,
}

type Ancestry = Option<Rc<Ancestor>>;

fn is_resolving(ancestry: &Ancestry, schema: &SchemaId) -> bool {
    let mut current = ancestry.as_deref();
    while let Some(ancestor) = current {
        if &ancestor.schema == schema {
            return true;
        }
        current = ancestor.parent.as_deref();
    }
    false
}

type ChildSchemas<'g> = Box<dyn Iterator<Item = (&'g Value, DeclarationPath)> + 'g>;

/// One parent's child declaration paths, waiting for the walk to reach their level.
///
/// Children are produced one at a time, so the queue holds one entry per
/// parent rather than one per child.
struct PendingChildren<'g> {
    children: ChildSchemas<'g>,
    projection: EvidenceProjection,
    depth: usize,
    ancestry: Ancestry,
}

struct IndexedField {
    values: BTreeSet<String>,
    is_success_output: bool,
}

/// Breadth-first declaration walk shared by every root of one Tool.
///
/// Work at one path (references and composition branches) runs inline;
/// child paths join the queue, so all roots advance one level at a time.
struct DeclarationWalk<'g> {
    graph: &'g SchemaGraph,
    queue: VecDeque<PendingChildren<'g>>,
    visited: BTreeSet<(SchemaId, DeclarationPath)>,
    fields: BTreeMap<DeclarationPath, IndexedField>,
    omitted: bool,
}

impl<'g> DeclarationWalk<'g> {
    fn new(graph: &'g SchemaGraph) -> Self {
        Self {
            graph,
            queue: VecDeque::new(),
            visited: BTreeSet::new(),
            fields: BTreeMap::new(),
            omitted: false,
        }
    }

    fn index_root(
        &mut self,
        schema: &SchemaId,
        path: &DeclarationPath,
        projection: EvidenceProjection,
    ) -> Result<(), CatalogDiagnostic> {
        self.index_reference(schema, path, projection, 0, &None)
    }

    fn drain(&mut self) -> Result<(), CatalogDiagnostic> {
        while let Some(mut pending) = self.queue.pop_front() {
            if self.omitted && self.fields.len() >= MAX_SEARCH_FIELDS {
                self.queue.clear();
                break;
            }
            let Some((schema, path)) = pending.children.next() else {
                continue;
            };
            self.index_value(
                schema,
                &path,
                pending.projection,
                pending.depth,
                &pending.ancestry,
            )?;
            // The parent's remaining children stay ahead of anything queued above.
            self.queue.push_front(pending);
        }
        Ok(())
    }

    fn enqueue(
        &mut self,
        children: impl Iterator<Item = (&'g Value, DeclarationPath)> + 'g,
        projection: EvidenceProjection,
        depth: usize,
        ancestry: &Ancestry,
    ) {
        self.queue.push_back(PendingChildren {
            children: Box::new(children),
            projection,
            depth,
            ancestry: ancestry.clone(),
        });
        debug_assert!(
            self.queue.len() <= MAX_SEARCH_FIELDS,
            "one queue entry per parent keeps the walk within the field bound"
        );
    }

    fn index_reference(
        &mut self,
        schema_id: &SchemaId,
        path: &DeclarationPath,
        projection: EvidenceProjection,
        depth: usize,
        ancestry: &Ancestry,
    ) -> Result<(), CatalogDiagnostic> {
        if depth > MAX_SCHEMA_DEPTH {
            self.omitted = true;
            return Ok(());
        }
        if is_resolving(ancestry, schema_id)
            || !self.visited.insert((schema_id.clone(), path.clone()))
        {
            return Ok(());
        }
        let schema = self.graph.schema(schema_id).ok_or_else(invalid_index)?;
        let ancestry = Some(Rc::new(Ancestor {
            schema: schema_id.clone(),
            parent: ancestry.clone(),
        }));
        self.index_value(schema, path, projection, depth, &ancestry)
    }

    fn index_value(
        &mut self,
        schema: &'g Value,
        path: &DeclarationPath,
        projection: EvidenceProjection,
        depth: usize,
        ancestry: &Ancestry,
    ) -> Result<(), CatalogDiagnostic> {
        if depth > MAX_SCHEMA_DEPTH {
            self.omitted = true;
            return Ok(());
        }
        let Some(object) = schema.as_object() else {
            self.add_field(path, &schema.to_string(), projection.is_success_output);
            return Ok(());
        };

        let mut descriptors = vec![path.as_str().to_string()];
        for name in [
            "title",
            "description",
            "format",
            "contentEncoding",
            "contentMediaType",
        ] {
            if let Some(value) = object.get(name).and_then(Value::as_str) {
                descriptors.push(value.to_string());
            }
        }
        if let Some(kind) = object.get("type") {
            append_json_descriptor(&mut descriptors, kind)?;
        }
        for name in ["const", "enum", "default", "examples"] {
            if let Some(value) = object.get(name) {
                append_json_descriptor(&mut descriptors, value)?;
            }
        }
        if let Some(reference) = object.get("$ref").and_then(Value::as_str)
            && self.graph.semantics() == crate::SchemaSemantics::OpenApiV3_0
        {
            return self.index_reference(
                &referenced_schema(self.graph, reference)?,
                path,
                projection,
                depth + 1,
                ancestry,
            );
        }
        self.add_field(path, &descriptors.join("\n"), projection.is_success_output);

        if let Some(reference) = object.get("$ref").and_then(Value::as_str) {
            self.index_reference(
                &referenced_schema(self.graph, reference)?,
                path,
                projection,
                depth + 1,
                ancestry,
            )?;
        }
        if object.contains_key("const") || object.contains_key("enum") {
            return Ok(());
        }
        for keyword in ["oneOf", "anyOf", "allOf"] {
            if let Some(branches) = object.get(keyword) {
                for branch in branches.as_array().ok_or_else(invalid_index)? {
                    self.index_value(branch, path, projection, depth + 1, ancestry)?;
                }
                return Ok(());
            }
        }
        if ["not", "if", "then", "else"]
            .iter()
            .any(|keyword| object.contains_key(*keyword))
        {
            return Ok(());
        }

        match object.get("type") {
            Some(Value::String(kind)) => {
                self.index_kind_children(object, kind, path, projection, depth, ancestry)?;
            }
            Some(Value::Array(kinds)) => {
                for kind in kinds {
                    self.index_kind_children(
                        object,
                        kind.as_str().ok_or_else(invalid_index)?,
                        path,
                        projection,
                        depth,
                        ancestry,
                    )?;
                }
            }
            Some(_) => return Err(invalid_index()),
            None if object.contains_key("properties")
                || object.contains_key("additionalProperties")
                || object.contains_key("patternProperties") =>
            {
                self.index_object_children(object, path, projection, depth, ancestry)?;
            }
            None => {}
        }
        Ok(())
    }

    fn index_kind_children(
        &mut self,
        schema: &'g serde_json::Map<String, Value>,
        kind: &str,
        path: &DeclarationPath,
        projection: EvidenceProjection,
        depth: usize,
        ancestry: &Ancestry,
    ) -> Result<(), CatalogDiagnostic> {
        match kind {
            "array" => self.index_array_children(schema, path, projection, depth, ancestry),
            "object" => self.index_object_children(schema, path, projection, depth, ancestry),
            "null" | "boolean" | "integer" | "number" | "string" => Ok(()),
            _ => Err(invalid_index()),
        }
    }

    fn index_array_children(
        &mut self,
        schema: &'g serde_json::Map<String, Value>,
        path: &DeclarationPath,
        projection: EvidenceProjection,
        depth: usize,
        ancestry: &Ancestry,
    ) -> Result<(), CatalogDiagnostic> {
        let Some(item_path) = path.array_element() else {
            return Ok(());
        };
        let prefix_items = match schema.get("prefixItems") {
            Some(prefix_items) => prefix_items
                .as_array()
                .ok_or_else(invalid_index)?
                .as_slice(),
            None => &[],
        };
        let items = match schema.get("items") {
            Some(Value::Bool(false)) | None => None,
            Some(items) => Some(items),
        };
        if prefix_items.is_empty() && items.is_none() {
            self.add_field(&item_path, item_path.as_str(), projection.is_success_output);
            return Ok(());
        }
        let children = prefix_items
            .iter()
            .chain(items)
            .map(move |item| (item, item_path.clone()));
        self.enqueue(children, projection, depth + 1, ancestry);
        Ok(())
    }

    fn index_object_children(
        &mut self,
        schema: &'g serde_json::Map<String, Value>,
        path: &DeclarationPath,
        projection: EvidenceProjection,
        depth: usize,
        ancestry: &Ancestry,
    ) -> Result<(), CatalogDiagnostic> {
        let properties = match schema.get("properties") {
            Some(properties) => Some(properties.as_object().ok_or_else(invalid_index)?),
            None => None,
        };
        let index_path = path.index();
        let additional = match schema.get("additionalProperties") {
            Some(Value::Bool(false)) => None,
            Some(Value::Bool(true)) | None => {
                if let Some(index_path) = &index_path {
                    self.add_field(
                        index_path,
                        index_path.as_str(),
                        projection.is_success_output,
                    );
                }
                None
            }
            Some(additional) => Some(additional),
        };
        let patterns = match (schema.get("patternProperties"), &index_path) {
            (Some(patterns), Some(_)) => Some(patterns.as_object().ok_or_else(invalid_index)?),
            _ => None,
        };
        let parent_path = path.clone();
        let property_children = properties
            .into_iter()
            .flatten()
            .filter(move |(_, child)| {
                crate::schema::property_is_visible(
                    child,
                    projection.direction,
                    projection.honor_property_access,
                )
            })
            .filter_map(move |(name, child)| Some((child, parent_path.property(name)?)));
        let index_children = index_path.into_iter().flat_map(move |index_path| {
            additional
                .into_iter()
                .chain(patterns.into_iter().flat_map(serde_json::Map::values))
                .map(move |child| (child, index_path.clone()))
        });
        self.enqueue(
            property_children.chain(index_children),
            projection,
            depth + 1,
            ancestry,
        );
        Ok(())
    }

    /// Records one descriptor, refusing new paths once the field bound is full.
    fn add_field(&mut self, path: &DeclarationPath, text: &str, is_success_output: bool) {
        if let Some(field) = self.fields.get_mut(path) {
            field.values.insert(text.to_string());
            field.is_success_output |= is_success_output;
        } else if self.fields.len() < MAX_SEARCH_FIELDS {
            self.fields.insert(
                path.clone(),
                IndexedField {
                    values: BTreeSet::from([text.to_string()]),
                    is_success_output,
                },
            );
        } else {
            self.omitted = true;
        }
    }
}

fn referenced_schema(graph: &SchemaGraph, reference: &str) -> Result<SchemaId, CatalogDiagnostic> {
    if reference.starts_with("schema_") {
        SchemaId::from_storage(reference.to_string()).map_err(|_error| invalid_index())
    } else {
        graph
            .schema_id_for_source(reference)
            .cloned()
            .ok_or_else(invalid_index)
    }
}

fn append_json_descriptor(
    descriptors: &mut Vec<String>,
    value: &Value,
) -> Result<(), CatalogDiagnostic> {
    let encoded = serde_json::to_string(value).map_err(|_error| invalid_index())?;
    descriptors.push(encoded);
    Ok(())
}

/// The walk met a schema it cannot read. A warning, never an error: the
/// Tool stays available with the fields indexed before it (ADR 0017).
fn invalid_index() -> CatalogDiagnostic {
    CatalogDiagnostic::warning(
        "invalid_tool_search_material",
        "part of a Tool cannot be represented in Universal Search material; only its readable fields are indexed",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn graph(schemas: &[(&str, Value)]) -> SchemaGraph {
        let entries = schemas
            .iter()
            .map(|(source, schema)| {
                (
                    source.to_string(),
                    SchemaId::for_source(source),
                    schema.clone(),
                )
            })
            .collect::<Vec<_>>();
        SchemaGraph::new(
            crate::SchemaSemantics::JsonSchema2020_12,
            entries
                .iter()
                .map(|(_, id, schema)| (id.clone(), schema.clone()))
                .collect(),
            entries
                .iter()
                .map(|(source, id, _)| (source.clone(), id.clone()))
                .collect(),
        )
        .expect("valid test graph")
    }

    fn mcp_binding(input: &str, output: Option<&str>) -> ExecutionBinding {
        ExecutionBinding::Mcp(crate::McpExecutionBinding::new(
            "2025-06-18".to_string(),
            crate::McpTransport::StreamableHttp,
            "https://mcp.example.test".to_string(),
            crate::McpInvocationMethod::CallTool,
            Some("tool".to_string()),
            None,
            SchemaId::for_source(input),
            output.map(SchemaId::for_source),
            None,
            None,
            None,
        ))
    }

    fn wide_object(count: usize) -> Value {
        let properties = (0..count)
            .map(|index| {
                (
                    format!("f{index:05}"),
                    serde_json::json!({"type": "boolean"}),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        serde_json::json!({"type": "object", "properties": properties})
    }

    fn indexed_paths(fields: &[DeclarationIndexEntry]) -> BTreeSet<&str> {
        fields.iter().map(|field| field.path().as_str()).collect()
    }

    #[test]
    fn oversized_declaration_keeps_shallow_fields_and_warns() {
        // "deep" sorts before "shallow", so a depth-first walk would spend the
        // whole bound inside "deep" before it reached "shallow".
        let graph = graph(&[(
            "input",
            serde_json::json!({
                "type": "object",
                "properties": {
                    "deep": wide_object(MAX_SEARCH_FIELDS + 100),
                    "shallow": {"type": "string"},
                },
            }),
        )]);

        let prepared = prepare_tool_declaration_fields(
            &mcp_binding("input", None),
            &SchemaId::for_source("input"),
            true,
            &graph,
        );

        let paths = indexed_paths(&prepared.entries);
        assert_eq!(paths.len(), MAX_SEARCH_FIELDS);
        assert!(paths.contains("input.deep"));
        assert!(paths.contains("input.shallow"));
        assert_eq!(prepared.warnings.len(), 1);
        let warning = prepared.warnings.first().expect("one warning");
        assert_eq!(warning.code(), "tool_search_material_truncated");
        assert_eq!(
            warning.severity(),
            crate::CatalogDiagnosticSeverity::Warning
        );
    }

    #[test]
    fn oversized_input_does_not_starve_the_output_root() {
        let graph = graph(&[
            (
                "input",
                serde_json::json!({
                    "type": "object",
                    "properties": {"wide": wide_object(MAX_SEARCH_FIELDS + 100)},
                }),
            ),
            (
                "output",
                serde_json::json!({
                    "type": "object",
                    "properties": {"name": {"type": "string"}},
                }),
            ),
        ]);

        let prepared = prepare_tool_declaration_fields(
            &mcp_binding("input", Some("output")),
            &SchemaId::for_source("input"),
            true,
            &graph,
        );

        assert!(indexed_paths(&prepared.entries).contains("result.data.structuredContent.name"));
        assert_ne!(prepared.warnings, [] as [CatalogDiagnostic; 0]);
    }

    #[test]
    fn fan_out_through_references_keeps_the_queue_bounded() {
        // Three small schemas expand to a billion paths. Queuing every child
        // path up front would hold millions of entries before the bound stops
        // the walk.
        let fan_out = |target: &str| {
            let target = SchemaId::for_source(target);
            let properties = (0..1_000)
                .map(|index| {
                    (
                        format!("f{index:04}"),
                        serde_json::json!({"$ref": target.as_str()}),
                    )
                })
                .collect::<serde_json::Map<_, _>>();
            serde_json::json!({"type": "object", "properties": properties})
        };
        let graph = graph(&[
            ("a", fan_out("b")),
            ("b", fan_out("c")),
            ("c", wide_object(1_000)),
        ]);

        let mut walk = DeclarationWalk::new(&graph);
        walk.index_root(
            &SchemaId::for_source("a"),
            &DeclarationPath::input(),
            EvidenceProjection {
                direction: crate::schema::Direction::Input,
                honor_property_access: false,
                is_success_output: false,
            },
        )
        .expect("root");
        walk.drain().expect("walk");

        // `enqueue` asserts the queue bound on every push in debug builds.
        assert_eq!(walk.fields.len(), MAX_SEARCH_FIELDS);
        assert!(walk.omitted);
    }

    #[test]
    fn declaration_within_the_bound_is_complete_and_silent() {
        let graph = graph(&[("input", wide_object(10))]);

        let prepared = prepare_tool_declaration_fields(
            &mcp_binding("input", None),
            &SchemaId::for_source("input"),
            true,
            &graph,
        );

        // The root, its ten properties, and its open index signature.
        assert_eq!(prepared.entries.len(), 12);
        assert_eq!(prepared.warnings, [] as [CatalogDiagnostic; 0]);
    }

    #[test]
    fn oversized_field_text_is_indexed_whole_and_keeps_the_tool() {
        // Before ADR 0017 one field over 256 KiB made the whole Tool
        // unavailable. There is no byte bound: the text is indexed as it is.
        let description = "x".repeat(300 * 1024);
        let graph = graph(&[(
            "input",
            serde_json::json!({"type": "string", "description": description}),
        )]);

        let prepared = prepare_tool_declaration_fields(
            &mcp_binding("input", None),
            &SchemaId::for_source("input"),
            true,
            &graph,
        );

        let field = prepared
            .entries
            .iter()
            .find(|field| field.path().as_str() == "input")
            .expect("the root field is indexed");
        assert!(field.text().len() > 256 * 1024);
        assert_eq!(prepared.warnings, [] as [CatalogDiagnostic; 0]);
    }

    fn entry_tuples(prepared: &PreparedDeclarationFields) -> Vec<(&str, &str, bool)> {
        prepared
            .entries()
            .iter()
            .map(|entry| {
                (
                    entry.path().as_str(),
                    entry.text(),
                    entry.is_success_output(),
                )
            })
            .collect()
    }

    fn prepare_catalog_tool(
        catalog: &crate::PreparedProviderCatalog,
        tool_key: &str,
    ) -> PreparedDeclarationFields {
        let tool = catalog
            .tools()
            .iter()
            .find(|tool| tool.key().as_str() == tool_key)
            .expect("expected Tool");
        let searchable = SearchableTool::new(
            tool.key().clone(),
            tool.relative_path().to_string(),
            tool.presentation().clone(),
            tool.execution_binding().clone(),
            tool.input_schema().clone(),
        );
        StoredDeclarationFields::new(catalog.schema_graph().clone())
            .searchable_tool(&searchable)
            .expect("prepare declaration fields")
    }

    fn materialize_openapi_fields(document: &str, tool_key: &str) -> PreparedDeclarationFields {
        let input = crate::ProviderSetupInput::OpenApi(
            crate::OpenApiDocument::parse(document).expect("valid OpenAPI fixture"),
        );
        let crate::MaterializationOutcome::Ready(catalog) =
            crate::materialize(coral_outbound::DestinationPolicy::default(), &input, &[])
        else {
            panic!("OpenAPI fixture must materialize");
        };
        prepare_catalog_tool(&catalog, tool_key)
    }

    const ORDERS_RESPONSES_OPENAPI: &str = r##"openapi: 3.1.0
info:
  title: Orders
  version: 1.0.0
servers:
  - url: https://orders.example
security: []
paths:
  /orders/{orderId}:
    post:
      operationId: createOrder
      parameters:
        - name: orderId
          in: path
          required: true
          schema:
            type: string
      responses:
        "200":
          description: Existing order
          content:
            application/json:
              schema:
                type: object
                properties:
                  okField:
                    type: string
                  sharedBoth:
                    $ref: "#/components/schemas/SharedDetail"
        "201":
          description: Created order
          content:
            application/json:
              schema:
                type: object
                properties:
                  createdId:
                    type: string
        "2XX":
          description: Other success
          content:
            application/json:
              schema:
                type: object
                properties:
                  rangeSuccess:
                    type: string
                  sharedRange:
                    $ref: "#/components/schemas/SharedRangeDetail"
        "400":
          description: Bad request
          content:
            application/json:
              schema:
                type: object
                properties:
                  badRequestCode:
                    type: string
                  sharedBoth:
                    $ref: "#/components/schemas/SharedDetail"
                  sharedRange:
                    $ref: "#/components/schemas/SharedRangeDetail"
        "404":
          description: Not found
          content:
            application/json:
              schema:
                type: object
                properties:
                  missingResource:
                    type: string
        "500":
          description: Server error
          content:
            application/json:
              schema:
                type: object
                properties:
                  traceToken:
                    type: string
        default:
          description: Fallback error
          content:
            application/json:
              schema:
                type: object
                properties:
                  fallbackError:
                    type: string
components:
  schemas:
    SharedDetail:
      type: object
      properties:
        detailId:
          type: string
          description: Shared identifier
    SharedRangeDetail:
      type: object
      properties:
        rangeId:
          type: string
          description: Shared across 400 and 2XX
"##;

    #[test]
    fn openapi_tags_only_2xx_outputs_including_shared_refs_and_keeps_entries_intact() {
        let prepared = materialize_openapi_fields(ORDERS_RESPONSES_OPENAPI, "createOrder");
        let flags: BTreeMap<&str, bool> = prepared
            .entries()
            .iter()
            .map(|entry| (entry.path().as_str(), entry.is_success_output()))
            .collect();

        // Input and non-2xx error-only paths are false.
        for path in [
            "input",
            "input.orderId",
            "result.data.badRequestCode",
            "result.data.missingResource",
            "result.data.traceToken",
            "result.data.fallbackError",
        ] {
            assert_eq!(
                flags.get(path),
                Some(&false),
                "{path} must stay indexed with is_success_output = false"
            );
        }

        // 200, 201, 2XX, and shared $ref schemas reachable from both 400 and 200/2XX are true.
        for path in [
            "result.data",
            "result.data.okField",
            "result.data.createdId",
            "result.data.rangeSuccess",
            "result.data.sharedBoth",
            "result.data.sharedBoth.detailId",
            "result.data.sharedRange",
            "result.data.sharedRange.rangeId",
        ] {
            assert_eq!(
                flags.get(path),
                Some(&true),
                "{path} must be tagged is_success_output = true"
            );
        }

        // Lexical text for both error and shared paths stays intact.
        let text_of = |path: &str| {
            prepared
                .entries()
                .iter()
                .find(|entry| entry.path().as_str() == path)
                .map_or_else(
                    || panic!("missing entry {path}"),
                    DeclarationIndexEntry::text,
                )
        };
        assert_eq!(
            text_of("result.data.sharedBoth.detailId"),
            "result.data.sharedBoth.detailId\nShared identifier\n\"string\""
        );
        assert_eq!(
            text_of("result.data.sharedRange.rangeId"),
            "result.data.sharedRange.rangeId\nShared across 400 and 2XX\n\"string\""
        );
        assert_eq!(
            text_of("result.data.badRequestCode"),
            "result.data.badRequestCode\n\"string\""
        );
        assert_eq!(
            text_of("result.data.fallbackError"),
            "result.data.fallbackError\n\"string\""
        );
    }

    #[test]
    fn shared_ref_declared_on_error_before_200_is_tagged_success_output() {
        let graph = graph(&[
            (
                "input",
                serde_json::json!({
                    "type": "object",
                    "properties": {"id": {"type": "string"}},
                    "additionalProperties": false,
                }),
            ),
            (
                "shared",
                serde_json::json!({
                    "type": "object",
                    "properties": {
                        "code": {"type": "string", "description": "Status code"},
                        "nested": {"$ref": SchemaId::for_source("leaf").as_str()},
                    },
                    "additionalProperties": false,
                }),
            ),
            (
                "leaf",
                serde_json::json!({
                    "type": "object",
                    "properties": {"value": {"type": "integer"}},
                    "additionalProperties": false,
                }),
            ),
        ]);
        let shared = SchemaId::for_source("shared");
        let binding = ExecutionBinding::Http(crate::HttpExecutionBinding::new(
            crate::HttpMethod::Get,
            Some("https://orders.example".to_string()),
            "/orders/{id}".to_string(),
            None,
            crate::HttpRedirectPolicy::Follow,
            Vec::new(),
            None,
            vec![
                crate::HttpResponseBinding::new(
                    crate::HttpResponseStatus::Code(400),
                    Vec::new(),
                    vec![crate::HttpContentBinding::new(
                        "application/json".to_string(),
                        shared.clone(),
                        Vec::new(),
                    )],
                ),
                crate::HttpResponseBinding::new(
                    crate::HttpResponseStatus::Code(200),
                    Vec::new(),
                    vec![crate::HttpContentBinding::new(
                        "application/json".to_string(),
                        shared,
                        Vec::new(),
                    )],
                ),
            ],
            Vec::new(),
        ));

        let prepared =
            prepare_tool_declaration_fields(&binding, &SchemaId::for_source("input"), true, &graph);

        assert_eq!(
            entry_tuples(&prepared),
            vec![
                ("input", "input\n\"object\"", false),
                ("input.id", "input.id\n\"string\"", false),
                ("result.data", "result.data\n\"object\"", true),
                (
                    "result.data.code",
                    "result.data.code\nStatus code\n\"string\"",
                    true,
                ),
                (
                    "result.data.nested",
                    "result.data.nested\nresult.data.nested\n\"object\"",
                    true,
                ),
                (
                    "result.data.nested.value",
                    "result.data.nested.value\n\"integer\"",
                    true,
                ),
            ]
        );
    }

    #[test]
    fn shared_ref_above_half_field_bound_and_oversized_error_do_not_break_2xx_walk() {
        // 4,100 object-valued properties under a shared $ref exceed half of
        // MAX_SEARCH_FIELDS; walking 400 and 2XX twice would exceed the queue
        // bound in debug builds.
        let wide_objects = (0..4_100)
            .map(|index| {
                (
                    format!("p{index:04}"),
                    serde_json::json!({
                        "type": "object",
                        "additionalProperties": false,
                    }),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        let graph = graph(&[
            (
                "input",
                serde_json::json!({"type": "object", "additionalProperties": false}),
            ),
            (
                "shared_wide",
                serde_json::json!({
                    "type": "object",
                    "properties": wide_objects,
                    "additionalProperties": false,
                }),
            ),
            ("huge_error", wide_object(MAX_SEARCH_FIELDS + 100)),
        ]);
        let shared = SchemaId::for_source("shared_wide");
        let binding = ExecutionBinding::Http(crate::HttpExecutionBinding::new(
            crate::HttpMethod::Get,
            Some("https://orders.example".to_string()),
            "/orders".to_string(),
            None,
            crate::HttpRedirectPolicy::Follow,
            Vec::new(),
            None,
            vec![
                crate::HttpResponseBinding::new(
                    crate::HttpResponseStatus::Code(400),
                    Vec::new(),
                    vec![
                        crate::HttpContentBinding::new(
                            "application/json".to_string(),
                            shared.clone(),
                            Vec::new(),
                        ),
                        crate::HttpContentBinding::new(
                            "application/problem+json".to_string(),
                            SchemaId::for_source("huge_error"),
                            Vec::new(),
                        ),
                    ],
                ),
                crate::HttpResponseBinding::new(
                    crate::HttpResponseStatus::Range(2),
                    Vec::new(),
                    vec![crate::HttpContentBinding::new(
                        "application/json".to_string(),
                        shared,
                        Vec::new(),
                    )],
                ),
            ],
            Vec::new(),
        ));

        let prepared =
            prepare_tool_declaration_fields(&binding, &SchemaId::for_source("input"), true, &graph);

        assert_eq!(prepared.entries().len(), MAX_SEARCH_FIELDS);
        assert_eq!(prepared.warnings().len(), 1);
        let shared_prop = prepared
            .entries()
            .iter()
            .find(|entry| entry.path().as_str() == "result.data.p4099")
            .expect("2XX properties precede same-depth 400 properties before truncation");
        assert!(shared_prop.is_success_output());
        let error_prop = prepared
            .entries()
            .iter()
            .find(|entry| entry.path().as_str() == "result.data.f00000")
            .expect("error properties fill remaining bound after 2XX properties");
        assert!(!error_prop.is_success_output());
    }

    #[test]
    fn mcp_tools_tag_declared_output_schema_as_success_output() {
        let snapshot = r#"{
          "protocolVersion": "2025-11-25",
          "serverInfo": { "name": "mcp-test", "title": "MCP Test", "version": "1" },
          "server": { "transport": "streamable_http", "url": "https://mcp.example.test/mcp" },
          "capabilities": { "tools": {} },
          "tools": [
            {
              "name": "with_output",
              "description": "Returns structured output.",
              "inputSchema": {
                "type": "object",
                "properties": { "query": { "type": "string" } },
                "additionalProperties": false
              },
              "outputSchema": {
                "type": "object",
                "properties": { "answer": { "type": "string" } },
                "additionalProperties": false
              }
            },
            {
              "name": "without_output",
              "description": "Has no outputSchema.",
              "inputSchema": {
                "type": "object",
                "properties": { "topic": { "type": "string" } },
                "additionalProperties": false
              }
            }
          ]
        }"#;
        let input = crate::ProviderSetupInput::Mcp(
            crate::McpDiscoverySnapshot::parse(snapshot).expect("valid MCP snapshot"),
        );
        let crate::MaterializationOutcome::Ready(catalog) =
            crate::materialize(coral_outbound::DestinationPolicy::default(), &input, &[])
        else {
            panic!("MCP fixture must materialize");
        };
        let with_output = prepare_catalog_tool(&catalog, "with_output");
        assert_eq!(
            entry_tuples(&with_output),
            vec![
                ("input", "input\n\"object\"", false),
                ("input.query", "input.query\n\"string\"", false),
                (
                    "result.data.structuredContent",
                    "result.data.structuredContent\n\"object\"",
                    true,
                ),
                (
                    "result.data.structuredContent.answer",
                    "result.data.structuredContent.answer\n\"string\"",
                    true,
                ),
            ]
        );

        let without_output = prepare_catalog_tool(&catalog, "without_output");
        assert_eq!(
            entry_tuples(&without_output),
            vec![
                ("input", "input\n\"object\"", false),
                ("input.topic", "input.topic\n\"string\"", false),
            ]
        );
    }

    #[test]
    fn builtin_tools_tag_output_schema_as_success_output() {
        let catalog = crate::BuiltinCatalog::running()
            .expect("built-in catalog prepares")
            .prepared();
        let prepared = prepare_catalog_tool(&catalog, "addProvider");

        let inputs: Vec<&DeclarationIndexEntry> = prepared
            .entries()
            .iter()
            .filter(|entry| entry.path().as_str().starts_with("input"))
            .collect();
        let outputs: Vec<&DeclarationIndexEntry> = prepared
            .entries()
            .iter()
            .filter(|entry| entry.path().as_str().starts_with("result."))
            .collect();
        assert!(!inputs.is_empty(), "Built-in Tool has input fields");
        assert!(!outputs.is_empty(), "Built-in Tool has output fields");
        assert!(
            inputs.iter().all(|entry| !entry.is_success_output()),
            "Built-in input fields must not be tagged as success outputs"
        );
        assert!(
            outputs.iter().all(|entry| entry.is_success_output()),
            "Built-in output fields must be tagged as success outputs"
        );
        let url_entry = outputs
            .iter()
            .find(|entry| entry.path().as_str() == "result.data.url")
            .expect("Built-in output path result.data.url remains present");
        let lines: Vec<&str> = url_entry.text().lines().collect();
        assert_eq!(lines.first().copied(), Some("result.data.url"));
        assert_eq!(lines.last().copied(), Some("\"string\""));
        assert!(
            lines.len() >= 3 && lines.get(1).is_some_and(|line| !line.is_empty()),
            "Built-in lexical material keeps its description line: {lines:?}"
        );
    }
}
