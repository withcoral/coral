//! PROTOTYPE, throwaway: the result half of a Provider Tool's signature line
//! with the fields inside a result, for the wayfinder ticket "Prototype a
//! signature line that shows nested result fields, query matches first".
//! Never merge this file.
//!
//! The rules it tries:
//! - A field that holds an object with fields the line does not show is
//!   `name: {…}`, and `name: {…}[]` for a list. A bare name hides no field.
//! - An object the line shows in part ends in `…`.
//! - Fields are chosen by priority and always shown in declared order.
//! - The result never takes more bytes than `main` gives it or than the whole
//!   input leaves, so `complete` never changes.

use std::collections::{BTreeSet, HashSet};

use super::envelope::{envelopes, member, response};
use super::render::{Renderer, render};
use super::tree::{Member, Type};
use super::{Callable, SIGNATURE_LINE_MAX_BYTES, signature_line, syntax};

const MAX_DEPTH: usize = 6;
const MAX_NODES: usize = 4000;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Show {
    /// Markers only: `jobs: {…}[]`.
    Marks,
    /// Markers, then the nested fields the query names.
    Matches,
    /// Markers, then nested fields in declared order.
    Declared,
    /// Markers, then the fields the query names, then declared order.
    MatchesThenDeclared,
    /// Markers, then one level of nested fields in declared order.
    OneLevel,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Rule {
    /// Every word of the field is a word of the query.
    AllExact,
    /// The same, and a plural meets its singular.
    AllFold,
    /// One word of the field is a word of the query, plurals folded.
    AnyFold,
    /// [`Self::AnyFold`], less the query words that the Call Path holds.
    AnyFoldLessPath,
    /// [`Self::AllFold`], less the fields named only by Call Path words.
    AllFoldLessPath,
}

/// The order that fills the rest of the line.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Order {
    /// All fields of the first object, then of the next, one level at a time.
    Declared,
    /// One field of each object in turn.
    Turns,
    /// Declared, with fields that are always present first.
    RequiredFirst,
    /// Declared, with links (`url`, `*_url`, `_links`, `href`) last.
    LinksLast,
    /// Declared, with whole objects first: an object opens only if every field
    /// of it fits, and then the rest in part.
    WholeFirst,
}

#[derive(Debug, Clone)]
pub struct Line {
    pub text: String,
    pub complete: bool,
    /// Paths of the nested fields the query names.
    pub matched: Vec<String>,
    /// Those that the line does not show, as full paths.
    pub hidden: Vec<String>,
    /// Those of `matched` that the line shows.
    pub matched_shown: Vec<String>,
    /// Nested fields the line shows.
    pub nested_shown: usize,
    /// Fields inside top-level fields, up to the walk's limits.
    pub nested_total: usize,
    pub top_total: usize,
    pub top_shown: usize,
    /// Distinct names of the nested fields that no top-level field shares.
    pub nested_names: Vec<String>,
    /// Those of `nested_names` that the line shows.
    pub names_shown: Vec<String>,
}

struct Node {
    name: String,
    optional: bool,
    parent: Option<usize>,
    depth: usize,
    /// Whether a declaration read shows field names that `{…}` hides here.
    object: bool,
    suffix: String,
    prefix: String,
    children: Vec<usize>,
    shown: bool,
    /// Text of a root that is not an object.
    literal: Option<String>,
}

enum Shape<'t> {
    Leaf,
    /// Holds fields the walk does not list: a map, a cycle, or a union of
    /// several objects.
    Closed {
        wraps: usize,
    },
    Object {
        wraps: usize,
        fields: Vec<(&'t str, bool, &'t Type)>,
        seen: HashSet<String>,
    },
}

pub fn main_line(declaration: &str, leaf: &str) -> (String, bool) {
    let line = signature_line(declaration, Callable::Tool { leaf });
    (line.text, line.complete)
}

pub fn line(
    declaration: &str,
    leaf: &str,
    call_path: &str,
    query: &str,
    show: Show,
    rule: Rule,
    order: Order,
    max_result: usize,
) -> Line {
    let callable = Callable::Tool { leaf };
    let main = signature_line(declaration, callable);
    let unchanged = |main: &super::SignatureLine| Line {
        text: main.text.clone(),
        complete: main.complete,
        matched: vec![],
        hidden: vec![],
        matched_shown: vec![],
        nested_shown: 0,
        nested_total: 0,
        top_total: 0,
        top_shown: 0,
        nested_names: vec![],
        names_shown: vec![],
    };
    let Some(declarations) = syntax::read(declaration) else {
        return unchanged(&main);
    };
    let shown = render(&declarations, callable);
    let whole_input = leaf.len() + 2 + shown.parameters.whole.len();
    let main_result = main.text.get(main.input_end..).unwrap_or_default();
    let main_result = main_result.strip_prefix(": ").unwrap_or(main_result);
    let left = SIGNATURE_LINE_MAX_BYTES.saturating_sub(whole_input + 2);
    let budget = main_result.len().max(left.min(max_result));
    let renderer = Renderer::of(&declarations.aliases);
    let Some(result) = declarations.callable.result.as_ref() else {
        return unchanged(&main);
    };
    let Some(mut tree) = Tree::build(&renderer, result) else {
        return unchanged(&main);
    };
    let top = tree.top();
    let matched = tree.matched(query, call_path, rule);
    let uses_query = matches!(show, Show::Matches | Show::MatchesThenDeclared);
    // The top level first: every field, the query's first when they do not
    // all fit.
    for &node in &top {
        tree.nodes[node].shown = true;
    }
    if tree.text().len() > budget {
        for &node in &top {
            tree.nodes[node].shown = false;
        }
        let mut order = top.clone();
        if uses_query {
            order.sort_by_key(|node| !matched.contains(node));
        }
        for node in order {
            tree.nodes[node].shown = true;
            if tree.text().len() > budget {
                tree.nodes[node].shown = false;
                break;
            }
        }
    }
    if uses_query {
        for &node in matched.iter().take(400) {
            tree.try_show(node, budget);
        }
        for &node in matched.iter().take(400) {
            if tree.nodes[node].shown {
                for child in tree.nodes[node].children.clone() {
                    if !tree.try_show(child, budget) {
                        break;
                    }
                }
            }
        }
    }
    if matches!(
        show,
        Show::Declared | Show::MatchesThenDeclared | Show::OneLevel
    ) {
        if order == Order::WholeFirst {
            for node in 0..tree.nodes.len() {
                if tree.nodes[node].shown && tree.nodes[node].depth >= 1 {
                    tree.try_open(node, budget);
                }
            }
        }
        // Nodes are in breadth-first order; the sort is stable.
        let mut rest = (0..tree.nodes.len())
            .filter(|node| {
                let depth = tree.nodes[*node].depth;
                depth == 2 || (depth > 2 && show != Show::OneLevel)
            })
            .collect::<Vec<_>>();
        rest.sort_by_key(|index| {
            let node = &tree.nodes[*index];
            let place = node.parent.map_or(0, |parent| {
                tree.nodes[parent]
                    .children
                    .iter()
                    .position(|child| child == index)
                    .unwrap_or(0)
            });
            let name = node.name.to_ascii_lowercase();
            let link = name == "url"
                || name.ends_with("_url")
                || name == "_links"
                || name == "href"
                || name == "links"
                || node.name.ends_with("Url");
            match order {
                Order::Declared | Order::WholeFirst => (node.depth, 0),
                Order::Turns => (node.depth, place),
                Order::RequiredFirst => (node.depth, usize::from(node.optional)),
                Order::LinksLast => (node.depth + usize::from(link) * 100, 0),
            }
        });
        for node in rest {
            if !tree.nodes[node].shown {
                let parent_shown = tree.nodes[node]
                    .parent
                    .is_some_and(|parent| tree.nodes[parent].shown);
                if parent_shown && !tree.try_show(node, budget) {
                    break;
                }
            }
        }
    }
    let mut result = tree.text();
    if result.len() > budget {
        result = main_result.to_string();
        for node in &mut tree.nodes {
            node.shown = false;
        }
    }
    let nested = |tree: &Tree| {
        tree.nodes
            .iter()
            .filter(|node| node.depth >= 2 && node.shown)
            .count()
    };
    let matched_nested = matched
        .iter()
        .copied()
        .filter(|node| tree.nodes[*node].depth >= 2)
        .collect::<Vec<_>>();
    Line {
        text: format!("{}: {result}", main.input()),
        complete: main.complete,
        matched: matched_nested.iter().map(|node| tree.path(*node)).collect(),
        hidden: matched
            .iter()
            .filter(|node| !tree.nodes[**node].shown)
            .map(|node| tree.full_path(*node, tree.start()))
            .collect(),
        matched_shown: matched_nested
            .iter()
            .filter(|node| tree.nodes[**node].shown)
            .map(|node| tree.path(*node))
            .collect(),
        nested_shown: nested(&tree),
        nested_total: tree.nodes.iter().filter(|node| node.depth >= 2).count(),
        top_total: top.len(),
        top_shown: top.iter().filter(|node| tree.nodes[**node].shown).count(),
        nested_names: tree.names(false),
        names_shown: tree.names(true),
    }
}

/// The fields that the query names and the line does not show, as paths: those
/// of the result under the declared-order line, and those of the input.
pub fn also(
    declaration: &str,
    leaf: &str,
    call_path: &str,
    query: &str,
    rule: Rule,
) -> (Vec<String>, Vec<String>) {
    let line = line(
        declaration,
        leaf,
        call_path,
        query,
        Show::Declared,
        rule,
        Order::Declared,
        512,
    );
    let result = line.hidden;
    let mut input = Vec::new();
    if let Some(declarations) = syntax::read(declaration)
        && let Some(parameter) = declarations.callable.parameters.first()
        && let Some(value) = &parameter.value
    {
        let renderer = Renderer::of(&declarations.aliases);
        let mut tree = Tree {
            nodes: Vec::new(),
            roots: Vec::new(),
            before: String::new(),
            after: String::new(),
        };
        tree.grow(&renderer, vec![value]);
        let shown = signature_line(declaration, Callable::Tool { leaf });
        input = tree
            .matched(query, call_path, rule)
            .into_iter()
            .filter(|node| {
                // A top-level input field is on the line unless the line cut it.
                tree.nodes[*node].depth >= 2
                    || !words_in(shown.input()).contains(&tree.nodes[*node].name)
            })
            .map(|node| tree.full_path(node, "input"))
            .collect();
    }
    (result, input)
}

/// The identifiers of a line.
fn words_in(text: &str) -> HashSet<String> {
    text.split(|character: char| {
        !(character.is_alphanumeric() || character == '_' || character == '$')
    })
    .map(ToString::to_string)
    .collect()
}

/// What the demo page needs to build every line itself, as JSON.
pub fn tree_json(declaration: &str, leaf: &str) -> Option<serde_json::Value> {
    let callable = Callable::Tool { leaf };
    let main = signature_line(declaration, callable);
    let declarations = syntax::read(declaration)?;
    let shown = render(&declarations, callable);
    let renderer = Renderer::of(&declarations.aliases);
    let tree = Tree::build(&renderer, declarations.callable.result.as_ref()?)?;
    let nodes = tree
        .nodes
        .iter()
        .map(|node| {
            serde_json::json!([
                node.name,
                u8::from(node.optional),
                node.parent,
                u8::from(node.object),
                node.prefix,
                node.suffix,
                node.literal,
            ])
        })
        .collect::<Vec<_>>();
    let mut inputs = Vec::new();
    if let Some(value) = declarations
        .callable
        .parameters
        .first()
        .and_then(|parameter| parameter.value.as_ref())
    {
        let mut tree = Tree {
            nodes: Vec::new(),
            roots: Vec::new(),
            before: String::new(),
            after: String::new(),
        };
        tree.grow(&renderer, vec![value]);
        let shown = words_in(main.input());
        for (index, node) in tree.nodes.iter().enumerate() {
            if node.depth >= 2 || (node.depth == 1 && !shown.contains(&node.name)) {
                inputs.push(serde_json::json!([
                    node.name,
                    node.depth,
                    tree.full_path(index, "input")
                ]));
            }
        }
    }
    Some(serde_json::json!({
        "start": tree.start(), "hiddenInputs": inputs,
        "input": main.input(), "main": main.text, "complete": main.complete,
        "left": SIGNATURE_LINE_MAX_BYTES.saturating_sub(leaf.len() + 4 + shown.parameters.whole.len()),
        "before": tree.before, "after": tree.after, "roots": tree.roots, "nodes": nodes,
    }))
}

struct Tree {
    nodes: Vec<Node>,
    roots: Vec<usize>,
    before: String,
    after: String,
}

impl Tree {
    fn build(renderer: &Renderer<'_>, result: &Type) -> Option<Self> {
        let envelopes = envelopes(result)?;
        let mut before = "Promise<{ data: ".to_string();
        let mut after = " }>".to_string();
        let mut data = Vec::new();
        if let [envelope @ Type::Object(_)] = envelopes.as_slice()
            && let Some(value) = response(envelope)
            && let Type::Object(members) = renderer.resolved(value)
            && let Some((optional, structured)) = member(members, "structuredContent")
        {
            if structured == &Type::Plain("unknown".to_string()) {
                return None;
            }
            let content = member(members, "content").map_or_else(
                || "unknown".to_string(),
                |(_optional, content)| renderer.result(content, &mut HashSet::new()),
            );
            before = format!(
                "Promise<{{ data: {{ structuredContent{}: ",
                if optional { "?" } else { "" }
            );
            after = format!("; content: {content} }} }}>");
            data.push(structured);
        } else {
            for envelope in &envelopes {
                if let Some(value) = response(envelope) {
                    match renderer.shallow_body(value, &mut HashSet::new()) {
                        Type::Union(parts) => data.extend(parts),
                        single => data.push(single),
                    }
                }
            }
        }
        let mut tree = Self {
            nodes: Vec::new(),
            roots: Vec::new(),
            before,
            after,
        };
        tree.grow(renderer, data);
        if tree.roots.iter().all(|root| !tree.nodes[*root].object) {
            return None;
        }
        Some(tree)
    }

    fn grow<'t>(&mut self, renderer: &'t Renderer<'_>, data: Vec<&'t Type>) {
        let mut queue = std::collections::VecDeque::new();
        for value in data {
            let shape = shape(renderer, value, &HashSet::new());
            let node = self.push(None, "", false, &shape);
            // The root keeps the array form that `main` shows.
            let resolved = renderer.resolved(value);
            if matches!(resolved, Type::Named { name, .. } if name == "Array")
                && self.nodes[node].suffix == "[]"
            {
                self.nodes[node].prefix = "Array<".to_string();
                self.nodes[node].suffix = ">".to_string();
            }
            if matches!(shape, Shape::Leaf) {
                self.nodes[node].literal = Some(renderer.result(value, &mut HashSet::new()));
            }
            self.nodes[node].shown = true;
            self.roots.push(node);
            queue.push_back((node, shape));
        }
        while let Some((parent, shape_)) = queue.pop_front() {
            let Shape::Object { fields, seen, .. } = shape_ else {
                continue;
            };
            if self.nodes[parent].depth >= MAX_DEPTH {
                continue;
            }
            for (name, optional, value) in fields {
                if self.nodes.len() >= MAX_NODES {
                    break;
                }
                let shape = shape(renderer, value, &seen);
                let node = self.push(Some(parent), name, optional, &shape);
                queue.push_back((node, shape));
            }
        }
    }

    fn push(
        &mut self,
        parent: Option<usize>,
        name: &str,
        optional: bool,
        shape: &Shape<'_>,
    ) -> usize {
        let index = self.nodes.len();
        let wraps = match shape {
            Shape::Leaf => 0,
            Shape::Closed { wraps } | Shape::Object { wraps, .. } => *wraps,
        };
        self.nodes.push(Node {
            name: name.to_string(),
            optional,
            parent,
            depth: parent.map_or(0, |parent| self.nodes[parent].depth + 1),
            object: !matches!(shape, Shape::Leaf),
            suffix: "[]".repeat(wraps),
            prefix: String::new(),
            children: Vec::new(),
            shown: false,
            literal: None,
        });
        if let Some(parent) = parent {
            self.nodes[parent].children.push(index);
        }
        index
    }

    fn names(&self, shown_only: bool) -> Vec<String> {
        let top = self
            .top()
            .into_iter()
            .map(|node| self.nodes[node].name.as_str())
            .collect::<BTreeSet<_>>();
        self.nodes
            .iter()
            .filter(|node| node.depth >= 2 && (node.shown || !shown_only))
            .map(|node| node.name.as_str())
            .filter(|name| !top.contains(name))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(ToString::to_string)
            .collect()
    }

    fn start(&self) -> &'static str {
        if self.before.contains("structuredContent") {
            "data.structuredContent"
        } else {
            "data"
        }
    }

    fn top(&self) -> Vec<usize> {
        self.roots
            .iter()
            .flat_map(|root| self.nodes[*root].children.clone())
            .collect()
    }

    /// Shows a field and the objects around it, if the result still fits.
    fn try_show(&mut self, node: usize, budget: usize) -> bool {
        let mut added = Vec::new();
        let mut at = Some(node);
        while let Some(index) = at {
            if !self.nodes[index].shown {
                self.nodes[index].shown = true;
                added.push(index);
            }
            at = self.nodes[index].parent;
        }
        if self.text().len() <= budget {
            return true;
        }
        for index in added {
            self.nodes[index].shown = false;
        }
        false
    }

    /// Shows every field of an object, if the result still fits.
    fn try_open(&mut self, node: usize, budget: usize) {
        let hidden = self.nodes[node]
            .children
            .iter()
            .copied()
            .filter(|child| !self.nodes[*child].shown)
            .collect::<Vec<_>>();
        for &child in &hidden {
            self.nodes[child].shown = true;
        }
        if self.text().len() > budget {
            for child in hidden {
                self.nodes[child].shown = false;
            }
        }
    }

    fn text(&self) -> String {
        let mut parts = Vec::<String>::new();
        for root in &self.roots {
            let part = self.body(*root);
            if !parts.contains(&part) {
                parts.push(part);
            }
        }
        format!("{}{}{}", self.before, parts.join(" | "), self.after)
    }

    fn body(&self, index: usize) -> String {
        let node = &self.nodes[index];
        if let Some(literal) = &node.literal {
            return literal.clone();
        }
        let mut fields = Vec::new();
        for &child in &node.children {
            let child_node = &self.nodes[child];
            if child_node.shown {
                let mark = if child_node.optional { "?" } else { "" };
                fields.push(if child_node.object {
                    format!("{}{mark}: {}", child_node.name, self.body(child))
                } else {
                    format!("{}{mark}", child_node.name)
                });
            }
        }
        let inside = if fields.is_empty() {
            "{…}".to_string()
        } else {
            if fields.len() < node.children.len() {
                fields.push("…".to_string());
            }
            format!("{{ {} }}", fields.join("; "))
        };
        format!("{}{inside}{}", node.prefix, node.suffix)
    }

    fn path(&self, index: usize) -> String {
        let mut names = Vec::new();
        let mut at = Some(index);
        while let Some(index) = at {
            if self.nodes[index].parent.is_some() {
                names.push(self.nodes[index].name.clone());
            }
            at = self.nodes[index].parent;
        }
        names.reverse();
        names.join(".")
    }

    /// The path a Program would write, such as `data.jobs[].steps`.
    fn full_path(&self, index: usize, start: &str) -> String {
        let mut names = Vec::new();
        let mut at = Some(index);
        while let Some(current) = at {
            let node = &self.nodes[current];
            let list = if current == index {
                String::new()
            } else if node.prefix.is_empty() {
                node.suffix.clone()
            } else {
                "[]".to_string()
            };
            let name = if node.parent.is_some() {
                &node.name
            } else {
                start
            };
            names.push(format!("{name}{list}"));
            at = node.parent;
        }
        names.reverse();
        names.join(".")
    }

    /// The fields the query names: shallow first, then declared order.
    fn matched(&self, query: &str, call_path: &str, rule: Rule) -> Vec<usize> {
        let fold = !matches!(rule, Rule::AllExact);
        let words = |text: &str| {
            words(text)
                .into_iter()
                .map(|word| if fold { singular(&word) } else { word })
                .collect::<BTreeSet<_>>()
        };
        let mut wanted = words(query);
        for filler in [
            "a", "an", "the", "of", "in", "for", "to", "by", "and", "or", "with", "on",
        ] {
            wanted.remove(filler);
        }
        let path = words(call_path);
        let own = wanted.difference(&path).cloned().collect::<BTreeSet<_>>();
        let mut matched = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(_index, node)| node.parent.is_some())
            .filter(|(_index, node)| {
                let field = words(&node.name);
                !field.is_empty()
                    && match rule {
                        Rule::AllExact | Rule::AllFold => field.is_subset(&wanted),
                        Rule::AnyFold => !field.is_disjoint(&wanted),
                        Rule::AnyFoldLessPath => !field.is_disjoint(&own),
                        Rule::AllFoldLessPath => {
                            field.is_subset(&wanted) && !field.is_disjoint(&own)
                        }
                    }
            })
            .map(|(index, _node)| index)
            .collect::<Vec<_>>();
        // Fields that the query names in full come before partial matches.
        matched.sort_by_key(|index| {
            let node = &self.nodes[*index];
            (!words(&node.name).is_subset(&wanted), node.depth, *index)
        });
        matched
    }
}

/// The words of a name: separators and camelCase edges end them.
fn words(text: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut previous = ' ';
    for character in text.chars() {
        let edge = character.is_ascii_uppercase()
            && (previous.is_ascii_lowercase() || previous.is_ascii_digit());
        if (edge || !character.is_alphanumeric()) && !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
        if character.is_alphanumeric() {
            word.extend(character.to_lowercase());
        }
        previous = character;
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}

fn singular(word: &str) -> String {
    if word.len() <= 3 {
        return word.to_string();
    }
    if let Some(stem) = word.strip_suffix("ies") {
        return format!("{stem}y");
    }
    for ending in ["sses", "xes", "ches", "shes"] {
        if word.ends_with(ending) {
            return word[..word.len() - 2].to_string();
        }
    }
    if word.ends_with('s')
        && !word.ends_with("ss")
        && !word.ends_with("us")
        && !word.ends_with("is")
    {
        return word[..word.len() - 1].to_string();
    }
    word.to_string()
}

fn shape<'t>(renderer: &'t Renderer<'_>, type_: &'t Type, seen: &HashSet<String>) -> Shape<'t> {
    let mut seen = seen.clone();
    let resolved = renderer.resolved_past(type_, &mut seen);
    match resolved {
        // An alias already open on this path: a cycle.
        Type::Named { name, arguments }
            if arguments.is_empty()
                && renderer
                    .aliases
                    .is_some_and(|aliases| aliases.contains_key(name)) =>
        {
            Shape::Closed { wraps: 0 }
        }
        Type::Named { name, arguments }
            if matches!(name.as_str(), "Array" | "ReadonlyArray") && arguments.len() == 1 =>
        {
            wrapped(shape(renderer, &arguments[0], &seen))
        }
        Type::Named { name, arguments } if name == "Record" && arguments.len() == 2 => {
            match shape(renderer, &arguments[1], &seen) {
                Shape::Leaf => Shape::Leaf,
                _ => Shape::Closed { wraps: 0 },
            }
        }
        Type::Named { .. } | Type::Plain(_) | Type::Function { .. } | Type::Opaque => Shape::Leaf,
        Type::Optional(element) => shape(renderer, element, &seen),
        Type::Array { element, .. } => wrapped(shape(renderer, element, &seen)),
        Type::Tuple(elements) => {
            if elements
                .iter()
                .all(|element| matches!(shape(renderer, element, &seen), Shape::Leaf))
            {
                Shape::Leaf
            } else {
                Shape::Closed { wraps: 0 }
            }
        }
        Type::Object(members) => {
            let mut fields = Vec::new();
            let mut map_of_objects = false;
            for member in members {
                match member {
                    Member::Property {
                        name,
                        optional,
                        value,
                    } => fields.push((name.as_str(), *optional, value)),
                    Member::Index { value, .. } => {
                        map_of_objects |= !matches!(shape(renderer, value, &seen), Shape::Leaf);
                    }
                    Member::Opaque => {}
                }
            }
            if !fields.is_empty() {
                Shape::Object {
                    wraps: 0,
                    fields,
                    seen,
                }
            } else if map_of_objects {
                Shape::Closed { wraps: 0 }
            } else {
                Shape::Leaf
            }
        }
        Type::Intersection(parts) => {
            let mut all = Vec::new();
            let mut names = HashSet::new();
            let mut closed = false;
            let mut merged_seen = seen.clone();
            for part in parts {
                match shape(renderer, part, &seen) {
                    Shape::Object {
                        wraps: 0,
                        fields,
                        seen,
                    } => {
                        merged_seen.extend(seen);
                        for field in fields {
                            if names.insert(field.0) {
                                all.push(field);
                            }
                        }
                    }
                    Shape::Leaf => {}
                    Shape::Closed { .. } | Shape::Object { .. } => closed = true,
                }
            }
            if !all.is_empty() {
                Shape::Object {
                    wraps: 0,
                    fields: all,
                    seen: merged_seen,
                }
            } else if closed {
                Shape::Closed { wraps: 0 }
            } else {
                Shape::Leaf
            }
        }
        Type::Union(parts) => {
            let mut shapes = parts
                .iter()
                .map(|part| shape(renderer, part, &seen))
                .filter(|shape| !matches!(shape, Shape::Leaf))
                .collect::<Vec<_>>();
            match shapes.len() {
                0 => Shape::Leaf,
                1 => shapes.remove(0),
                _ => Shape::Closed { wraps: 0 },
            }
        }
    }
}

fn wrapped(shape: Shape<'_>) -> Shape<'_> {
    match shape {
        Shape::Leaf => Shape::Leaf,
        Shape::Closed { wraps } => Shape::Closed { wraps: wraps + 1 },
        Shape::Object {
            wraps,
            fields,
            seen,
        } => Shape::Object {
            wraps: wraps + 1,
            fields,
            seen,
        },
    }
}
