//! PROTOTYPE, throwaway. Reads `{call_path, declaration, query}` JSON lines on
//! stdin and writes each variant's line. Never merge this file.
#![allow(
    clippy::all,
    clippy::pedantic,
    clippy::restriction,
    missing_docs,
    unused_crate_dependencies
)]

use std::io::{BufRead, Write};

use coral_search::signature::nested::{Order, Rule, Show, also, line, main_line, tree_json};
use serde_json::{Value, json};

fn main() {
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    for row in std::io::stdin().lock().lines() {
        let row: Value = serde_json::from_str(&row.unwrap()).unwrap();
        let text = |key: &str| row[key].as_str().unwrap_or_default().to_string();
        let (path, declaration, query) = (text("call_path"), text("declaration"), text("query"));
        let leaf = path.rsplit('.').next().unwrap().to_string();
        if std::env::args().any(|argument| argument == "--trees") {
            writeln!(
                out,
                "{}",
                json!({ "call_path": path, "tree": tree_json(&declaration, &leaf) })
            )
            .unwrap();
            continue;
        }
        let (main, complete) = main_line(&declaration, &leaf);
        let mut record = json!({
            "call_path": path, "query": query, "id": row["id"],
            "main": { "text": main, "complete": complete },
        });
        let shows = [
            ("marks", Show::Marks),
            ("matches", Show::Matches),
            ("declared", Show::Declared),
            ("both", Show::MatchesThenDeclared),
        ];
        let rules = [
            ("all_exact", Rule::AllExact),
            ("all_fold", Rule::AllFold),
            ("any_fold", Rule::AnyFold),
            ("any_less_path", Rule::AnyFoldLessPath),
            ("all_less_path", Rule::AllFoldLessPath),
        ];
        for (show_name, show) in shows {
            for (rule_name, rule) in rules {
                let uses_query = matches!(show, Show::Matches | Show::MatchesThenDeclared);
                if (query.is_empty() || show == Show::Marks) && rule_name != "all_exact" {
                    continue;
                }
                let line = line(
                    &declaration,
                    &leaf,
                    &path,
                    &query,
                    show,
                    rule,
                    Order::Declared,
                    512,
                );
                let key = if uses_query || (show == Show::Declared && rule_name != "all_exact") {
                    format!("{show_name}/{rule_name}")
                } else {
                    show_name.to_string()
                };
                if show == Show::Marks {
                    record["nested_names"] = json!(line.nested_names);
                }
                record[key] = json!({
                    "text": line.text, "complete": line.complete,
                    "matched": line.matched, "matched_shown": line.matched_shown,
                    "nested_shown": line.nested_shown, "nested_total": line.nested_total,
                    "top_shown": line.top_shown, "top_total": line.top_total,
                    "names_shown": line.names_shown,
                });
            }
        }
        if !query.is_empty() {
            for (name, rule) in rules {
                let (result, input) = also(&declaration, &leaf, &path, &query, rule);
                record[format!("also:{name}")] = json!({ "result": result, "input": input });
            }
        }
        let orders = [
            ("turns", Order::Turns),
            ("required_first", Order::RequiredFirst),
            ("links_last", Order::LinksLast),
            ("whole_first", Order::WholeFirst),
        ];
        for (name, rule) in rules {
            let line = line(
                &declaration,
                &leaf,
                &path,
                &query,
                Show::Marks,
                rule,
                Order::Declared,
                512,
            );
            record[format!("marks_hidden:{name}")] = json!({ "paths": line.hidden });
        }
        let mut extra = |key: String, show, order, cap| {
            let line = line(
                &declaration,
                &leaf,
                &path,
                &query,
                show,
                Rule::AllFold,
                order,
                cap,
            );
            record[key] = json!({ "text": line.text, "complete": line.complete, "names_shown": line.names_shown });
        };
        for (name, order) in orders {
            extra(format!("order:{name}"), Show::Declared, order, 512);
            extra(
                format!("order+q:{name}"),
                Show::MatchesThenDeclared,
                order,
                512,
            );
        }
        for cap in [120, 160, 200, 250, 300] {
            extra(format!("cap:{cap}"), Show::Declared, Order::Declared, cap);
            extra(format!("one:{cap}"), Show::OneLevel, Order::Declared, cap);
            extra(
                format!("cap+q:{cap}"),
                Show::MatchesThenDeclared,
                Order::Declared,
                cap,
            );
        }
        writeln!(out, "{record}").unwrap();
    }
}
