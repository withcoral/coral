# PROTOTYPE, never merge

Question: how should the signature line show the fields inside a result, within its 512 bytes?
Ticket: https://github.com/withcoral/coral/issues/4110

- Open `demo.html`: pick a Tool, type a query, compare the versions.
- `rules.js`: the rules without a page. `shell.html`: the page before the data goes in.
- `../src/signature/nested.rs`: the same rules in Rust, on the real declaration reader.
- `../examples/prototype_nested_lines.rs`: reads `{call_path, declaration, query}` JSON lines, writes the line of each version.
