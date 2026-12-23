# PROTOTYPE, never merge

Question: how should the signature line show the fields inside a result, within its 512 bytes?
Ticket: https://github.com/withcoral/coral/issues/4110

- Open `demo.html`: pick a Tool, type a query, compare the versions.
- `rules.js`: the rules without a page. `shell.html`: the page before the data goes in.
- `../src/signature/nested.rs`: the same rules in Rust, on the real declaration reader.
- `../examples/prototype_nested_lines.rs`: reads `{call_path, declaration, query}` JSON lines, writes the line of each version.

Two versions go to the comparison with agents (https://github.com/withcoral/coral/issues/4113):

- **Shortest**, version 6 on the page: the nested fields that the query names. If it names none, one level of nested fields, with at most 200 bytes for the result. `shortLine(tree, query, 'one')` in `rules.js`; `Show::Matches`, then `Show::OneLevel`, in `nested.rs`.
- **Full**, version 3 on the page with the slider at its maximum: nested fields in declared order, as many as fit in the 512 bytes. `Show::Declared` in `nested.rs`.
