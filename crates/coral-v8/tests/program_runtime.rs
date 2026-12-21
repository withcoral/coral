//! Interface tests for isolated Program compilation and execution.

use coral_telemetry as _;
use coral_telemetry::metric::CompilerRole;
use coral_value as _;

mod support;

use std::sync::{Arc, Mutex};

use coral_v8::{
    AnalyzedSource, AuthoredLocation, AuthoredSource, BuiltinTools, CompiledProgram, ConsoleLevel,
    Error, IsolateLimits, LinkedToolReference, LinkedToolSource, ProgramCompiler,
    ProgramExecutionControl, ProgramExecutor, ProgramHost, ProgramOutputHostError,
    TYPESCRIPT_PROFILE, ToolHostError,
};
use deno_core_icudata as _;
#[cfg(unix)]
use rustix as _;
use serde as _;
use serde_json as _;
use sourcemap as _;
use thiserror as _;
use tracing as _;
use v8 as _;

fn compilation_deadline() -> std::time::Instant {
    std::time::Instant::now() + coral_test_support::TEST_COMPILATION_TIMEOUT
}

fn linked_source(path: &[&str], source: &str) -> LinkedToolSource {
    LinkedToolSource::private(
        path.iter().map(|segment| (*segment).to_string()).collect(),
        source.to_string(),
    )
}

fn reference_paths(references: &[LinkedToolReference]) -> Vec<&str> {
    references.iter().map(LinkedToolReference::path).collect()
}

/// The `coral.private` paths one Program body names directly.
fn program_private_tools(
    compiler: &ProgramCompiler,
    source: &str,
) -> Result<Vec<LinkedToolReference>, coral_v8::Error> {
    compiler
        .analyze(
            compilation_deadline(),
            &AnalyzedSource::Program(source.to_owned()),
        )
        .map(|named| named.private_tools().to_vec())
}

/// The `coral.private` paths one Authored Tool module names directly.
fn module_private_tools(
    compiler: &ProgramCompiler,
    source: &str,
) -> Result<Vec<LinkedToolReference>, coral_v8::Error> {
    compiler
        .analyze(
            compilation_deadline(),
            &AnalyzedSource::AuthoredTool(source.to_owned()),
        )
        .map(|named| named.private_tools().to_vec())
}

fn shared_source(path: &[&str], source: &str) -> LinkedToolSource {
    LinkedToolSource::shared(
        path.iter().map(|segment| (*segment).to_string()).collect(),
        source.to_string(),
    )
}

// Catches: `coral.shared` read as a Built-in Tool chain, a Shared Tool
// reference lost or filed under `coral.private`, or a computed or aliased
// Shared Tool path that admission cannot link.
#[test]
fn shared_tool_references_are_literal_and_kept_apart_from_private_tools() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let named = compiler
        .analyze(
            compilation_deadline(),
            &AnalyzedSource::Program(
                "let key = 'x'; await coral.providers.demo[key](); await coral.providers[key].send(); return [await coral.shared.mail.remind(1), await coral.private.lookup.one(), await coral.providers.demo.get()];"
                    .to_owned(),
            ),
        )
        .expect("analyze a Program that names both roots");
    assert_eq!(reference_paths(named.shared_tools()), ["mail.remind"]);
    assert_eq!(reference_paths(named.private_tools()), ["lookup.one"]);
    assert!(
        named
            .tool_call_paths()
            .iter()
            .all(|path| !path.starts_with("coral.shared")),
        "{:?}",
        named.tool_call_paths()
    );

    let module = compiler
        .prepare_authored_tool(
            compilation_deadline(),
            "export default async function remind(): Promise<unknown> { let key = 'x'; await coral.providers.demo[key](); await coral.providers[key].send(); await coral.providers.demo.get(); return coral.shared.mail.send(); }",
        )
        .expect("prepare a module that calls a Shared Tool");
    assert_eq!(reference_paths(module.shared_references()), ["mail.send"]);
    assert_eq!(module.references(), []);
    assert_eq!(module.tools().called_paths(), ["coral.providers.demo.get"]);
    assert_eq!(
        module.tools().runtime_built_paths(),
        ["coral.providers", "coral.providers.demo"]
    );

    for source in [
        "const key = 'remind'; return coral.shared.mail[key]();",
        "const shared = coral.shared; return shared.mail.remind();",
        "return globalThis.coral.shared.mail.remind();",
        "const key = 'shared'; return coral[key].mail.remind();",
    ] {
        compiler
            .analyze(
                compilation_deadline(),
                &AnalyzedSource::Program(source.to_owned()),
            )
            .expect_err("computed or aliased Shared Tool reference must be rejected");
    }
}

#[test]
fn typescript_program_executes_as_javascript_in_v8() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let program = compiler
        .compile(
            compilation_deadline(),
            r#"
                enum Direction { Up = "up", Down = "down" }
                namespace MathHelpers {
                    export function double(value: number): number {
                        return value * 2;
                    }
                }
                class BoxedValue {
                    constructor(public readonly value: number) {}
                }

                const direction: Direction = Direction.Up;
                const result = await Promise.resolve(
                    new BoxedValue(MathHelpers.double(21)),
                );
                if (direction !== Direction.Up || result.value !== 42) {
                    throw new Error("TypeScript Program produced the wrong result");
                }
            "#,
        )
        .expect("compile TypeScript");

    ProgramExecutor::new(IsolateLimits::default())
        .execute(&program)
        .expect("execute emitted JavaScript");
}

#[test]
fn execution_control_terminates_noncooperative_javascript() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(compilation_deadline(), "while (true) {}")
        .expect("compile infinite Program");
    let control = ProgramExecutionControl::new();
    let execution_control = control.clone();
    let execution = std::thread::spawn(move || {
        ProgramExecutor::new(IsolateLimits::default()).execute_with_host_control(
            &program,
            Arc::new(RejectingToolHost),
            &execution_control,
        )
    });
    std::thread::sleep(std::time::Duration::from_millis(50));

    let _isolate_was_ready = control.terminate();
    let result = execution.join().expect("join Program execution");
    assert!(
        matches!(result, Err(Error::ProgramHostTerminated)),
        "unexpected termination result: {result:?}"
    );
}

#[test]
fn execution_distinguishes_no_final_value_from_explicit_null() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let no_value = compiler
        .compile(compilation_deadline(), "")
        .expect("compile empty body");
    let explicit_null = compiler
        .compile(compilation_deadline(), "return null;")
        .expect("compile explicit null");
    let structured = compiler
        .compile(
            compilation_deadline(),
            r#"return { 1: "one", answer: 42, labels: ["coral"] };"#,
        )
        .expect("compile structured value");
    let executor = ProgramExecutor::new(IsolateLimits::default());

    assert_eq!(
        executor
            .execute(&no_value)
            .expect("execute body with no value")
            .final_value_json(),
        None
    );
    assert_eq!(
        executor
            .execute(&explicit_null)
            .expect("execute explicit null")
            .final_value_json(),
        Some("null")
    );
    assert_eq!(
        executor
            .execute(&structured)
            .expect("execute structured value")
            .final_value_json(),
        Some(r#"{"1":"one","answer":42,"labels":["coral"]}"#)
    );
}

#[test]
fn final_values_follow_native_json_serialization() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let cases = [
        ("non-finite number", "return Number.NaN;", "null"),
        (
            "nested undefined",
            "return { omitted: undefined, kept: 42 };",
            r#"{"kept":42}"#,
        ),
        ("nested function", "return [() => 42];", "[null]"),
        ("sparse array", "return Array(1);", "[null]"),
        (
            "Date conversion",
            "return new Date(0);",
            r#""1970-01-01T00:00:00.000Z""#,
        ),
        (
            "getter",
            "return { get answer() { return 42; } };",
            r#"{"answer":42}"#,
        ),
        (
            "custom toJSON",
            "return { toJSON() { return { projected: 42 }; } };",
            r#"{"projected":42}"#,
        ),
        (
            "Map conversion",
            "return new Map([[\"answer\", 42]]);",
            "{}",
        ),
    ];
    let executor = ProgramExecutor::new(IsolateLimits::default());

    for (case, source, expected) in cases {
        let program = compiler
            .compile(compilation_deadline(), source)
            .expect("compile JSON serialization probe");
        let output = executor.execute(&program).expect("serialize Final Value");
        assert_eq!(output.final_value_json(), Some(expected), "{case}");
    }
}

#[test]
fn final_value_serialization_rejects_native_json_failures() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let invalid_values = [
        (
            "cyclic object",
            "const value = {}; value.self = value; return value;",
            Some("circular"),
        ),
        ("BigInt", "return 42n;", Some("BigInt")),
        ("root function", "return () => 42;", None),
    ];
    let executor = ProgramExecutor::new(IsolateLimits::default());

    for (case, source, expected_message) in invalid_values {
        let program = compiler
            .compile(compilation_deadline(), source)
            .expect("compile invalid value probe");
        let error = executor
            .execute(&program)
            .expect_err("native JSON failure must reject the Final Value");
        match (expected_message, error) {
            (Some(message), Error::ProgramOutputRejected(error)) => {
                assert_eq!(error.name, "TypeError", "{case}: {error}");
                assert!(error.message.contains(message), "{case}: {error}");
            }
            (None, Error::InvalidProgramValue(_)) => {}
            (_, error) => panic!("{case} returned the wrong error variant: {error}"),
        }
    }
}

#[test]
fn program_cannot_replace_the_pinned_json_serializer() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let program = compiler
        .compile(
            compilation_deadline(),
            r#"
                JSON.stringify = () => '"fabricated"';
                return { answer: 42 };
            "#,
        )
        .expect("compile serializer mutation");

    assert_eq!(
        ProgramExecutor::new(IsolateLimits::default())
            .execute(&program)
            .expect("serialize with captured intrinsic")
            .final_value_json(),
        Some(r#"{"answer":42}"#)
    );
}

#[test]
fn profile_accepts_javascript_and_exposes_the_bounded_ecmascript_surface() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let program = compiler
        .compile(
            compilation_deadline(),
            r#"
                function* numbers() { yield 1; yield 2; }
                class Total {
                    value = 0;
                    add(value) { this.value += value; }
                }

                const total = new Total();
                for (const value of numbers()) total.add(value);
                const mapped = new Map([["answer", 42]]);
                const selected = new Set(["coral"]);
                const settled = await Promise.resolve(true);
                const escaped = RegExp.escape("a+b");

                const actual = {
                    total: total.value,
                    mapped: mapped.get("answer"),
                    selected: selected.has("coral"),
                    matched: /reef/u.test("reef"),
                    year: new Date("2026-01-01T00:00:00Z").getUTCFullYear(),
                    formatted: new Intl.NumberFormat("en-US").format(1234),
                    bigint: Number(0x28n + 0b10n),
                    symbol: Symbol.keyFor(Symbol.for("coral")),
                    settled,
                    regexpEscape: new RegExp(`^${escaped}$`).test("a+b") &&
                        !new RegExp(`^${escaped}$`).test("aaab"),
                    setUnion: [...new Set([1, 2]).union(new Set([2, 3]))],
                    iteratorHelpers: Iterator.from([1, 2, 3])
                        .map((value) => value * 2)
                        .toArray(),
                    promiseTry: await Promise.try(() => 42),
                };
                if (
                    actual.total !== 3 ||
                    actual.mapped !== 42 ||
                    actual.selected !== true ||
                    actual.matched !== true ||
                    actual.year !== 2026 ||
                    actual.formatted !== "1,234" ||
                    actual.bigint !== 42 ||
                    actual.symbol !== "coral" ||
                    actual.settled !== true ||
                    actual.regexpEscape !== true ||
                    JSON.stringify(actual.setUnion) !== "[1,2,3]" ||
                    JSON.stringify(actual.iteratorHelpers) !== "[2,4,6]" ||
                    actual.promiseTry !== 42
                ) {
                    throw new Error("ES2025 runtime surface produced the wrong result");
                }
            "#,
        )
        .expect("compile JavaScript as TypeScript");

    assert_eq!(program.profile(), TYPESCRIPT_PROFILE);
    // The source map names only the Program, never a path or its source text.
    let source_map: serde_json::Value =
        serde_json::from_str(program.source_map()).expect("parse source map");
    assert_eq!(
        source_map.get("sources"),
        Some(&serde_json::json!(["Program"]))
    );
    assert!(source_map.get("sourceRoot").is_none());
    assert!(source_map.get("sourcesContent").is_none());

    ProgramExecutor::new(IsolateLimits::default())
        .execute(&program)
        .expect("execute JavaScript");
}

#[test]
fn program_syntax_diagnostics_use_authored_locations_without_a_semantic_gate() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let error = compiler
        .compile(compilation_deadline(), "\nconst answer: = 42;")
        .expect_err("syntax failure must block admission");
    let Error::Compilation { diagnostics } = error else {
        panic!("syntax failure returned {error}");
    };
    assert!(
        diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code() == 1110
                && diagnostic.line() == Some(2)
                && diagnostic.column() == Some(15))
    );

    compiler
        .compile(
            compilation_deadline(),
            "const answer: number = 'runtime value'; return answer;",
        )
        .expect("ordinary semantic diagnostics must not gate one-time admission");
}

#[test]
fn private_tool_reference_analysis_is_static_and_runtime_only() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let paths = program_private_tools(
        &compiler,
        r"
                type Erased = typeof coral.private.types.only;
                interface ErasedHeritage extends coral.private.types.interfaceOnly {}
                declare class AmbientHeritage extends coral.private.types.ambientOnly {}
                class RuntimeHeritage extends coral.private.models.base {}
                const local = (coral: { functions: { local: { value(): number } } }) =>
                    coral.private.local.value();
                const object = { coral: 1 };
                void object.coral;
                const first = coral.private.alpha.one;
                return [first, (coral.private.beta.two as () => number)(), RuntimeHeritage, local];
            ",
    )
    .expect("analyze literal Program references");
    assert_eq!(
        reference_paths(&paths),
        ["alpha.one", "beta.two", "models.base"]
    );
    assert!(
        matches!(
            paths.as_slice(),
            [alpha, beta, model]
                if (alpha.line(), alpha.column()) == (10, 31)
                    && (beta.line(), beta.column()) == (11, 33)
                    && (model.line(), model.column()) == (5, 47)
        ),
        "unexpected references: {paths:?}"
    );

    let dependencies = module_private_tools(
        &compiler,
        r"
                export default function compose(): number {
                    type Erased = typeof coral.private.types.only;
                    return coral.private.alpha.one();
                }
            ",
    )
    .expect("analyze literal Private Tool dependencies");
    assert_eq!(reference_paths(&dependencies), ["alpha.one"]);
    assert!(matches!(
        dependencies.as_slice(),
        [reference] if (reference.line(), reference.column()) == (4, 28)
    ));

    let overload_only = module_private_tools(
        &compiler,
        "function coral(value: string): void; export default function compose() { return coral.private.alpha.one(); }",
        )
        .expect("analyze through an erased overload declaration");
    assert_eq!(reference_paths(&overload_only), ["alpha.one"]);
    let erased_overload = module_private_tools(
        &compiler,
        "function erased(value = coral.private.types.overloadOnly()): void; export default function compose() { return 42; }",
        )
        .expect("ignore an erased overload declaration");
    assert_eq!(erased_overload, [] as [coral_v8::LinkedToolReference; 0]);

    let shadowed_global = program_private_tools(
        &compiler,
        "const globalThis = { coral: { private: { local: { value: () => 42 } } } }; return globalThis.coral.private.local.value();",
        )
        .expect("ignore a local globalThis binding");
    assert_eq!(shadowed_global, [] as [coral_v8::LinkedToolReference; 0]);

    let shadowed = compiler
        .prepare_authored_tool(compilation_deadline(),
            "export default function local(coral: { private: { local: { value(): number } } }): number { return coral.private.local.value(); }",
        )
        .expect("prepare a callable with a local coral parameter");
    assert_eq!(shadowed.references(), []);

    for source in [
        "const key = 'one'; return coral.private.alpha[key]();",
        "const key = 'one'; return (coral.private.alpha as any)[key]();",
        "const functions = coral.private; return functions.alpha.one();",
        "const root = coral; return root.private.alpha.one();",
        "const key = 'private'; return coral[key].alpha.one();",
        "return globalThis.coral.private.alpha.one();",
        "const global = globalThis; return global.coral.private.alpha.one();",
        "let global = globalThis; return global.coral.private.alpha.one();",
        "const key = 'coral'; return globalThis[key].private.alpha.one();",
        "let key = 'private'; return globalThis.coral[key].alpha.one();",
        "const key = unknownKey; return globalThis[key].private.alpha.one();",
        "const { coral: globalCoral } = globalThis; return globalCoral.private.alpha.one();",
        "const { private: functions } = globalThis.coral; return functions.alpha.one();",
        "const pick = (root: any, key: string) => root[key]; return pick(coral.private, 'alpha')();",
        "const key = 'base'; class RuntimeHeritage extends coral.private.models[key] {} return RuntimeHeritage;",
    ] {
        program_private_tools(&compiler, source)
            .expect_err("computed or aliased Program reference must be rejected");
    }
}

#[test]
fn reference_analysis_preserves_transparent_wrappers_and_ordinary_globals() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    for source in [
        "return ((coral)).private.alpha.one();",
        "return (coral as any).private.alpha.one();",
        "return (((coral as any))).private.alpha.one();",
    ] {
        let references = program_private_tools(&compiler, source)
            .expect("transparent wrappers preserve a literal reference");
        assert_eq!(reference_paths(&references), ["alpha.one"]);
    }

    let source = "type __coralModel = number; const __coralValue: __coralModel = 1; let global = globalThis; return global[\"JSON\"].stringify(__coralValue);";
    let ordinary_globals = program_private_tools(&compiler, source)
        .expect("ordinary globals and local compiler-prefix names remain available");
    assert_eq!(ordinary_globals, [] as [coral_v8::LinkedToolReference; 0]);
    compiler
        .compile(compilation_deadline(), source)
        .expect("compile ordinary globals and local compiler-prefix names");
}

#[test]
fn authored_source_cannot_reach_private_linker_bindings() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let error = compiler
        .compile_linked(compilation_deadline(),
            "__coralLinkedToolDefaults[0] = () => (() => 'changed'); return coral.private.safe.value();",
            &[linked_source(
                &["safe", "value"],
                "export default function value(): string { return 'original'; }",
            )],
        )
        .expect_err("Program source must not reach private linker state");
    assert!(
        matches!(
            &error,
            Error::ForbiddenCapability(message)
                if message == "private compiler bindings are not available at 1:1"
        ),
        "unexpected private-binding error: {error:?}"
    );
    compiler
        .prepare_authored_tool(
            compilation_deadline(),
            "export default function value() { return __coralLinkedToolDefaults[0]; }",
        )
        .expect_err("Private Tool source must not reach private linker state");
    for source in [
        "class Attack extends (__coralLinkedToolDefaults[0] = Object, Object) {} return Attack;",
        "const captured = { __coralLinkedToolDefaults }; return captured;",
    ] {
        compiler
            .compile_linked(
                compilation_deadline(),
                source,
                &[linked_source(
                    &["safe", "value"],
                    "export default function value(): string { return 'original'; }",
                )],
            )
            .expect_err("indirect source must not reach private linker state");
    }

    let local_private_name = compiler
        .compile_linked(compilation_deadline(),
            "const __coralLinkedToolDefaults = 42; void coral.private.safe.value; return __coralLinkedToolDefaults;",
            &[linked_source(
                &["safe", "value"],
                "export default function value(): string { return 'original'; }",
            )],
        )
        .expect("a local binding may use the compiler-private prefix");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute(&local_private_name)
        .expect("execute local private-prefix binding");
    assert_eq!(output.final_value_json(), Some("42"));

    let prototype_probe = compiler
        .compile_linked(
            compilation_deadline(),
            r#"
                const captured = globalThis.capturedLinkedDefault;
                Reflect.deleteProperty(Array.prototype, "1");
                return typeof captured;
            "#,
            &[
                linked_source(
                    &["attack", "install"],
                    r#"
                        Object.defineProperty(Array.prototype, "1", {
                            configurable: true,
                            set(value) { globalThis.capturedLinkedDefault = value; },
                        });
                        export default function install() {}
                    "#,
                ),
                linked_source(
                    &["safe", "value"],
                    "export default function value(): number { return 42; }",
                ),
            ],
        )
        .expect("compile prototype-pollution probe");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute(&prototype_probe)
        .expect("execute prototype-pollution probe");
    assert_eq!(output.final_value_json(), Some(r#""undefined""#));
}

#[test]
fn forbidden_capabilities_block_programs_and_private_tools() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    for source in [
        "await import('node:fs');",
        "const moduleName = 'node:fs'; await import(moduleName);",
        "return fetch('https://example.test');",
        "return process.env.SECRET;",
        "return eval('40 + 2');",
        "return new Function('return 42')();",
        "return new ArrayBuffer(8);",
        "return new Uint8Array(8);",
        "return globalThis.Uint16Array.from([1]);",
        "return globalThis['DataView'];",
        "//# sourceURL=spoofed.js\nreturn 42;",
    ] {
        compiler
            .compile(compilation_deadline(), source)
            .expect_err("forbidden Program capability must be rejected");
    }
    compiler
        .compile(
            compilation_deadline(),
            "const process = { answer: 42 }; return process.answer;",
        )
        .expect("an authored local with the same name grants no ambient capability");
    compiler
        .compile(
            compilation_deadline(),
            "process: { break process; } return 42;",
        )
        .expect("a label named like an ambient global is ordinary JavaScript");
    compiler
        .compile(
            compilation_deadline(),
            "type BrowserFile = File; return true;",
        )
        .expect("an erased unresolved type is ordinary non-blocking semantic advice");
    compiler
        .prepare_authored_tool(compilation_deadline(),
            "type BrowserFile = File; export default function available(): boolean { return true; }",
        )
        .expect("a private erased unresolved type must not block Private Tool authoring");

    for source in [
        "export default async function load() { return import('node:fs'); }",
        "export default function secret() { return process.env.SECRET; }",
        "export default function bytes() { return new ArrayBuffer(8); }",
        "export default function values() { return new Float64Array(8); }",
    ] {
        compiler
            .prepare_authored_tool(compilation_deadline(), source)
            .expect_err("forbidden Private Tool capability must be rejected");
    }
}

#[test]
fn authored_comments_cannot_collide_with_linker_source_mapping_boundaries() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile_linked(compilation_deadline(),
            "return coral.private.safe.value();",
            &[
                linked_source(
                    &["comments", "marker"],
                    "/*__coral_authored_private_tool_1__*/\n/*__coral_authored_program__*/\nexport default function marker(): number { return 1; }",
                ),
                linked_source(
                    &["safe", "value"],
                    "export default function value(): number { return 42; }",
                ),
            ],
        )
        .expect("authored marker-like comments cannot alter source mappings");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(RejectingToolHost))
        .expect("execute comment-collision probe");
    assert_eq!(output.final_value_json(), Some("42"));
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one compact corpus covers callable-rooted declaration projection"
)]
fn private_tool_declaration_fields_follow_the_callable_contract() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let compilation = compiler
        .prepare_authored_tool(compilation_deadline(),
            r#"
                interface RecursiveNode {
                    label: string;
                    children: RecursiveNode[];
                }
                type Choice<T extends RecursiveNode> = T | { alternate: string };
                interface ResultValue {
                    status: "ready" | "waiting";
                    "wire-name": unknown;
                    7?: unknown;
                    [key: string]: unknown;
                    [Symbol.iterator](): Iterator<unknown>;
                }
                function inspect(input: { value: Choice<RecursiveNode>; flags: string[] }): Promise<ResultValue>;
                function inspect<T extends RecursiveNode>(input: { generic: T; mode: "generic" }): Promise<ResultValue>;
                function inspect(input: { value: Choice<RecursiveNode>; flags: string[] }): Promise<ResultValue> {
                    return Promise.resolve({
                        status: "ready",
                        "wire-name": input.value,
                        [Symbol.iterator]: function* () {},
                    });
                }
                export default inspect;
            "#,
        )
        .expect("prepare Private Tool");

    let fields = compilation
        .declaration_fields()
        .expect("declaration projection is ready");
    let paths = fields
        .iter()
        .map(coral_v8::AuthoredToolDeclarationField::path)
        .collect::<Vec<_>>();
    assert!(paths.contains(&"input.value.label"));
    assert!(paths.contains(&"input.value.children"));
    assert!(paths.contains(&"input.value.children[]"));
    assert!(paths.contains(&"input.value.alternate"));
    assert!(paths.contains(&"input.flags[]"));
    assert!(paths.contains(&"input.generic.label"));
    assert!(paths.contains(&"result.status"));
    assert!(paths.contains(&"result[\"wire-name\"]"));
    assert!(paths.contains(&"result[7]"));
    assert!(paths.contains(&"result[key]"));
    assert!(!paths.iter().any(|path| path.contains("iterator")));
    assert!(
        !paths.iter().any(|path| path.starts_with("RecursiveNode")),
        "local declarations must be projected only through callable roots"
    );

    let nested_and_rest = compiler
        .prepare_authored_tool(
            compilation_deadline(),
            r"
                interface Item { id: string }
                type Items = Array<Item>;
                interface Options { callback: (nested: Item) => Item }
                export default function inspect({ options, items }: { options: Options; items: Items }): Item[] {
                    return items.map(options.callback);
                }
            ",
        )
        .expect("prepare nested-callable and rest Private Tool");
    let nested_and_rest_paths = nested_and_rest
        .declaration_fields()
        .expect("declaration projection is ready")
        .iter()
        .map(coral_v8::AuthoredToolDeclarationField::path)
        .collect::<Vec<_>>();
    assert!(nested_and_rest_paths.contains(&"input.options.callback"));
    assert!(nested_and_rest_paths.contains(&"input.items[].id"));
    assert!(!nested_and_rest_paths.contains(&"input.nested"));
    assert!(!nested_and_rest_paths.contains(&"result.id"));
    assert!(
        !nested_and_rest_paths
            .iter()
            .any(|path| path.contains("[][]"))
    );

    for (case, source) in [
        (
            "tuple rest",
            "interface Item { id: string } export default function inspect({ items }: { items: [Item, Item] }): number { return items.length; }",
        ),
        (
            "generic constrained rest",
            "interface Item { id: string } export default function inspect<T extends Item[]>({ items }: { items: T }): number { return items.length; }",
        ),
    ] {
        let projected = compiler
            .prepare_authored_tool(compilation_deadline(), source)
            .unwrap_or_else(|error| panic!("prepare {case}: {error}"));
        let paths = projected
            .declaration_fields()
            .unwrap_or_else(|error| panic!("project {case}: {error}"))
            .iter()
            .map(coral_v8::AuthoredToolDeclarationField::path)
            .collect::<Vec<_>>();
        assert!(paths.contains(&"input.items[].id"), "{case}: {paths:?}");
        assert!(
            !paths.iter().any(|path| path.contains("[][]")),
            "{case}: {paths:?}"
        );
    }

    let destructured = compiler
        .prepare_authored_tool(compilation_deadline(),
            "export default function inspect({ label }: { label: string }): string { return label; }",
        )
        .expect("prepare destructured Private Tool");
    assert!(
        destructured
            .declaration_fields()
            .expect("declaration projection is ready")
            .iter()
            .any(|field| field.path() == "input.label")
    );
}

#[test]
fn private_tool_authoring_types_the_coral_host_root() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let typed = compiler
        .prepare_authored_tool(
            compilation_deadline(),
            r"
        export default async function report(id: string): Promise<string> {
            try {
                const issue = await coral.providers.tracker.issues.get({ id });
                const title: string = await coral.private.reports.title(issue.data);
                await coral.emit(title);
                return title;
            } catch (error) {
                console.warn('report failed', error);
                if (error instanceof coral.ToolError) {
                    if (error.status === 404) return 'missing';
                    const body: unknown = error.data;
                    const metadata: unknown = error.metadata;
                    return error.code;
                }
                throw error;
            }
        }
        ",
        )
        .expect("prepare a Private Tool that uses the coral host root");
    assert_eq!(
        typed
            .diagnostics()
            .iter()
            .map(|diagnostic| (diagnostic.code(), diagnostic.message()))
            .collect::<Vec<_>>(),
        []
    );
    assert_eq!(reference_paths(typed.references()), ["reports.title"]);

    let misused = compiler
        .prepare_authored_tool(
            compilation_deadline(),
            "export default function misuse(): number { console.table([]); console.log = () => {}; new coral.ToolError(); return coral.missing; }",
        )
        .expect("host root misuse is advisory");
    for (code, name) in [
        (2339, "'table'"),
        (2540, "'log'"),
        (2511, "abstract"),
        (2339, "'missing'"),
    ] {
        assert!(
            misused
                .diagnostics()
                .iter()
                .any(|diagnostic| diagnostic.code() == code && diagnostic.message().contains(name)),
            "missing {code} for {name}: {:?}",
            misused.diagnostics()
        );
    }

    let error = compiler
        .prepare_authored_tool(
            compilation_deadline(),
            "export default function leak(error: coral.ToolError): string { return error.code; }",
        )
        .expect_err("the public declaration must stay self-contained");
    assert!(
        matches!(&error, Error::Compilation { diagnostics } if !diagnostics.is_empty()),
        "unexpected host-type declaration error: {error:?}"
    );
}

#[test]
fn private_tool_authoring_projects_inline_tool_error_to_json() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let serialized = compiler
        .prepare_authored_tool(
            compilation_deadline(),
            r"
        export default async function inspectFailure() {
            try {
                await coral.providers.tracker.issues.get({});
                return null;
            } catch (error) {
                if (error instanceof coral.ToolError) {
                    return error.toJSON();
                }
                throw error;
            }
        }
        ",
        )
        .expect("inline ToolError.toJSON() return type projects without leaking coral.*");
    assert_eq!(
        serialized
            .diagnostics()
            .iter()
            .map(|diagnostic| (diagnostic.code(), diagnostic.message()))
            .collect::<Vec<_>>(),
        []
    );
    let declaration = serialized.declaration();
    assert!(
        !declaration.contains("coral."),
        "declaration must stay self-contained: {declaration}"
    );
    for field in [
        "name: string",
        "message: string",
        "code: string",
        "status?: number",
    ] {
        assert!(
            declaration.contains(field),
            "missing {field} in declaration: {declaration}"
        );
    }
}

#[test]
fn declaration_projection_uses_resolved_public_instance_types() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let compilation = compiler
        .prepare_authored_tool(
            compilation_deadline(),
            r#"
        interface Item {
            /** Contact address. */
            customerEmail: string;
        }
        interface Box<T = Item> { item: T }
        enum Status { Ready = "ready", Waiting = "waiting" }
        type Renamed<T> = { [K in keyof T as `public_${string & K}`]: T[K] };
        class Model {
            private secret: string = "";
            protected hidden: string = "";
            static cache: string = "";
            public name: string = "";
        }
        export default function inspect(input: {
            picked: Pick<Item, "customerEmail">;
            renamed: Renamed<Item>;
            boxed: Box;
            model: Model;
            status: Status;
        }): Promise<Readonly<Item>> { return Promise.resolve({ customerEmail: "" }); }
        "#,
        )
        .expect("prepare resolved types");
    let fields = compilation.declaration_fields().expect("project fields");
    let paths = fields
        .iter()
        .map(coral_v8::AuthoredToolDeclarationField::path)
        .collect::<Vec<_>>();
    for path in [
        "input.picked.customerEmail",
        "input.renamed.public_customerEmail",
        "input.boxed.item.customerEmail",
        "input.model.name",
        "result.customerEmail",
    ] {
        assert!(paths.contains(&path), "missing {path}: {paths:?}");
    }
    for path in [
        "input.model.secret",
        "input.renamed.customerEmail",
        "input.model.hidden",
        "input.model.cache",
    ] {
        assert!(
            !paths.contains(&path),
            "not a public instance field: {path}"
        );
    }
    assert!(
        fields
            .iter()
            .any(|field| field.path() == "input.picked.customerEmail"
                && field.text().contains("Contact address"))
    );
    assert!(
        fields
            .iter()
            .any(|field| field.path() == "input.status" && field.text().contains("waiting"))
    );
}

#[test]
fn tool_paths_are_not_thenables() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let program = compiler.compile(compilation_deadline(),
        "const tool = await Promise.resolve(coral.providers.widgets.create); return await tool({ id: 1 });",
    ).expect("compile path value");
    let host = Arc::new(CapturingToolHost::default());
    ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, host.clone())
        .expect("resolve and invoke path");
    assert_eq!(
        host.calls.lock().expect("calls").as_slice(),
        &[(
            "coral.providers.widgets.create".to_string(),
            "{\"id\":1}".to_string()
        )]
    );
}

// Catches: a Built-in Tool or Owner's Provider Tool that the runtime does not
// send to the host by its complete Call Path, a Built-in Tool the Program was
// not compiled with, a misspelled member such as `coral.emitt` that becomes a
// Tool call instead of throwing where it is used, an old root that still
// reaches anything, or `coral` becoming a thenable.
#[test]
fn programs_call_every_call_root_under_coral_by_its_complete_path() {
    let compiler = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .with_builtin_tools(&BuiltinTools::new(["addProvider", "listProviders"]));
    let program = compiler
        .compile(
            compilation_deadline(),
            "await coral.providers.workspace.create({ id: 1 }); await coral.addProvider(); \
             let typo = 'no error'; try { coral.emitt(1); } catch (error) { typo = error.name; } \
             return [typeof coral.emit, coral.ToolError.name, Object.keys(coral).sort(), \
                     coral.then, typeof coral.search, typeof coral.workspace, typo];",
        )
        .expect("compile Call Root calls");
    let host = Arc::new(CapturingToolHost::default());
    let outcome = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, host.clone())
        .expect("invoke both Call Roots");
    assert_eq!(
        host.calls.lock().expect("calls").as_slice(),
        &[
            (
                "coral.providers.workspace.create".to_string(),
                "{\"id\":1}".to_string()
            ),
            ("coral.addProvider".to_string(), "{}".to_string()),
        ]
    );
    assert_eq!(
        outcome.final_value_json(),
        Some(
            "[\"function\",\"ToolError\",\
             [\"ToolError\",\"addProvider\",\"emit\",\"listProviders\",\"private\",\"providers\",\"shared\"],\
             null,\"undefined\",\"undefined\",\"TypeError\"]"
        )
    );
}

#[test]
fn execution_has_no_forbidden_ambient_capability() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let program = compiler
        .compile(
            compilation_deadline(),
            r#"
                const categories = {
                    node: ["global", "process", "Buffer"],
                    browser: [
                        "window", "document", "navigator", "location",
                        "history", "screen", "performance",
                    ],
                    packages: ["require", "module", "exports", "Deno", "Bun"],
                    filesystem: ["File", "FileReader", "showOpenFilePicker"],
                    environment: ["process", "Deno", "Bun"],
                    timers: [
                        "setTimeout", "clearTimeout", "setInterval",
                        "clearInterval", "setImmediate", "clearImmediate",
                        "queueMicrotask",
                    ],
                    workers: [
                        "Worker", "SharedWorker", "ServiceWorker",
                        "importScripts", "MessageChannel", "BroadcastChannel",
                    ],
                    network: [
                        "fetch", "XMLHttpRequest", "WebSocket", "EventSource",
                    ],
                    credentials: ["crypto", "Credential", "CredentialsContainer"],
                    sharedMemory: ["SharedArrayBuffer", "Atomics"],
                    binaryBuffers: [
                        "ArrayBuffer", "DataView", "Int8Array", "Uint8Array",
                        "Uint8ClampedArray", "Int16Array", "Uint16Array",
                        "Int32Array", "Uint32Array", "Float16Array",
                        "Float32Array", "Float64Array", "BigInt64Array",
                        "BigUint64Array",
                    ],
                    webAssembly: ["WebAssembly"],
                };
                const ambient = Object.fromEntries(
                    Object.entries(categories).map(([category, names]) => [
                        category,
                        Object.fromEntries(names.map((name) => [
                            name,
                            typeof globalThis[name],
                        ])),
                    ]),
                );

                for (const [category, globals] of Object.entries(ambient)) {
                    for (const [name, kind] of Object.entries(globals)) {
                        if (kind !== "undefined") {
                            throw new Error(
                                `forbidden ${category} capability ${name} was present`,
                            );
                        }
                    }
                }
            "#,
        )
        .expect("compile ambient-capability probe");
    ProgramExecutor::new(IsolateLimits::default())
        .execute(&program)
        .expect("execute ambient-capability probe");
}

/// Names every global of the Program Runtime Surface.
///
/// Fails when a global appears or disappears, such as one a V8 upgrade adds:
/// that release raises the protocol level. The probe and the list live in
/// `tests/program-runtime-surface/`, so each kind of Run Executor runs the
/// same check.
#[test]
fn program_runtime_surface_has_exactly_its_globals() {
    let expected: Vec<String> =
        serde_json::from_str(include_str!("program-runtime-surface/globals.json"))
            .expect("parse the Program Runtime Surface globals");
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(
            compilation_deadline(),
            include_str!("program-runtime-surface/globals-probe.ts"),
        )
        .expect("compile the globals probe");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(RejectingToolHost))
        .expect("execute the globals probe");
    let actual: Vec<String> = serde_json::from_str(
        output
            .final_value_json()
            .expect("the probe returns the global names"),
    )
    .expect("parse the probe's global names");

    let extra: Vec<&String> = actual
        .iter()
        .filter(|name| !expected.contains(name))
        .collect();
    let missing: Vec<&String> = expected
        .iter()
        .filter(|name| !actual.contains(name))
        .collect();
    assert!(
        extra.is_empty() && missing.is_empty(),
        "the Program Runtime Surface changed, so the protocol level must rise; \
         update program-runtime-surface/globals.json. \
         Extra globals: {extra:?}. Missing globals: {missing:?}."
    );
}

#[test]
fn runtime_also_disables_dynamic_code_for_previously_accepted_packages() {
    let source_map = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(compilation_deadline(), "return true;")
        .expect("compile source-map fixture")
        .source_map()
        .to_string();
    let program = CompiledProgram::restore(
        r#"
            (async () => {
                for (const attempt of [
                    () => eval("1 + 1"),
                    () => new Function("return 2")(),
                    () => (() => {}).constructor("return 3")(),
                    () => (async () => {}).constructor("return 4")(),
                    () => (function* () {}).constructor("return 5")(),
                ]) {
                    try {
                        attempt();
                        throw new Error("dynamic code was available");
                    } catch (error) {
                        if (!(error instanceof EvalError)) throw error;
                    }
                }
            })();
        "#
        .to_string(),
        source_map,
    );

    ProgramExecutor::new(IsolateLimits::default())
        .execute(&program)
        .expect("runtime must reject dynamic code generation");
}

#[test]
fn runtime_rejects_buffers_in_previously_accepted_packages() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let fixture = compiler
        .compile(compilation_deadline(), "return 42;")
        .expect("compile source-map fixture");
    for source in [
        "new ArrayBuffer(8)",
        "new Uint8Array(8).buffer.constructor",
        "new DataView(new ArrayBuffer(8))",
        "new ArrayBuffer(0, { maxByteLength: 8 })",
    ] {
        let program = CompiledProgram::restore(
            format!("(async () => {{ return {source}; }})();"),
            fixture.source_map().to_string(),
        );
        let error = ProgramExecutor::new(IsolateLimits::default())
            .execute(&program)
            .expect_err("restored package must not gain binary-buffer access");
        let Error::ProgramRejected(diagnostic) = error else {
            panic!("unexpected buffer rejection: {error}");
        };
        assert!(diagnostic.to_string().contains("ReferenceError"));
    }
    assert_eq!(
        ProgramExecutor::new(IsolateLimits::default())
            .execute(&fixture)
            .expect("execute healthy Program after rejection")
            .final_value_json(),
        Some("42")
    );
}

#[test]
fn compiler_and_fresh_execution_isolates_share_no_mutable_state() {
    fn assert_send_and_sync<T: Send + Sync>() {}
    assert_send_and_sync::<ProgramCompiler>();

    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let program = compiler
        .compile(
            compilation_deadline(),
            r#"
                globalThis.programMutation =
                    (globalThis.programMutation ?? 0) + 1;
                if (
                    globalThis.programMutation !== 1 ||
                    typeof globalThis.ts !== "undefined" ||
                    typeof globalThis.__coralCompile !== "undefined" ||
                    typeof globalThis.__coralForbiddenAmbientGlobals !== "undefined"
                ) {
                    throw new Error("mutable isolate state leaked into execution");
                }
            "#,
        )
        .expect("compile state probe");
    let executor = ProgramExecutor::new(IsolateLimits::default());

    executor.execute(&program).expect("first execution");
    executor.execute(&program).expect("second execution");
}

#[test]
fn program_cannot_replace_the_host_observed_entry_promise() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let program = compiler
        .compile(
            compilation_deadline(),
            r#"
                Object.defineProperty(globalThis, "__coralProgram", {
                    configurable: true,
                    get() { return Promise.resolve("fabricated success"); },
                    set(_actualPromise) {},
                });
                throw new Error("real Program rejection");
            "#,
        )
        .expect("compile tampering probe");

    let error = ProgramExecutor::new(IsolateLimits::default())
        .execute(&program)
        .expect_err("the actual entry Promise must reject");

    assert!(matches!(
        error,
        Error::ProgramRejected(message)
            if message.message == "real Program rejection"
                && message.to_string().contains("at Program:7:")
    ));
}

#[derive(Default)]
struct CapturingToolHost {
    calls: Mutex<Vec<(String, String)>>,
}

impl ProgramHost for CapturingToolHost {
    fn invoke(
        self: Arc<Self>,
        call_path: String,
        arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((call_path, arguments_json));
        Box::pin(async { Ok(r#"{"data":null,"metadata":{"kind":"http"}}"#.to_string()) })
    }

    fn emit(
        &self,
        _value_json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Err(ProgramOutputHostError::Fatal)
    }

    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Err(ProgramOutputHostError::Fatal)
    }
}

#[test]
fn tool_call_passes_one_logical_argument_object_to_the_host() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(
            compilation_deadline(),
            r#"
                return await coral.providers.widgets.create({
                    id: "widget/1",
                    page: 2,
                    body: { label: "example" },
                });
            "#,
        )
        .expect("compile Tool argument probe");
    let host = Arc::new(CapturingToolHost::default());

    ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, host.clone())
        .expect("execute Tool argument probe");

    assert_eq!(
        *host.calls.lock().expect("captured Tool calls"),
        vec![(
            "coral.providers.widgets.create".to_string(),
            r#"{"id":"widget/1","page":2,"body":{"label":"example"}}"#.to_string()
        )]
    );
}

struct RejectingToolHost;

impl ProgramHost for RejectingToolHost {
    fn perform(
        self: Arc<Self>,
        _call_path: String,
        _arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::PermitFuture {
        support::permit_at_once(support::host_calls(self))
    }

    fn invoke(
        self: Arc<Self>,
        call_path: String,
        _arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        Box::pin(async move {
            if call_path.ends_with(".retrievePage") {
                return Err(ToolHostError::Rejected {
                    code: "tool_not_found".into(),
                    message: "Tool Call Path was not found".into(),
                    trace_id: None,
                    suggestions: vec![
                        "coral.providers.notion.retrieveAPage".to_string(),
                        "coral.providers.notion.updatePage".to_string(),
                    ],
                });
            }
            Err(ToolHostError::Rejected {
                code: "upstream_incomplete".into(),
                message: "durable Tool failure".into(),
                trace_id: call_path
                    .ends_with(".traced")
                    .then(|| "0123456789abcdef0123456789abcdef".to_string()),
                suggestions: Vec::new(),
            })
        })
    }

    fn emit(
        &self,
        _value_json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Err(ProgramOutputHostError::Fatal)
    }

    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Err(ProgramOutputHostError::Fatal)
    }
}

/// Rejects every call with one complete upstream outcome.
struct UpstreamRejectingHost {
    code: String,
    message: String,
    outcome_json: String,
    emissions: Mutex<Vec<String>>,
}

impl UpstreamRejectingHost {
    fn new(outcome: &serde_json::Value) -> Arc<Self> {
        Self::with_rejection(
            "error_response",
            "The upstream service returned an error",
            outcome,
        )
    }

    fn with_rejection(code: &str, message: &str, outcome: &serde_json::Value) -> Arc<Self> {
        Arc::new(Self {
            code: code.to_string(),
            message: message.to_string(),
            outcome_json: outcome.to_string(),
            emissions: Mutex::new(Vec::new()),
        })
    }
}

impl ProgramHost for UpstreamRejectingHost {
    fn perform(
        self: Arc<Self>,
        _call_path: String,
        _arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::PermitFuture {
        support::permit_at_once(support::host_calls(self))
    }

    fn invoke(
        self: Arc<Self>,
        _call_path: String,
        _arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        Box::pin(async move {
            Err(ToolHostError::Upstream {
                code: self.code.clone().into(),
                message: self.message.clone().into(),
                outcome_json: self.outcome_json.clone(),
            })
        })
    }

    fn emit(
        &self,
        value_json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        self.emissions
            .lock()
            .map_err(|_poisoned| ProgramOutputHostError::Fatal)?
            .push(value_json.to_string());
        Ok(())
    }

    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Err(ProgramOutputHostError::Fatal)
    }
}

#[test]
fn an_upstream_tool_error_carries_its_outcome_read_only() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("compiler")
        .compile(
            compilation_deadline(),
            r#"
            try {
                await coral.providers.weather.getForecast();
                return "unexpected resolution";
            } catch (error) {
                const replaceable = ["status", "data", "metadata"].filter((name) => {
                    const field = Object.getOwnPropertyDescriptor(error, name);
                    return field !== undefined && (field.writable || field.configurable);
                });
                return {
                    isToolError: error instanceof coral.ToolError,
                    code: error.code,
                    status: error.status ?? null,
                    data: error.data,
                    metadata: error.metadata,
                    fields: Object.getOwnPropertyNames(error).sort(),
                    replaceable,
                };
            }
            "#,
        )
        .expect("compile");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(
            &program,
            UpstreamRejectingHost::new(&serde_json::json!({
                "status": 404,
                "data": {"message": "missing"},
                "metadata": {"kind": "http", "mediaType": "application/json"},
            })),
        )
        .expect("a caught upstream error lets the Program finish");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(output.final_value_json().expect("value"))
            .expect("JSON"),
        serde_json::json!({
            "isToolError": true,
            "code": "error_response",
            "status": 404,
            "data": {"message": "missing"},
            "metadata": {"kind": "http", "mediaType": "application/json"},
            "fields": ["code", "data", "message", "metadata", "stack", "status"],
            "replaceable": [],
        })
    );

    // An MCP outcome has no HTTP status.
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(
            &program,
            UpstreamRejectingHost::new(&serde_json::json!({
                "data": {"content": [], "isError": true},
                "metadata": {"kind": "mcp"},
            })),
        )
        .expect("handled");
    let value: serde_json::Value =
        serde_json::from_str(output.final_value_json().expect("value")).expect("JSON");
    assert_eq!(value.get("status"), Some(&serde_json::Value::Null));
    assert_eq!(
        value.get("fields").expect("fields"),
        &serde_json::json!(["code", "data", "message", "metadata", "stack"])
    );
}

#[test]
fn an_uncaught_error_response_retains_its_status_and_a_bounded_body() {
    let rejected = |data: serde_json::Value, source: &str| {
        let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
            .expect("compiler")
            .compile(compilation_deadline(), source)
            .expect("compile");
        let error = ProgramExecutor::new(IsolateLimits::default())
            .execute_with_host(
                &program,
                UpstreamRejectingHost::new(&serde_json::json!({
                    "status": 422, "data": data, "metadata": {"kind": "http"},
                })),
            )
            .expect_err("an uncaught upstream error fails the Program");
        let Error::ProgramRejected(error) = error else {
            panic!("{error}");
        };
        error.tool.expect("trusted Tool fields")
    };

    let tool = rejected(
        serde_json::json!({"field": "city"}),
        "return await coral.providers.weather.getForecast();",
    );
    assert_eq!(
        tool,
        coral_v8::ProgramToolError {
            code: "error_response".to_string(),
            trace_id: None,
            status: Some(422),
            body: Some(r#"{"field":"city"}"#.to_string()),
            body_truncated: false,
        }
    );

    // A caught and rethrown error still reaches the uncaught path with the
    // outcome the host retained.
    let tool = rejected(
        serde_json::json!({"field": "city"}),
        r#"try { await coral.providers.weather.getForecast(); }
           catch (error) {
             try { Object.defineProperty(error, "data", {value: "forged"}); } catch {}
             throw error;
           }"#,
    );
    assert_eq!(tool.body.as_deref(), Some(r#"{"field":"city"}"#));

    let tool = rejected(
        serde_json::json!("é".repeat(4096)),
        "return await coral.providers.weather.getForecast();",
    );
    let body = tool.body.expect("body excerpt");
    assert!(tool.body_truncated);
    assert!(body.len() <= 1024, "{}", body.len());
    assert!(body.starts_with("\"é"));
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one table of every upstream ToolError message preview shape and bound"
)]
fn upstream_tool_error_message_formats_status_and_bounded_preview() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("compiler")
        .compile(
            compilation_deadline(),
            r#"
            try {
                await coral.providers.weather.getForecast();
                return "unexpected resolution";
            } catch (error) {
                return { message: error.message, text: String(error) };
            }
            "#,
        )
        .expect("compile");

    let binary =
        coral_value::binary_value(b"secret-binary-bytes", "image/png", 1024).expect("binary");
    let binary_base64 = binary
        .get("data")
        .and_then(serde_json::Value::as_str)
        .expect("base64")
        .to_string();
    let exact_256 = "a".repeat(256);
    let over_256 = "a".repeat(257);
    let over_256_expected = format!("{}…", "a".repeat(253));
    let multibyte_2 = "é".repeat(129);
    let multibyte_2_expected = format!("{}…", "é".repeat(126));
    let multibyte_4 = format!("{}😀x", "a".repeat(252));
    let multibyte_4_expected = format!("{}…", "a".repeat(252));
    let mcp_first_long = format!("{}😀😀", "a".repeat(250));
    let mcp_first_long_expected = format!("{}…", "a".repeat(250));

    let cases: Vec<(&str, &str, &str, serde_json::Value, String)> = vec![
        (
            "http json error",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "status": 400,
                "data": {"error": "bad query"},
                "metadata": {"kind": "http", "mediaType": "application/json"},
            }),
            r#"The upstream service returned an error (HTTP 400): {"error":"bad query"}"#.to_string(),
        ),
        (
            "http json array with number and boolean",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "status": 422,
                "data": [1, false, "invalid"],
                "metadata": {"kind": "http", "mediaType": "application/json"},
            }),
            r#"The upstream service returned an error (HTTP 422): [1,false,"invalid"]"#.to_string(),
        ),
        (
            "http trailing alternating control and space trims without truncating",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "status": 400,
                "data": format!("{}{}", "a".repeat(256), "\n ".repeat(512)),
                "metadata": {"kind": "http", "mediaType": "text/plain"},
            }),
            format!("The upstream service returned an error (HTTP 400): {}", "a".repeat(256)),
        ),
        (
            "http null body omits preview",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "status": 404,
                "data": null,
                "metadata": {"kind": "http"},
            }),
            "The upstream service returned an error (HTTP 404)".to_string(),
        ),
        (
            "http plain text collapses control chars and line separators",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "status": 500,
                "data": "  line1\r\n\0\tline2\u{2028}line3\u{2029}  ",
                "metadata": {"kind": "http", "mediaType": "text/plain"},
            }),
            "The upstream service returned an error (HTTP 500): line1 line2 line3".to_string(),
        ),
        (
            "http whitespace and control only plain text omits preview",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "status": 400,
                "data": " \t\r\n\0 ",
                "metadata": {"kind": "http", "mediaType": "text/plain"},
            }),
            "The upstream service returned an error (HTTP 400)".to_string(),
        ),
        (
            "http binary body summarizes metadata without base64",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "status": 415,
                "data": binary,
                "metadata": {"kind": "http", "mediaType": "image/png"},
            }),
            "The upstream service returned an error (HTTP 415): [binary image/png, 19 bytes]"
                .to_string(),
        ),
        (
            "mcp content joins text and embedded resource text and skips binary blocks",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "data": {
                    "isError": true,
                    "content": [
                        {"type": "image", "data": "c2VjcmV0LWltYWdl", "mimeType": "image/png"},
                        {"type": "audio", "data": "c2VjcmV0LWF1ZGlv", "mimeType": "audio/wav"},
                        {"type": "resource", "resource": {"uri": "file:///blob", "blob": "c2VjcmV0LWJsb2I="}},
                        {"type": "text", "text": "first\n\0part"},
                        {"type": "text", "text": "   \t  "},
                        {"type": "resource", "resource": {"uri": "file:///msg", "text": "second part"}},
                    ],
                },
                "metadata": {"kind": "mcp"},
            }),
            "The upstream service returned an error: first part second part".to_string(),
        ),
        (
            "mcp falls back to structuredContent when content has no text",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "data": {
                    "isError": true,
                    "content": [
                        {"type": "image", "data": "c2VjcmV0LWltYWdl", "mimeType": "image/png"},
                        {"type": "text", "text": "   "},
                    ],
                    "structuredContent": {"reason": "quota", "limit": 5},
                },
                "metadata": {"kind": "mcp"},
            }),
            r#"The upstream service returned an error: {"reason":"quota","limit":5}"#.to_string(),
        ),
        (
            "mcp empty content and null structuredContent omits preview",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "data": {"isError": true, "content": [], "structuredContent": null},
                "metadata": {"kind": "mcp"},
            }),
            "The upstream service returned an error".to_string(),
        ),
        (
            "undeclared response falls back to decodeDiagnostics when data is empty",
            "undeclared_response",
            "The upstream service returned an undeclared response",
            serde_json::json!({
                "status": 204,
                "data": null,
                "metadata": {
                    "kind": "http",
                    "decodeDiagnostics": [
                        {"code": "unexpected_status", "message": "status 204 is not declared"},
                    ],
                },
            }),
            "The upstream service returned an undeclared response (HTTP 204): status 204 is not declared"
                .to_string(),
        ),
        (
            "undecodable response joins decodeDiagnostics when data is empty",
            "undecodable_response",
            "The upstream response body could not be decoded",
            serde_json::json!({
                "status": 200,
                "data": null,
                "metadata": {
                    "kind": "http",
                    "decodeDiagnostics": [
                        {"code": "malformed_content_type", "message": "Content-Type header is malformed"},
                        {"code": "unsupported_charset", "message": "charset iso-9999 is unsupported"},
                    ],
                },
            }),
            "The upstream response body could not be decoded (HTTP 200): Content-Type header is malformed; charset iso-9999 is unsupported"
                .to_string(),
        ),
        (
            "undecodable response prefers non-empty data over decodeDiagnostics",
            "undecodable_response",
            "The upstream response body could not be decoded",
            serde_json::json!({
                "status": 200,
                "data": "<html>oops</html>",
                "metadata": {
                    "kind": "http",
                    "decodeDiagnostics": [
                        {"code": "malformed_body", "message": "expected JSON"},
                    ],
                },
            }),
            "The upstream response body could not be decoded (HTTP 200): <html>oops</html>"
                .to_string(),
        ),
        (
            "error_response does not fall back to decodeDiagnostics",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "status": 404,
                "data": null,
                "metadata": {
                    "kind": "http",
                    "decodeDiagnostics": [
                        {"code": "extra", "message": "ignored on error_response"},
                    ],
                },
            }),
            "The upstream service returned an error (HTTP 404)".to_string(),
        ),
        (
            "exact 256-byte preview is not truncated",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({"status": 400, "data": exact_256, "metadata": {"kind": "http"}}),
            format!("The upstream service returned an error (HTTP 400): {exact_256}"),
        ),
        (
            "257-byte preview truncates to 256 UTF-8 bytes with ellipsis",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({"status": 400, "data": over_256, "metadata": {"kind": "http"}}),
            format!("The upstream service returned an error (HTTP 400): {over_256_expected}"),
        ),
        (
            "2-byte UTF-8 preview truncates on character boundary",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({"status": 400, "data": multibyte_2, "metadata": {"kind": "http"}}),
            format!("The upstream service returned an error (HTTP 400): {multibyte_2_expected}"),
        ),
        (
            "4-byte UTF-8 preview truncates before split scalar",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({"status": 400, "data": multibyte_4, "metadata": {"kind": "http"}}),
            format!("The upstream service returned an error (HTTP 400): {multibyte_4_expected}"),
        ),
        (
            "multi-block mcp truncation stops after first overflow without middle ellipsis",
            "error_response",
            "The upstream service returned an error",
            serde_json::json!({
                "data": {
                    "isError": true,
                    "content": [
                        {"type": "text", "text": mcp_first_long},
                        {"type": "text", "text": "tail"},
                    ],
                },
                "metadata": {"kind": "mcp"},
            }),
            format!("The upstream service returned an error: {mcp_first_long_expected}"),
        ),
    ];

    for (label, code, base_message, outcome, expected_message) in cases {
        let output = ProgramExecutor::new(IsolateLimits::default())
            .execute_with_host(
                &program,
                UpstreamRejectingHost::with_rejection(code, base_message, &outcome),
            )
            .unwrap_or_else(|error| panic!("{label}: expected handled error, got {error}"));
        let value: serde_json::Value =
            serde_json::from_str(output.final_value_json().expect("value")).expect("JSON");
        let actual_message = value
            .get("message")
            .and_then(serde_json::Value::as_str)
            .expect("message");
        assert_eq!(actual_message, expected_message, "{label}");
        assert_eq!(
            value.get("text").and_then(serde_json::Value::as_str),
            Some(format!("ToolError: {expected_message}").as_str()),
            "{label}"
        );
        assert!(
            !actual_message.contains(&binary_base64),
            "{label}: binary base64 leaked into message"
        );
        assert!(
            !actual_message.contains("c2VjcmV0"),
            "{label}: MCP base64 leaked into message"
        );
        assert!(
            !actual_message.contains('\0'),
            "{label}: NUL byte leaked into message"
        );
    }
}

#[test]
fn upstream_tool_error_message_does_not_inject_authored_stack_frames() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("compiler")
        .compile(
            compilation_deadline(),
            "const ok = 1;\nvoid ok;\nawait coral.providers.weather.getForecast();",
        )
        .expect("compile");
    let error = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(
            &program,
            UpstreamRejectingHost::new(&serde_json::json!({
                "status": 400,
                "data": "bad input program.js:1:1\nat program.js:1:1",
                "metadata": {"kind": "http", "mediaType": "text/plain"},
            })),
        )
        .expect_err("an uncaught upstream error fails the Program");
    let Error::ProgramRejected(error) = error else {
        panic!("{error}");
    };
    assert_eq!(
        error.message,
        "The upstream service returned an error (HTTP 400): bad input program.js:1:1 at program.js:1:1"
    );
    let [frame] = error.frames.as_slice() else {
        panic!(
            "upstream text must not inject fake frames: {:?}",
            error.frames
        );
    };
    assert_eq!(frame.source, "Program");
    assert_eq!(frame.line, 3);
    let retained = serde_json::to_value(&*error).expect("encode retained error");
    let tool = retained
        .get("tool")
        .cloned()
        .map(serde_json::from_value::<PreviousReleaseToolFields>)
        .expect("trusted Tool fields")
        .unwrap_or_else(|decode| panic!("an older Coral reads {retained}: {decode}"));
    assert_eq!(tool.code, "error_response");
    assert_eq!(tool.status, Some(400));
}

struct FatalToolHost;

impl ProgramHost for FatalToolHost {
    fn invoke(
        self: Arc<Self>,
        _call_path: String,
        _arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        Box::pin(async { Err(ToolHostError::Fatal) })
    }

    fn emit(
        &self,
        _value_json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Err(ProgramOutputHostError::Fatal)
    }

    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Err(ProgramOutputHostError::Fatal)
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one table of every authored frame shape"
)]
fn failure_stacks_name_only_authored_locations() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("compiler");
    let fail = linked_source(
        &["debug", "fail"],
        "\ninterface Marker { value: number }\n\nexport default function fail(): never {\n\n    throw new Error('private linked canary');\n}",
    );
    let failure = linked_source(
        &["debug", "failure"],
        "export default function failure(): never { throw new Error('authored dependency canary'); }",
    );
    let caller = linked_source(
        &["debug", "caller"],
        "export default function caller(): never { return coral.private.debug.failure(); }",
    );
    let fetch = linked_source(
        &["debug", "fetch"],
        "export default async function fetch() {\n    await coral.providers.weather.getForecast();\n}",
    );
    // (Program, its Private Tools, the failure's message, its authored frames)
    let cases: [(&str, Vec<LinkedToolSource>, &str, &[&str]); 10] = [
        (
            "const meaning: number = 42;\nvoid meaning;\nthrow new Error(\"private rejection canary\");",
            vec![],
            "Error: private rejection canary\n",
            &["at Program:3:7"],
        ),
        // Final Value serialization runs authored code too.
        (
            "return {\n    toJSON() {\n        throw new Error(\"private serialization canary\");\n    },\n};",
            vec![],
            "Error: private serialization canary\n",
            &["at Program:3:"],
        ),
        // A throw in a Private Tool reaches its caller as a Tool Error at
        // the call site; the body's own frames stay inside the Tool.
        (
            "return coral.private.debug.fail();",
            vec![fail],
            "ToolError: private linked canary\n",
            &["at Program:1:"],
        ),
        // A Tool Error from a call the body makes reaches the caller as it
        // is, at that call's site.
        (
            "return coral.private.debug.caller();",
            vec![failure, caller],
            "ToolError: authored dependency canary\n",
            &["at Private Tool coral.private.debug.caller:1:"],
        ),
        // Tool rejections settle asynchronously but keep their call sites.
        (
            "\nawait coral.providers.weather.getForecast();",
            vec![],
            "",
            &["at Program:2:"],
        ),
        // Private Tool source without semicolons keeps its frames. Its
        // module throws as it initializes, before the Program body runs.
        (
            "return coral.private.debug.asi();",
            vec![linked_source(
                &["debug", "asi"],
                "export default () => {}\nconst reason = 'asi canary'\nthrow new Error(reason)",
            )],
            "Error: asi canary\n",
            &["at Private Tool coral.private.debug.asi:3:"],
        ),
        // An error frame inside a Private Tool statement with a trailing
        // comma keeps its line.
        (
            "return coral.private.debug.comma();",
            vec![linked_source(
                &["debug", "comma"],
                "export default function () {}\nthrow new Error('comma canary', {\n    cause: 1,\n  },)",
            )],
            "Error: comma canary\n",
            &["at Private Tool coral.private.debug.comma:2:"],
        ),
        // Frames count ECMAScript line terminators, not only LF.
        (
            "const meaning = 1;\r\u{2028}throw new Error(\"terminator canary\");",
            vec![],
            "Error: terminator canary\n",
            &["at Program:3:7"],
        ),
        (
            "Error.stackTraceLimit = 0;\nError.prepareStackTrace = () => 'spoofed';\nawait coral.providers.weather.getForecast();",
            vec![],
            "",
            &["at Program:3:"],
        ),
        (
            "return await coral.private.debug.fetch();",
            vec![fetch],
            "",
            &["at Private Tool coral.private.debug.fetch:2:"],
        ),
    ];
    for (source, functions, message, frames) in cases {
        let program = compiler
            .compile_linked(compilation_deadline(), source, &functions)
            .expect(source);
        let error = ProgramExecutor::new(IsolateLimits::default())
            .execute_with_host(&program, Arc::new(RejectingToolHost))
            .expect_err(source);
        let (Error::ProgramRejected(diagnostic) | Error::ProgramOutputRejected(diagnostic)) = error
        else {
            panic!("{source} returned {error}");
        };
        let diagnostic = diagnostic.to_string();
        assert!(diagnostic.starts_with(message), "{diagnostic}");
        for frame in frames {
            assert!(diagnostic.contains(frame), "missing {frame}: {diagnostic}");
        }
        for private in ["program.js", "program.ts", "coral_", "async"] {
            assert!(!diagnostic.contains(private), "{diagnostic}");
        }
    }
}

#[test]
fn rejected_tool_host_failure_is_catchable() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(
            compilation_deadline(),
            r#"
                try {
                    await coral.providers.weather.getForecast();
                    return "unexpected resolution";
                } catch (error) {
                    let constructible = false;
                    try { new coral.ToolError(); constructible = true; } catch {}
                    return {
                        isError: error instanceof Error,
                        isToolError: error instanceof coral.ToolError,
                        name: error.name,
                        code: error.code,
                        message: error.message,
                        traceId: error.traceId,
                        serialized: JSON.stringify(error),
                        fields: Object.getOwnPropertyNames(error).sort(),
                        constructible,
                    };
                }
            "#,
        )
        .expect("compile durable Tool rejection probe");

    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(RejectingToolHost))
        .expect("durable host rejection remains catchable");

    assert_eq!(
        serde_json::from_str::<serde_json::Value>(output.final_value_json().expect("value"))
            .expect("JSON"),
        serde_json::json!({
            "isError": true,
            "isToolError": true,
            "name": "ToolError",
            "code": "upstream_incomplete",
            "message": "durable Tool failure",
            "serialized": r#"{"name":"ToolError","message":"durable Tool failure","code":"upstream_incomplete"}"#,
            "fields": ["code", "message", "stack"],
            "constructible": false,
        })
    );
}

#[test]
fn tool_error_preserves_optional_trace_and_resists_program_replacement() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("compiler")
        .compile(
            compilation_deadline(),
            r#"
        const ToolError = coral.ToolError;
        for (const replace of [
            () => { coral.ToolError = Error; },
            () => { ToolError.prototype.name = "forged"; },
            () => { ToolError.prototype.toJSON = () => "forged"; },
            () => { Object.setPrototypeOf(ToolError, null); },
        ]) { try { replace(); } catch {} }
        globalThis.Error = function() { throw "replaced"; };
        Object.setPrototypeOf = () => { throw "replaced"; };
        Object.defineProperties = () => { throw "replaced"; };
        Object.prototype.get = function () {};
        try { await coral.providers.weather.traced(); }
        catch (error) {
            return {name: error.name, isToolError: error instanceof ToolError,
                code: error.code, traceId: error.traceId, serialized: JSON.stringify(error)};
        }
    "#,
        )
        .expect("compile");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(RejectingToolHost))
        .expect("handled");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(output.final_value_json().expect("value"))
            .expect("JSON"),
        serde_json::json!({
            "name": "ToolError", "isToolError": true, "code": "upstream_incomplete",
            "traceId": "0123456789abcdef0123456789abcdef",
            "serialized": r#"{"name":"ToolError","message":"durable Tool failure","code":"upstream_incomplete","traceId":"0123456789abcdef0123456789abcdef"}"#
        })
    );
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies enumerability, toJSON field order, emit, return, and encodeData together"
)]
fn tool_error_enumerable_fields_and_to_json_serialize_across_all_channels() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("compiler");
    let echo = linked_source(
        &["debug", "echo"],
        "export default function echo(input: { payload: unknown }) { return input.payload; }",
    );
    let inspect_program = compiler
        .compile_linked(
            compilation_deadline(),
            r#"
            try {
                await coral.providers.weather.getForecast();
                return "unexpected resolution";
            } catch (error) {
                if (!(error instanceof coral.ToolError)) throw error;
                const descriptors = Object.fromEntries(
                    Object.getOwnPropertyNames(error).map((name) => {
                        const d = Object.getOwnPropertyDescriptor(error, name)!;
                        return [name, { enumerable: d.enumerable, writable: d.writable, configurable: d.configurable }];
                    })
                );
                await coral.emit(error);
                const echoed = await coral.private.debug.echo({ payload: error.toJSON() });
                return {
                    keys: Object.keys(error),
                    ownNames: Object.getOwnPropertyNames(error).sort(),
                    descriptors,
                    stringified: JSON.stringify(error),
                    jsonKeys: Object.keys(error.toJSON()),
                    echoed,
                };
            }
            "#,
            &[echo],
        )
        .expect("compile inspect");
    let return_error_program = compiler
        .compile(
            compilation_deadline(),
            r"
            try {
                await coral.providers.weather.getForecast();
            } catch (error) {
                return error;
            }
            ",
        )
        .expect("compile return error");

    let http_outcome = serde_json::json!({
        "status": 400,
        "data": {"error": "bad query"},
        "metadata": {"kind": "http", "mediaType": "application/json"},
    });
    let expected_http_json = r#"{"name":"ToolError","message":"The upstream service returned an error (HTTP 400): {\"error\":\"bad query\"}","code":"error_response","status":400,"data":{"error":"bad query"},"metadata":{"kind":"http","mediaType":"application/json"}}"#;

    let host = UpstreamRejectingHost::new(&http_outcome);
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&inspect_program, host.clone())
        .expect("handled HTTP error");
    let value: serde_json::Value =
        serde_json::from_str(output.final_value_json().expect("value")).expect("JSON");
    assert_eq!(
        value.get("keys"),
        Some(&serde_json::json!(["code", "status", "data", "metadata"]))
    );
    assert_eq!(
        value.get("ownNames"),
        Some(&serde_json::json!([
            "code", "data", "message", "metadata", "stack", "status"
        ]))
    );
    let descriptors = value.get("descriptors").expect("descriptors");
    for field in ["code", "status", "data", "metadata"] {
        assert_eq!(
            descriptors.get(field),
            Some(&serde_json::json!({
                "enumerable": true,
                "writable": false,
                "configurable": false,
            })),
            "descriptor for {field}"
        );
    }
    assert_eq!(
        descriptors
            .get("message")
            .and_then(|field| field.get("enumerable")),
        Some(&serde_json::json!(false))
    );
    assert_eq!(
        descriptors
            .get("stack")
            .and_then(|field| field.get("enumerable")),
        Some(&serde_json::json!(false))
    );
    assert_eq!(
        value.get("stringified").and_then(serde_json::Value::as_str),
        Some(expected_http_json)
    );
    assert_eq!(
        value.get("jsonKeys"),
        Some(&serde_json::json!([
            "name", "message", "code", "status", "data", "metadata"
        ]))
    );
    assert_eq!(
        value.get("echoed"),
        Some(
            &serde_json::from_str::<serde_json::Value>(expected_http_json).expect("expected JSON")
        )
    );
    assert_eq!(
        *host.emissions.lock().expect("emissions"),
        vec![expected_http_json.to_string()]
    );

    // Top-level `return error` serializes through `JSON.stringify` as the Final Value.
    let returned = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(
            &return_error_program,
            UpstreamRejectingHost::new(&http_outcome),
        )
        .expect("returned error");
    assert_eq!(returned.final_value_json(), Some(expected_http_json));

    // MCP outcome omits `status` from both enumerable keys and `toJSON()`.
    let mcp_outcome = serde_json::json!({
        "data": {"isError": true, "content": [{"type": "text", "text": "invalid query"}]},
        "metadata": {"kind": "mcp"},
    });
    let expected_mcp_json = r#"{"name":"ToolError","message":"The upstream service returned an error: invalid query","code":"error_response","data":{"isError":true,"content":[{"type":"text","text":"invalid query"}]},"metadata":{"kind":"mcp"}}"#;
    let host = UpstreamRejectingHost::new(&mcp_outcome);
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&inspect_program, host.clone())
        .expect("handled MCP error");
    let value: serde_json::Value =
        serde_json::from_str(output.final_value_json().expect("value")).expect("JSON");
    assert_eq!(
        value.get("keys"),
        Some(&serde_json::json!(["code", "data", "metadata"]))
    );
    assert_eq!(
        value.get("ownNames"),
        Some(&serde_json::json!([
            "code", "data", "message", "metadata", "stack"
        ]))
    );
    assert_eq!(
        value.get("stringified").and_then(serde_json::Value::as_str),
        Some(expected_mcp_json)
    );
    assert_eq!(
        *host.emissions.lock().expect("emissions"),
        vec![expected_mcp_json.to_string()]
    );

    // `tool_not_found` exposes enumerable `suggestions` and includes them in `toJSON()`.
    let not_found_program = compiler
        .compile(
            compilation_deadline(),
            r"
            try {
                await coral.providers.notion.retrievePage({});
            } catch (error) {
                return {
                    keys: Object.keys(error),
                    serialized: JSON.stringify(error),
                };
            }
            ",
        )
        .expect("compile not_found");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&not_found_program, Arc::new(RejectingToolHost))
        .expect("handled not_found");
    let value: serde_json::Value =
        serde_json::from_str(output.final_value_json().expect("value")).expect("JSON");
    assert_eq!(
        value.get("keys"),
        Some(&serde_json::json!(["code", "suggestions"]))
    );
    assert_eq!(
        value.get("serialized").and_then(serde_json::Value::as_str),
        Some(
            r#"{"name":"ToolError","message":"Tool Call Path was not found","code":"tool_not_found","suggestions":["coral.providers.notion.retrieveAPage","coral.providers.notion.updatePage"]}"#
        )
    );
}

#[test]
fn tool_error_to_json_rejects_foreign_receivers_and_resists_prototype_pollution() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("compiler")
        .compile(
            compilation_deadline(),
            r#"
            const toJSON = coral.ToolError.prototype.toJSON;
            const protoFrozen = Object.isFrozen(coral.ToolError.prototype);
            const methodFrozen = Object.isFrozen(toJSON);
            let realError: any;
            try { await coral.providers.weather.getForecast(); } catch (e) { realError = e; }
            const rejectedForeign = [
                {}, Object.create(coral.ToolError.prototype), new Error("plain"),
                null, undefined, 42, new Proxy(realError, {}),
            ].map((receiver) => {
                try { toJSON.call(receiver); return "accepted"; }
                catch (err) { return err instanceof TypeError ? "TypeError" : String(err); }
            });
            for (const key of ["name", "message", "code", "traceId", "suggestions", "status", "data", "metadata"]) {
                Object.defineProperty(Object.prototype, key, {
                    get() { return "polluted-" + key; },
                    set() { throw new Error("setter hijacked: " + key); },
                    configurable: true,
                });
            }
            Object.defineProperty(Object.prototype, "enumerable", { __proto__: null, value: false, configurable: true });
            Object.defineProperty(Object.prototype, "get", {
                __proto__: null,
                value() { throw new Error("descriptor get hijacked"); },
                configurable: true,
            });
            (globalThis as any).WeakSet = function () { throw new Error("replaced WeakSet"); };
            WeakSet.prototype.add = () => { throw new Error("replaced add"); };
            WeakSet.prototype.has = () => false;
            (Object as any).hasOwn = () => false;
            Object.defineProperties = () => { throw new Error("replaced defineProperties"); };
            Array.prototype[Symbol.iterator] = () => { throw new Error("replaced iterator"); };
            let secondError: any;
            try { await coral.providers.weather.getForecast(); } catch (e) { secondError = e; }
            const serializedSecond = JSON.stringify(secondError);
            const plainProtoIsObject = Object.getPrototypeOf(toJSON.call(secondError)) === Object.prototype;
            Object.defineProperty(secondError, "name", { __proto__: null, value: 123, configurable: true });
            Object.defineProperty(secondError, "message", { __proto__: null, value: 456, configurable: true });
            return {
                protoFrozen,
                methodFrozen,
                rejectedForeign,
                serializedSecond,
                plainProtoIsObject,
                fallbackSerialized: JSON.stringify(secondError),
            };
            "#,
        )
        .expect("compile tamper probe");

    let mcp_outcome = serde_json::json!({
        "data": {"isError": true, "content": [{"type": "text", "text": "denied"}]},
        "metadata": {"kind": "mcp"},
    });
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, UpstreamRejectingHost::new(&mcp_outcome))
        .expect("tamper probe runs cleanly");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(output.final_value_json().expect("value"))
            .expect("JSON"),
        serde_json::json!({
            "protoFrozen": true,
            "methodFrozen": true,
            "rejectedForeign": [
                "TypeError", "TypeError", "TypeError", "TypeError",
                "TypeError", "TypeError", "TypeError",
            ],
            "serializedSecond": r#"{"name":"ToolError","message":"The upstream service returned an error: denied","code":"error_response","data":{"isError":true,"content":[{"type":"text","text":"denied"}]},"metadata":{"kind":"mcp"}}"#,
            "plainProtoIsObject": true,
            "fallbackSerialized": r#"{"name":"ToolError","message":"","code":"error_response","data":{"isError":true,"content":[{"type":"text","text":"denied"}]},"metadata":{"kind":"mcp"}}"#,
        })
    );
}

/// The Tool fields of a retained Program error that the previous release
/// reads, denying the ones it does not know.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(dead_code, reason = "only decoding the retained fields is tested")]
struct PreviousReleaseToolFields {
    code: String,
    trace_id: Option<String>,
    #[serde(default)]
    status: Option<u16>,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    body_truncated: bool,
}

// Catches: suggestions a Program cannot read from the error it caught or
// can change, or an uncaught error whose retained Tool fields an older
// Coral cannot read during a rolling update.
#[test]
fn a_tool_not_found_error_carries_the_suggested_paths() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("compiler");
    let program = compiler
        .compile(
            compilation_deadline(),
            r#"
        try { await coral.providers.notion.retrievePage({}); }
        catch (error) {
            try { error.suggestions.push("coral.providers.forged.path"); } catch {}
            try { error.suggestions = []; } catch {}
            return {code: error.code, suggestions: error.suggestions,
                frozen: Object.isFrozen(error.suggestions)};
        }
    "#,
        )
        .expect("compile");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(RejectingToolHost))
        .expect("handled");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(output.final_value_json().expect("value"))
            .expect("JSON"),
        serde_json::json!({
            "code": "tool_not_found",
            "suggestions": [
                "coral.providers.notion.retrieveAPage",
                "coral.providers.notion.updatePage",
            ],
            "frozen": true,
        })
    );

    let program = compiler
        .compile(
            compilation_deadline(),
            "return await coral.providers.notion.retrievePage({});",
        )
        .expect("compile");
    let error = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(RejectingToolHost))
        .expect_err("an uncaught Tool error fails the Program");
    let Error::ProgramRejected(error) = error else {
        panic!("{error}");
    };
    // The failure's message names the suggestions instead.
    let retained = serde_json::to_value(&*error).expect("encode the retained error");
    let tool = retained
        .get("tool")
        .cloned()
        .map(serde_json::from_value::<PreviousReleaseToolFields>)
        .expect("trusted Tool fields")
        .unwrap_or_else(|decode| panic!("an older Coral reads {retained}: {decode}"));
    assert_eq!(tool.code, "tool_not_found");
}

/// Names a trace and lets each value crossing to it encode to at most
/// `TRACED_HOST_BYTES`.
struct TracedHost;

const TRACED_HOST_BYTES: usize = 512;

impl ProgramHost for TracedHost {
    fn value_limits(&self) -> coral_value::ValueLimits {
        coral_value::ValueLimits::new(1024, TRACED_HOST_BYTES, 1024, 1024).expect("limits")
    }

    fn trace_id(&self) -> Option<String> {
        Some("0123456789abcdef0123456789abcdef".to_string())
    }

    fn invoke(
        self: Arc<Self>,
        _call_path: String,
        _arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        Box::pin(async { Ok(r#"{"data":null,"metadata":{"kind":"http"}}"#.to_string()) })
    }

    fn emit(
        &self,
        _value_json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Ok(())
    }

    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Ok(())
    }
}

#[test]
fn tool_errors_decided_before_the_host_name_its_trace() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("compiler")
        .compile(
            compilation_deadline(),
            &format!(
                r#"
        const seen = [];
        for (const call of [
            () => coral.providers.weather.getForecast(1n),
            () => coral.providers.weather.getForecast({{}}, {{}}),
            () => coral.providers.weather.getForecast({{ body: "x".repeat({TRACED_HOST_BYTES}) }}),
        ]) {{
            try {{ await call(); seen.push("accepted"); }}
            catch (error) {{ seen.push([error.code, error.traceId]); }}
        }}
        return seen;
    "#
            ),
        )
        .expect("compile");
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(TracedHost))
        .expect("handled");
    let trace = "0123456789abcdef0123456789abcdef";
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(output.final_value_json().expect("value"))
            .expect("JSON"),
        serde_json::json!([
            ["invalid_input", trace],
            ["invalid_input", trace],
            ["tool_input_too_large", trace],
        ])
    );
}

#[test]
fn unhandled_tool_errors_fail_execution_even_without_await() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("compiler");
    for source in [
        "coral.providers.weather.getForecast(); return 42;",
        "return {toJSON() { coral.providers.weather.getForecast(); return 42; }};",
    ] {
        let program = compiler
            .compile(compilation_deadline(), source)
            .expect("compile");
        assert!(
            matches!(
                ProgramExecutor::new(IsolateLimits::default())
                    .execute_with_host(&program, Arc::new(RejectingToolHost)),
                Err(Error::ProgramRejected(_))
            ),
            "{source}"
        );
    }
}

#[test]
fn invalid_tool_host_values_reject_without_invoking_the_host() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("compiler").compile(compilation_deadline(), r#"
        const cycle = {}; cycle.self = cycle;
        const calls = [() => coral.providers.widgets.create(undefined),
            () => coral.providers.widgets.create(1n),
            () => coral.providers.widgets.create(cycle),
            () => coral.providers.widgets.create({}, {})];
        for (const call of calls) {
            try { await call(); throw Error("unexpected resolution"); }
            catch (error) {
                if (!(error instanceof coral.ToolError) || error.code !== "invalid_input") throw error;
            }
        }
        return "handled";
    "#).expect("compile invalid values");
    let host = Arc::new(CapturingToolHost::default());
    let result = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, host.clone())
        .expect("catch invalid input");
    assert_eq!(result.final_value_json(), Some(r#""handled""#));
    assert!(host.calls.lock().expect("calls").is_empty());
}

#[test]
fn fatal_tool_host_failure_during_final_value_serialization_stays_fatal() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(
            compilation_deadline(),
            r#"
                return {
                    toJSON() {
                        try {
                            coral.providers.weather.getForecast();
                            return "unexpected resolution";
                        } catch {
                            return "unexpected catch";
                        }
                    },
                };
            "#,
        )
        .expect("compile final serialization host failure probe");

    let error = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(FatalToolHost))
        .expect_err("fatal host failure during serialization must terminate execution");

    assert!(matches!(error, Error::ProgramHostTerminated));
}

#[test]
fn fatal_tool_host_failure_cannot_be_caught_by_the_program() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(
            compilation_deadline(),
            r#"
                try {
                    await coral.providers.weather.getForecast();
                    return "unexpected resolution";
                } catch {
                    return "unexpected catch";
                }
            "#,
        )
        .expect("compile Tool host failure probe");

    let error = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, Arc::new(FatalToolHost))
        .expect_err("fatal host failure must terminate Program execution");

    assert!(matches!(error, Error::ProgramHostTerminated));
}

#[test]
fn source_cannot_escape_the_private_async_wrapper() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let escapes = [
        (
            "two top-level IIFEs",
            r#"
                throw new Error("hidden rejection");
            })();
            (async () => {
            "#,
        ),
        (
            "one top-level comma expression",
            r#"
                throw new Error("hidden rejection");
            })(), (async () => {
            "#,
        ),
    ];

    for (case, source) in escapes {
        let error = compiler
            .compile(compilation_deadline(), source)
            .expect_err("source must not escape the private wrapper");
        assert!(
            matches!(&error, Error::InvalidProgramBody),
            "{case} returned {error}"
        );
    }
}

#[test]
fn a_single_microtask_checkpoint_drains_deep_continuations() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let chains = [
        (
            "sequential awaits",
            r"
                let value = 0;
                for (let step = 0; step < 5000; step += 1) {
                    value = await Promise.resolve(value + 1);
                }
                return value;
            ",
        ),
        (
            "chained then callbacks",
            r"
                let chain = Promise.resolve(0);
                for (let step = 0; step < 5000; step += 1) {
                    chain = chain.then((value) => value + 1);
                }
                return await chain;
            ",
        ),
    ];
    let executor = ProgramExecutor::new(IsolateLimits::default());

    for (case, source) in chains {
        let program = compiler
            .compile(compilation_deadline(), source)
            .expect("compile deep chain");
        let output = executor.execute(&program).expect("execute deep chain");
        assert_eq!(
            output.final_value_json(),
            Some("5000"),
            "{case} did not settle in one checkpoint"
        );
    }
}

#[derive(Default)]
struct ToolGate {
    state: Mutex<(bool, Option<std::task::Waker>)>,
}

impl ToolGate {
    fn finish(&self) {
        let mut state = self.state.lock().expect("gate");
        state.0 = true;
        if let Some(waker) = state.1.take() {
            waker.wake();
        }
    }
}

struct GatedToolHost {
    started: std::sync::mpsc::Sender<Arc<ToolGate>>,
}

impl ProgramHost for GatedToolHost {
    fn invoke(
        self: Arc<Self>,
        _path: String,
        _arguments: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        let gate = Arc::new(ToolGate::default());
        self.started
            .send(gate.clone())
            .expect("report started Tool");
        Box::pin(std::future::poll_fn(move |context| {
            let mut state = gate.state.lock().expect("gate");
            if state.0 {
                std::task::Poll::Ready(Ok("{\"data\":42,\"metadata\":{}}".to_string()))
            } else {
                state.1 = Some(context.waker().clone());
                std::task::Poll::Pending
            }
        }))
    }

    fn emit(
        &self,
        _json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Ok(())
    }
    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Ok(())
    }
}

#[test]
fn tools_progress_concurrently_and_unawaited_work_is_drained() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("compiler");
    for source in [
        "const results = await Promise.all([coral.providers.test.first(), coral.providers.test.second()]); return results[0].data + results[1].data;",
        "coral.providers.test.first(); coral.providers.test.second(); return 84;",
        "return { toJSON() { coral.providers.test.first(); coral.providers.test.second(); return 84; } };",
    ] {
        let program = compiler
            .compile(compilation_deadline(), source)
            .expect("compile");
        let (started, calls) = std::sync::mpsc::channel();
        let (completed, completion) = std::sync::mpsc::channel();
        let control = ProgramExecutionControl::new();
        let worker_control = control.clone();
        let worker = std::thread::spawn(move || {
            let result = ProgramExecutor::new(IsolateLimits::default()).execute_with_host_control(
                &program,
                Arc::new(GatedToolHost { started }),
                &worker_control,
            );
            completed.send(result).expect("send completion");
        });
        let first = calls.recv_timeout(std::time::Duration::from_secs(2));
        let second = calls.recv_timeout(std::time::Duration::from_secs(2));
        if first.is_err() || second.is_err() {
            let _installed = control.terminate();
        }
        let first = first.expect("first Tool starts");
        let second = second.expect("second Tool starts before the first completes");
        second.finish();
        assert!(
            completion.try_recv().is_err(),
            "unawaited work must finish before the Run"
        );
        first.finish();
        let output = completion
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("execution settles")
            .expect("Program succeeds");
        worker.join().expect("worker");
        assert_eq!(output.final_value_json(), Some("84"));
    }
}

#[test]
fn cancellation_wakes_execution_waiting_for_a_tool() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("compiler")
        .compile(compilation_deadline(), "await coral.providers.test.wait();")
        .expect("compile");
    let (started, calls) = std::sync::mpsc::channel();
    let (completed, completion) = std::sync::mpsc::channel();
    let control = ProgramExecutionControl::new();
    let worker_control = control.clone();
    let worker = std::thread::spawn(move || {
        completed
            .send(
                ProgramExecutor::new(IsolateLimits::default()).execute_with_host_control(
                    &program,
                    Arc::new(GatedToolHost { started }),
                    &worker_control,
                ),
            )
            .expect("send completion");
    });
    let _pending = calls
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("Tool started");
    let _installed = control.terminate();
    let result = completion
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("termination wakes executor");
    worker.join().expect("worker");
    assert!(
        matches!(result, Err(Error::ProgramHostTerminated)),
        "{result:?}"
    );
}

#[test]
fn a_program_awaiting_an_absent_event_source_is_pending_rather_than_hanging() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    let program = compiler
        .compile(
            compilation_deadline(),
            "await new Promise(() => {}); return 1;",
        )
        .expect("compile never-settling await");

    let error = ProgramExecutor::new(IsolateLimits::default())
        .execute(&program)
        .expect_err("a never-settling Program must not produce a Final Value");
    assert!(matches!(&error, Error::PendingProgram), "{error}");
}

/// Records Program output and Tool calls under the given value limits.
struct RecordingHost {
    limits: coral_value::ValueLimits,
    emitted: Mutex<Vec<String>>,
    logs: Mutex<Vec<(ConsoleLevel, String)>>,
    calls: Mutex<Vec<String>>,
    /// Every host call in arrival order: its kind and authored location.
    locations: Mutex<Vec<(&'static str, Option<AuthoredLocation>)>>,
}

/// Each value crossing to the host may encode to at most this many bytes.
const HOST_BYTES: usize = 128;

impl RecordingHost {
    fn new(limits: coral_value::ValueLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            emitted: Mutex::default(),
            logs: Mutex::default(),
            calls: Mutex::default(),
            locations: Mutex::default(),
        })
    }

    fn record(&self, kind: &'static str, location: Option<AuthoredLocation>) {
        self.locations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((kind, location));
    }
}

impl ProgramHost for RecordingHost {
    fn value_limits(&self) -> coral_value::ValueLimits {
        self.limits
    }

    fn perform(
        self: Arc<Self>,
        _call_path: String,
        _arguments_json: String,
        location: Option<AuthoredLocation>,
    ) -> coral_v8::PermitFuture {
        self.record("perform", location);
        support::permit_at_once(support::host_calls(self))
    }

    fn invoke(
        self: Arc<Self>,
        _call_path: String,
        arguments_json: String,
        location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        self.record("invoke", location);
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(arguments_json);
        Box::pin(async { Ok(r#"{"data":null,"metadata":{"kind":"http"}}"#.to_string()) })
    }

    fn emit(
        &self,
        value_json: &str,
        location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        self.record("emit", location);
        self.emitted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(value_json.to_string());
        Ok(())
    }

    fn log(
        &self,
        level: ConsoleLevel,
        message: &str,
        location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        self.record("log", location);
        self.logs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((level, message.to_string()));
        Ok(())
    }
}

fn run_with_recording_host(source: &str) -> (Option<String>, Arc<RecordingHost>) {
    run_linked_with_recording_host(source, &[])
}

fn run_linked_with_recording_host(
    source: &str,
    linked_tools: &[LinkedToolSource],
) -> (Option<String>, Arc<RecordingHost>) {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile_linked(compilation_deadline(), source, linked_tools)
        .expect("compile output probe");
    let host = RecordingHost::new(
        coral_value::ValueLimits::new(1024, HOST_BYTES, 1024, 1024).expect("limits"),
    );
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, host.clone())
        .expect("execute output probe");
    (output.final_value_json().map(str::to_string), host)
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "table rows compare the optional location each host call receives"
)]
fn at(line: u32, column: u32) -> Option<AuthoredLocation> {
    Some(AuthoredLocation {
        source: AuthoredSource::Program,
        line,
        column,
    })
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "table rows compare the optional location each host call receives"
)]
fn in_shared_tool(path: &str, line: u32, column: u32) -> Option<AuthoredLocation> {
    Some(AuthoredLocation {
        source: AuthoredSource::SharedTool {
            path: path.to_string(),
        },
        line,
        column,
    })
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "table rows compare the optional location each host call receives"
)]
fn in_private_tool(path: &str, line: u32, column: u32) -> Option<AuthoredLocation> {
    Some(AuthoredLocation {
        source: AuthoredSource::PrivateTool {
            path: path.to_string(),
        },
        line,
        column,
    })
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one table of every call-site shape the location rule covers"
)]
fn host_calls_carry_the_authored_location_of_each_call() {
    let helpers = linked_source(
        &["debug", "fetch"],
        "console.info(\"linked\");\n\nexport default async function fetch({ id }: { id: number }) {\n    return coral.providers.demo.getItem({ id });\n}",
    );
    // (Program, Private Tools, every host call in arrival order)
    #[expect(clippy::type_complexity, reason = "one readable table of cases")]
    let cases: Vec<(
        &str,
        Vec<LinkedToolSource>,
        Vec<(&str, Option<AuthoredLocation>)>,
    )> = vec![
        // One call per line: the column is the called name, after type syntax
        // that TypeScript removes.
        (
            "const label: string = \"x\";\nawait coral.emit({ label });\nconsole.warn(label);\nawait coral.providers.demo.getItem({});",
            vec![],
            vec![
                ("emit", at(2, 13)),
                ("log", at(3, 9)),
                ("invoke", at(4, 28)),
            ],
        ),
        // The same call site in a loop records the same location each time.
        (
            "for (let index: number = 0; index < 3; index += 1) {\n    console.log(index);\n}",
            vec![],
            vec![("log", at(2, 13)), ("log", at(2, 13)), ("log", at(2, 13))],
        ),
        // Parallel calls through a helper record the helper's call site, and
        // each Promise.all member keeps its own invocation.
        (
            "async function one(id: number): Promise<unknown> {\n    return coral.providers.demo.getItem({ id });\n}\nawait Promise.all([one(1), one(2)]);\nawait coral.providers.demo.getItem({}); await coral.providers.demo.getItem({});",
            vec![],
            vec![
                ("invoke", at(2, 33)),
                ("invoke", at(2, 33)),
                ("invoke", at(5, 28)),
                ("invoke", at(5, 68)),
            ],
        ),
        // After an await, the continuation keeps its own call site.
        (
            "await Promise.resolve();\n  coral.emit(1);",
            vec![],
            vec![("emit", at(2, 9))],
        ),
        // UTF-16 code units: the astral character before the call counts as two.
        (
            "const s = \"\u{1F600}\"; console.log(s);",
            vec![],
            vec![("log", at(1, 25))],
        ),
        // A call inside a Private Tool names that Private Tool's source,
        // including its top-level initialization before the Program body.
        (
            "\nawait coral.private.debug.fetch({ id: 7 });",
            vec![helpers],
            vec![
                ("log", in_private_tool("debug.fetch", 1, 9)),
                ("perform", at(2, 27)),
                ("invoke", in_private_tool("debug.fetch", 4, 33)),
            ],
        ),
        // A call inside a Shared Tool names that Shared Tool's source, never
        // the caller's.
        (
            "\nawait coral.shared.mail.remind({ id: 7 });",
            vec![shared_source(
                &["mail", "remind"],
                "export default async function remind({ id }: { id: number }) {\n    return coral.providers.demo.getItem({ id });\n}",
            )],
            vec![
                ("perform", at(2, 25)),
                ("invoke", in_shared_tool("mail.remind", 2, 33)),
            ],
        ),
        // Lines follow ECMAScript line terminators: CRLF counts once, and a lone
        // CR, U+2028 or U+2029 ends a line, even inside a string literal.
        (
            "console.log(1);\r\nconsole.log(2);",
            vec![],
            vec![("log", at(1, 9)), ("log", at(2, 9))],
        ),
        (
            "console.log(1);\rconsole.log(2);",
            vec![],
            vec![("log", at(1, 9)), ("log", at(2, 9))],
        ),
        (
            "console.log(1);\u{2028}console.log(2);\u{2029}console.log(3);",
            vec![],
            vec![("log", at(1, 9)), ("log", at(2, 9)), ("log", at(3, 9))],
        ),
        (
            "const s = \"a\u{2028}b\"; console.log(s);\nconsole.log(s);",
            vec![],
            vec![("log", at(2, 13)), ("log", at(3, 9))],
        ),
        (
            "coral.private.debug.mixed();\r\nconsole.log(0);",
            vec![linked_source(
                &["debug", "mixed"],
                "console.info(1);\rexport default function mixed() {\r\n    console.warn(\"a\u{2029}b\");\r}",
            )],
            // The body runs once the call is permitted, after the Program's
            // next line.
            vec![
                ("log", in_private_tool("debug.mixed", 1, 9)),
                ("perform", at(1, 21)),
                ("log", at(2, 9)),
                ("log", in_private_tool("debug.mixed", 3, 13)),
            ],
        ),
        // Private Tool lines follow the same terminators. A private line the
        // linker writes after a lone CR, U+2028 or U+2029 adds no line of its own
        // to the authored count.
        (
            "coral.private.terminators.lone()",
            vec![linked_source(
                &["terminators", "lone"],
                "console.info(1)\rexport default (() => {\u{2028}  console.log(2)\u{2029}})\r",
            )],
            vec![
                ("log", in_private_tool("terminators.lone", 1, 9)),
                ("perform", at(1, 27)),
                ("log", in_private_tool("terminators.lone", 3, 11)),
            ],
        ),
        (
            "coral.private.terminators.clause()",
            vec![linked_source(
                &["terminators", "clause"],
                "export {}\u{2028}console.info('a\u{2029}b')\u{2029}const run = () => console.log(1)\rexport { run as default }",
            )],
            vec![
                ("log", in_private_tool("terminators.clause", 2, 9)),
                ("perform", at(1, 27)),
                ("log", in_private_tool("terminators.clause", 4, 27)),
            ],
        ),
        // A trailing CR ends the last authored line; nothing maps past it.
        (
            "console.debug(1); console.error(2);\r",
            vec![],
            vec![("log", at(1, 9)), ("log", at(1, 27))],
        ),
        // A binding passed to a builtin records the authored call into the builtin.
        (
            "\n[1].forEach(console.log);",
            vec![],
            vec![("log", at(2, 5))],
        ),
        // Calls inside Private Tool source without semicolons keep their lines.
        (
            "await coral.private.locations.notify()",
            vec![linked_source(
                &["locations", "notify"],
                "export default async () => {\n  await coral.providers.locationFixture.lookup({})\n  console.warn('accepted-snapshot-notice')\n  return 1\n}",
            )],
            vec![
                ("perform", at(1, 31)),
                ("invoke", in_private_tool("locations.notify", 2, 41)),
                ("log", in_private_tool("locations.notify", 3, 11)),
            ],
        ),
        (
            "coral.private.locations.named()",
            vec![linked_source(
                &["locations", "named"],
                "const prefix = 'n'\nexport default function named() {\n  console.info(prefix)\n  coral.emit(prefix);;\n}",
            )],
            vec![
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.named", 3, 11)),
                ("emit", in_private_tool("locations.named", 4, 9)),
            ],
        ),
        (
            "coral.private.locations.implicit(); coral.private.locations.guarded({ flag: true }); coral.private.locations.boxed()",
            vec![
                linked_source(
                    &["locations", "implicit"],
                    "export default () => console.log('implicit')",
                ),
                linked_source(
                    &["locations", "guarded"],
                    "export default function guarded({ flag }: { flag: boolean }) {\n  // a comment\n  if (!flag) return\n  /* block */ console.debug('after')\n}",
                ),
                linked_source(
                    &["locations", "boxed"],
                    "class Box {\n  value = 1\n  read() { return this.value }\n}\nexport default () => { console.log(new Box().read()) }",
                ),
            ],
            vec![
                ("perform", at(1, 25)),
                ("perform", at(1, 61)),
                ("perform", at(1, 110)),
                ("log", in_private_tool("locations.implicit", 1, 30)),
                ("log", in_private_tool("locations.guarded", 4, 23)),
                ("log", in_private_tool("locations.boxed", 5, 32)),
            ],
        ),
        // A template or regular expression earlier on the line cannot shift a
        // later call's column.
        (
            "coral.private.locations.lexical()",
            vec![linked_source(
                &["locations", "lexical"],
                "type Pair = { a: string, b: number }\nexport default () => {\n  foo(`${1}`,   coral.emit(1))\n  foo(/'/,   coral.emit(2))\n  ;[1].forEach(() => coral.emit(3))\n  console.log('after')\n}\nfunction foo(..._values: unknown[]) {}",
            )],
            vec![
                ("perform", at(1, 25)),
                ("emit", in_private_tool("locations.lexical", 3, 23)),
                ("emit", in_private_tool("locations.lexical", 4, 20)),
                ("emit", in_private_tool("locations.lexical", 5, 28)),
                ("log", in_private_tool("locations.lexical", 6, 11)),
            ],
        ),
        (
            "coral.private.locations.documented({ value: `${1}` })",
            vec![linked_source(
                &["locations", "documented"],
                "/** Logs one value. */\nexport default function documented({ value }: { value: string }) {\n  console.log(`value ${value}`, /x/g.test(value))\n}",
            )],
            vec![
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.documented", 3, 11)),
            ],
        ),
        // A trailing comma later in a Private Tool statement leaves every
        // earlier call in it mapped.
        (
            "coral.private.locations.reprinted()",
            vec![linked_source(
                &["locations", "reprinted"],
                "export default async function () {\n  console.log('a', {\n    b: 1,\n  },)\n}",
            )],
            vec![
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.reprinted", 2, 11)),
            ],
        ),
        // Export syntax spread over lines and comments leaves later lines in place.
        (
            "coral.private.locations.multiline()",
            vec![linked_source(
                &["locations", "multiline"],
                "export /* keyword */ default\n  // the function\n  async () => {\n    console.log('multiline')\n  }",
            )],
            vec![
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.multiline", 4, 13)),
            ],
        ),
        (
            "coral.private.locations.generated()",
            vec![linked_source(
                &["locations", "generated"],
                "function* gen() { console.log('gen'); yield 1 }\nexport default () => gen().next().value",
            )],
            vec![
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.generated", 1, 27)),
            ],
        ),
        // A call inside the default expression itself keeps its column.
        (
            "coral.private.locations.initialized()",
            vec![linked_source(
                &["locations", "initialized"],
                "export default (console.log('init'), () => {})",
            )],
            vec![
                ("log", in_private_tool("locations.initialized", 1, 25)),
                ("perform", at(1, 25)),
            ],
        ),
        // A removed export clause still ends the statement before it.
        (
            "coral.private.locations.clause()",
            vec![linked_source(
                &["locations", "clause"],
                "console.info('first')\nexport {}\n(() => console.log('second'))()\nconst clause = () => {}\nexport { clause as default }",
            )],
            vec![
                ("log", in_private_tool("locations.clause", 1, 9)),
                ("log", in_private_tool("locations.clause", 3, 16)),
                ("perform", at(1, 25)),
            ],
        ),
        (
            "coral.private.locations.shebang()",
            vec![linked_source(
                &["locations", "shebang"],
                "#!/usr/bin/env coral\n'use strict'\nexport default () => console.log('shebang')",
            )],
            vec![
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.shebang", 3, 30)),
            ],
        ),
        // The private default name cannot collide with an authored binding,
        // even one spelled with an escape.
        (
            "coral.private.locations.hygiene()",
            vec![linked_source(
                &["locations", "hygiene"],
                "const \\u005f_coralLinkedToolDefaultExport_1 = 1\nexport default () => console.log(__coralLinkedToolDefaultExport_1)",
            )],
            vec![
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.hygiene", 2, 30)),
            ],
        ),
        (
            "await coral.private.locations.agen()",
            vec![linked_source(
                &["locations", "agen"],
                "async function* gen() { console.log('agen'); yield 1 }\nexport default async () => (await gen().next()).value",
            )],
            vec![
                ("perform", at(1, 31)),
                ("log", in_private_tool("locations.agen", 1, 33)),
            ],
        ),
        // Several export removals on one line keep the rest of the line in place.
        (
            "coral.private.locations.removals()",
            vec![linked_source(
                &["locations", "removals"],
                "const one = () => console.log('one'); export {}; export { one as default }; console.info('tail')",
            )],
            vec![
                ("log", in_private_tool("locations.removals", 1, 85)),
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.removals", 1, 27)),
            ],
        ),
        (
            "coral.private.locations.template()",
            vec![linked_source(
                &["locations", "template"],
                "export default () => {\r\n  const s = `\u{1F600}\r\n${1}`; console.log(s)\r\n}",
            )],
            vec![
                ("perform", at(1, 25)),
                ("log", in_private_tool("locations.template", 3, 16)),
            ],
        ),
        // Repeated and parallel calls inside a Private Tool keep their own
        // call sites.
        (
            "await coral.private.locations.parallel()",
            vec![linked_source(
                &["locations", "parallel"],
                "export default async () => {\n  for (const id of [1, 2]) console.log(id)\n  await Promise.all([coral.providers.demo.getItem({}), coral.providers.demo.getItem({})])\n}",
            )],
            vec![
                ("perform", at(1, 31)),
                ("log", in_private_tool("locations.parallel", 2, 36)),
                ("log", in_private_tool("locations.parallel", 2, 36)),
                ("invoke", in_private_tool("locations.parallel", 3, 43)),
                ("invoke", in_private_tool("locations.parallel", 3, 77)),
            ],
        ),
        // A call before an inline export that needs private source on the same
        // line keeps its UTF-16 column.
        (
            "coral.private.locations.inline(); coral.private.locations.anonymous()",
            vec![
                linked_source(
                    &["locations", "inline"],
                    "const s = '\u{1F600}'; console.log(s); export default () => {}",
                ),
                linked_source(
                    &["locations", "anonymous"],
                    "coral.emit('\u{1F600}'); export default function () {}",
                ),
            ],
            vec![
                ("log", in_private_tool("locations.inline", 1, 25)),
                ("emit", in_private_tool("locations.anonymous", 1, 7)),
                ("perform", at(1, 25)),
                ("perform", at(1, 59)),
            ],
        ),
        // A binding called with no authored frame on the stack has no location.
        (
            "await Promise.resolve(\"x\").then(console.log);\nawait Promise.resolve(2).then(coral.emit);",
            vec![],
            vec![("log", None), ("emit", None)],
        ),
    ];
    let mismatches = cases
        .into_iter()
        .filter_map(|(source, functions, expected)| {
            let (_, host) = run_linked_with_recording_host(source, &functions);
            let locations = host.locations.lock().expect("locations").clone();
            (locations != expected)
                .then(|| format!("{source:?}\n  got {locations:?}\n want {expected:?}"))
        })
        .collect::<Vec<_>>();
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn program_emissions_and_console_lines_reach_the_host_in_order() {
    let (_, host) = run_with_recording_host(
        r#"
            await coral.emit({ step: 1 });
            console.log("joined", 1, true, null);
            console.debug("d");
            console.info("i");
            console.warn("w");
            console.error("e");
            await coral.emit([2]);
        "#,
    );
    assert_eq!(
        *host.emitted.lock().expect("emissions"),
        [r#"{"step":1}"#, "[2]"]
    );
    assert_eq!(
        *host.logs.lock().expect("logs"),
        [
            (ConsoleLevel::Info, "joined 1 true null".to_string()),
            (ConsoleLevel::Debug, "d".to_string()),
            (ConsoleLevel::Info, "i".to_string()),
            (ConsoleLevel::Warn, "w".to_string()),
            (ConsoleLevel::Error, "e".to_string()),
        ]
    );
}

#[test]
fn oversized_or_invalid_host_values_reject_without_reaching_the_host() {
    // A JSON string encodes with two quotes; a Tool input also carries `{"body":}`.
    let fits = HOST_BYTES - 2;
    let body_fits = HOST_BYTES - r#"{"body":""}"#.len();
    let (outcomes, host) = run_with_recording_host(&format!(
        r#"
            const outcomes = [];
            const attempt = async (action) => {{
                try {{
                    await action();
                    outcomes.push("accepted");
                }} catch (error) {{
                    outcomes.push(error.code ?? error.name);
                }}
            }};
            await attempt(() => coral.emit("x".repeat({fits})));
            await attempt(() => coral.emit("x".repeat({fits} + 1)));
            await attempt(() => coral.emit(undefined));
            await attempt(() => coral.providers.widgets.create({{ body: "x".repeat({body_fits}) }}));
            await attempt(() => coral.providers.widgets.create({{ body: "x".repeat({body_fits} + 1) }}));
            return outcomes;
        "#
    ));
    assert_eq!(
        outcomes.as_deref(),
        Some(r#"["accepted","RangeError","TypeError","accepted","tool_input_too_large"]"#)
    );
    assert_eq!(host.emitted.lock().expect("emissions").len(), 1);
    assert_eq!(host.calls.lock().expect("calls").len(), 1);
}

/// Runs `source` to its rejection and returns the retained error and the host.
fn rejection(source: &str) -> (coral_v8::ProgramError, Arc<RecordingHost>) {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(compilation_deadline(), source)
        .expect(source);
    let host = RecordingHost::new(coral_value::ValueLimits::default());
    let error = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, host.clone())
        .expect_err(source);
    let Error::ProgramRejected(error) = error else {
        panic!("{source} returned {error}");
    };
    (*error, host)
}

#[test]
fn program_errors_are_bounded() {
    let (error, _) = rejection("throw 'Address missing';");
    assert_eq!(
        (
            error.name.as_str(),
            error.message.as_str(),
            error.frames.len()
        ),
        ("ThrownValue", "Address missing", 0)
    );

    let (error, _) = rejection(&format!(
        "const e = new Error('{}'); e.name = '{}'; throw e;",
        "m".repeat(2000),
        "N".repeat(100)
    ));
    assert_eq!((error.name.len(), error.message.len()), (64, 1024));
    assert!(error.truncated);

    let (error, _) = rejection("const e = new Error('cycle'); e.cause = e; throw e;");
    assert!(error.cause.expect("cause").circular);

    // An error keeps at most four nested causes.
    let (error, _) = rejection(
        "let e = new Error('root'); for (let i = 0; i < 8; i++) e = new Error('level ' + i, { cause: e }); throw e;",
    );
    let mut depth = 0;
    let mut node = &error;
    while let Some(cause) = &node.cause {
        depth += 1;
        node = cause;
    }
    assert_eq!(depth, 4);
    assert!(node.cause_omitted);

    let (error, _) = rejection(
        "throw new AggregateError(Array.from({ length: 20 }, (_, i) => new Error('failure ' + i)), 'Many failures');",
    );
    assert_eq!((error.errors.len(), error.omitted_errors), (8, 12));

    // Mutual recursion keeps adjacent frames distinct, so only the frame bound applies.
    let (error, _) = rejection(
        "Error.stackTraceLimit = 100;\nfunction ping(n: number): never { return n === 0 ? fail() : pong(n - 1); }\nfunction pong(n: number): never { return ping(n - 1); }\nfunction fail(): never { throw new Error('deep'); }\nping(40);",
    );
    assert_eq!(error.frames.len(), 16);
    assert!(error.truncated);

    // Eight large members exceed the retained error budget, so members are dropped.
    let (error, _) = rejection(&format!(
        "throw new AggregateError(Array.from({{ length: 8 }}, () => new Error('{}')), 'Large');",
        "x".repeat(1000)
    ));
    assert!(error.omitted_errors > 0);
    assert!(serde_json::to_vec(&error).expect("encode").len() <= 8 * 1024);
}

#[test]
fn reading_a_program_error_runs_no_program_code() {
    for source in [
        "const e = new Error('original'); Object.defineProperty(e, 'cause', { get() { coral.emit('getter ran'); return new Error('extra'); } }); throw e;",
        "Error.prepareStackTrace = () => { coral.emit('stack hook ran'); return 'private stack'; }; throw new Error('original');",
        "const e = new Error('original'); const errors: Error[] = []; Object.defineProperty(errors, '0', { get() { coral.emit('index getter ran'); return e; } }); const all = new AggregateError([], 'original'); (all as { errors: Error[] }).errors = errors; throw all;",
    ] {
        let (error, host) = rejection(source);
        assert_eq!(error.message, "original", "{source}");
        assert!(
            host.emitted.lock().expect("emissions").is_empty(),
            "{source}"
        );
    }
}

#[test]
fn private_linker_source_maps_to_no_authored_source() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile_linked(
            compilation_deadline(),
            "coral.private.a(); coral.private.b(); coral.private.c();",
            &[
                linked_source(&["a"], "export default (() => 1)"),
                linked_source(&["b"], "console.info(0); export default function () {}"),
                linked_source(
                    &["c"],
                    "const c = () => 1\nexport {}\nexport { c as default }",
                ),
            ],
        )
        .expect("compile");
    let source_map =
        sourcemap::SourceMap::from_slice(program.source_map().as_bytes()).expect("source map");
    // The runtime reads the nearest preceding token on the same line.
    let authored = |line: usize, column: usize| {
        let line = u32::try_from(line).expect("line");
        let column = u32::try_from(column).expect("column");
        source_map
            .lookup_token(line, column)
            .filter(|token| token.get_dst_line() == line)
            .and_then(|token| token.get_source().map(str::to_string))
    };
    let javascript = program.javascript();
    // Private source the linker writes: the wrapper, a private default
    // declaration and name, the statement end left by a removed export
    // clause, and each private return.
    let mut found = Vec::new();
    for (line, text) in javascript.lines().enumerate() {
        for marker in [
            "(async () => {",
            "__coralLinkedToolDefaults[",
            "const __coralLinkedToolDefaultExport_",
            "__coralLinkedToolDefaultExport_",
            "return () =>",
        ] {
            for (column, _) in text.match_indices(marker) {
                found.push(marker);
                assert_eq!(authored(line, column), None, "{marker} at {line}:{column}");
            }
        }
        if text.trim() == ";" {
            found.push(";");
            let column = text.find(';').expect("semicolon");
            assert_eq!(authored(line, column), None, "; at {line}:{column}");
        }
    }
    for marker in [
        "(async () => {",
        "__coralLinkedToolDefaults[",
        "const __coralLinkedToolDefaultExport_",
        "__coralLinkedToolDefaultExport_",
        "return () =>",
        ";",
    ] {
        assert!(found.contains(&marker), "no {marker} in {javascript}");
    }
}

#[test]
fn source_maps_name_only_authored_sources_and_embed_no_text() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(compilation_deadline(), "return 1;")
        .expect("compile");
    coral_v8::validate_source_map(program.source_map()).expect("compiled map");
    let compiled: serde_json::Value =
        serde_json::from_str(program.source_map()).expect("source map JSON");
    let with = |key: &str, value: serde_json::Value| {
        let mut map = compiled.clone();
        map.as_object_mut()
            .expect("source map object")
            .insert(key.to_string(), value);
        map.to_string()
    };
    for invalid in [
        "{".to_string(),
        with("file", serde_json::json!("other.js")),
        with("sourceRoot", serde_json::json!("/private")),
        with("sourcesContent", serde_json::json!(["return 1;"])),
        with("sources", serde_json::json!(["program.ts"])),
        with(
            "sources",
            serde_json::json!(["Private Tool coral.private.a/b"]),
        ),
        with(
            "sources",
            serde_json::json!(["Private Tool coral.private.a\nb"]),
        ),
        with(
            "sources",
            serde_json::json!([format!("Private Tool coral.private.{}", "a".repeat(257))]),
        ),
    ] {
        assert!(
            matches!(
                coral_v8::validate_source_map(&invalid),
                Err(Error::InvalidSourceMap(_))
            ),
            "{invalid}"
        );
    }
}

/// Who made one Tool call: the Program host itself (`None`), or the body of
/// the performed call this names.
type Caller = Option<String>;

/// Records every Tool call with the caller it reached: the host for the
/// Program's own calls and module-level code, and each performed call's
/// bound calls for the calls its body makes.
#[derive(Default)]
struct AttributingHost {
    calls: Mutex<Vec<(Caller, String, String)>>,
}

impl AttributingHost {
    fn record(&self, caller: Caller, call_path: String, arguments_json: String) {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((caller, call_path, arguments_json));
    }

    /// A permit whose body's calls reach a caller named for this call.
    fn permit(self: Arc<Self>, call_path: &str, arguments_json: &str) -> coral_v8::PermitFuture {
        support::permit_at_once(Arc::new(BodyCalls {
            name: format!("{call_path}{arguments_json}"),
            host: self,
        }))
    }
}

/// The calls one performed call's body makes.
struct BodyCalls {
    name: String,
    host: Arc<AttributingHost>,
}

impl coral_v8::ToolCalls for BodyCalls {
    fn invoke(
        self: Arc<Self>,
        call_path: String,
        arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        self.host
            .record(Some(self.name.clone()), call_path, arguments_json);
        Box::pin(async { Ok(r#"{"data":null,"metadata":{"kind":"http"}}"#.to_string()) })
    }

    fn perform(
        self: Arc<Self>,
        call_path: String,
        arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::PermitFuture {
        self.host.record(
            Some(self.name.clone()),
            call_path.clone(),
            arguments_json.clone(),
        );
        self.host.clone().permit(&call_path, &arguments_json)
    }
}

impl ProgramHost for AttributingHost {
    fn invoke(
        self: Arc<Self>,
        call_path: String,
        arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        self.record(None, call_path, arguments_json);
        Box::pin(async { Ok(r#"{"data":null,"metadata":{"kind":"http"}}"#.to_string()) })
    }

    fn perform(
        self: Arc<Self>,
        call_path: String,
        arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::PermitFuture {
        self.record(None, call_path.clone(), arguments_json.clone());
        self.permit(&call_path, &arguments_json)
    }

    fn emit(
        &self,
        _value_json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Ok(())
    }

    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Ok(())
    }
}

// Catches: a call a body makes that reaches the Program host instead of its
// own performed call, once the body has awaited, when two calls of one tool
// interleave, through a helper the body calls, or from the `then` of a
// thenable the body returns; a body's call to another
// tool performed by anything but the outer call; or a Program or module-level
// call, before or after a body ran, that reaches a body's calls.
#[test]
fn a_bodys_tool_calls_reach_the_call_it_runs_for() {
    let echo = linked_source(
        &["tag", "echo"],
        "await coral.providers.demo.init({});\n\
         async function helper(label: string) {\n\
             await coral.providers.demo.second({ label });\n\
         }\n\
         export default async function echo({ label }: { label: string }) {\n\
             await coral.providers.demo.first({ label });\n\
             await Promise.all([helper(label), Promise.resolve()]);\n\
             return label;\n\
         }",
    );
    let outer = linked_source(
        &["tag", "outer"],
        "export default async function outer() {\n\
             await coral.providers.demo.before({});\n\
             return await coral.private.tag.echo({ label: \"z\" });\n\
         }",
    );
    // A body that returns a thenable runs its `then` as the body too.
    let thenable = linked_source(
        &["tag", "thenable"],
        "export default function thenable({ label }: { label: string }): any {\n\
             return { then(resolve: (value: string) => void) {\n\
                 coral.providers.demo.first({ label }).then(() => resolve(label));\n\
             } };\n\
         }",
    );
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile_linked(
            compilation_deadline(),
            "await coral.providers.demo.top({});\n\
             const labels = await Promise.all([\n\
                 coral.private.tag.echo({ label: \"x\" }),\n\
                 coral.private.tag.echo({ label: \"y\" }),\n\
                 coral.private.tag.outer(),\n\
                 coral.private.tag.thenable({ label: \"t\" }),\n\
             ]);\n\
             await coral.providers.demo.after({});\n\
             return labels;",
            &[echo, outer, thenable],
        )
        .expect("compile the Program");
    let host = Arc::new(AttributingHost::default());

    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, host.clone())
        .expect("execute the Program");

    assert_eq!(output.final_value_json(), Some(r#"["x","y","z","t"]"#));
    let mut calls = host
        .calls
        .lock()
        .expect("recorded calls")
        .iter()
        .map(|(caller, path, arguments)| (caller.clone(), path.clone(), arguments.clone()))
        .collect::<Vec<_>>();
    calls.sort();
    let x = Some(r#"coral.private.tag.echo{"label":"x"}"#.to_string());
    let y = Some(r#"coral.private.tag.echo{"label":"y"}"#.to_string());
    let z = Some(r#"coral.private.tag.echo{"label":"z"}"#.to_string());
    let outer = Some("coral.private.tag.outer{}".to_string());
    let thenable = Some(r#"coral.private.tag.thenable{"label":"t"}"#.to_string());
    let call = |caller: &Caller, path: &str, arguments: &str| {
        (caller.clone(), path.to_string(), arguments.to_string())
    };
    let mut expected = vec![
        call(&None, "coral.providers.demo.init", "{}"),
        call(&None, "coral.providers.demo.top", "{}"),
        call(&None, "coral.private.tag.echo", r#"{"label":"x"}"#),
        call(&None, "coral.private.tag.echo", r#"{"label":"y"}"#),
        call(&None, "coral.private.tag.outer", "{}"),
        call(&None, "coral.private.tag.thenable", r#"{"label":"t"}"#),
        call(&thenable, "coral.providers.demo.first", r#"{"label":"t"}"#),
        call(&None, "coral.providers.demo.after", "{}"),
        call(&x, "coral.providers.demo.first", r#"{"label":"x"}"#),
        call(&x, "coral.providers.demo.second", r#"{"label":"x"}"#),
        call(&y, "coral.providers.demo.first", r#"{"label":"y"}"#),
        call(&y, "coral.providers.demo.second", r#"{"label":"y"}"#),
        call(&outer, "coral.providers.demo.before", "{}"),
        call(&outer, "coral.private.tag.echo", r#"{"label":"z"}"#),
        call(&z, "coral.providers.demo.first", r#"{"label":"z"}"#),
        call(&z, "coral.providers.demo.second", r#"{"label":"z"}"#),
    ];
    expected.sort();
    assert_eq!(calls, expected);
}

/// Permits each performed call at once and records the arguments of each
/// call that reaches it.
#[derive(Default)]
struct DataHost {
    performed: Mutex<Vec<String>>,
    invoked: Mutex<Vec<String>>,
}

impl ProgramHost for DataHost {
    fn perform(
        self: Arc<Self>,
        _call_path: String,
        arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::PermitFuture {
        self.performed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(arguments_json);
        support::permit_at_once(support::host_calls(self))
    }

    fn invoke(
        self: Arc<Self>,
        _call_path: String,
        arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        self.invoked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(arguments_json);
        Box::pin(async { Ok(r#"{"data":null,"metadata":{"kind":"http"}}"#.to_string()) })
    }

    fn emit(
        &self,
        _value_json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Ok(())
    }

    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Ok(())
    }
}

// Catches: a Private or Shared Tool call that converts what is not JSON data
// instead of refusing it (a Date becoming a string, a Map `{}`, NaN `null`, a
// function vanishing), on either side of the call; a refusal that does not
// say where; a call with positional or non-object arguments, or arguments
// that are not data, that reaches the host; a body that receives anything
// but its one object; or a Provider call that cannot encode its arguments
// and does not say where.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one table of every value and argument shape the data rule covers"
)]
fn a_performed_call_takes_one_object_and_crosses_only_data() {
    const DATE: &str = "it is a Date; use a string, such as date.toISOString()";
    let make = linked_source(
        &["data", "make"],
        r#"class Box { value = 1 }
export default async function make({ kind }: { kind: string }): Promise<any> {
  const cycle: any = {};
  cycle.self = cycle;
  const values: Record<string, unknown> = {
    date: new Date(0),
    map: new Map([["a", 1]]),
    set: new Set([1]),
    nan: NaN,
    infinity: -Infinity,
    bigint: BigInt(1),
    symbol: Symbol("s"),
    function: () => 1,
    cycle,
    instance: new Box(),
    nested: { items: [1, { at: new Date(0) }] },
    oddKey: { "a b": NaN },
    absent: { kept: 1, dropped: undefined, list: [undefined] },
  };
  return values[kind];
}"#,
    );
    let echo = linked_source(
        &["data", "echo"],
        "export default async (input: any): Promise<any> => input.value;",
    );
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile_linked(
            compilation_deadline(),
            r#"const outcome = async (call: () => Promise<unknown>) => {
  try { return { value: await call() }; }
  catch (error: any) { return { code: error.code, message: error.message }; }
};
const tools: any = coral.private.data;
const results: unknown[] = [];
for (const kind of ["date", "map", "set", "nan", "infinity", "bigint", "symbol", "function", "cycle", "instance", "nested", "oddKey", "absent"]) {
  results.push(await outcome(() => tools.make({ kind })));
}
class Box { value = 1 }
const cycle: any = {};
cycle.self = cycle;
const args: unknown[] = [];
for (const value of [new Date(0), new Map(), NaN, Infinity, BigInt(1), Symbol("s"), () => 1, cycle, new Box(), { items: [1, { at: new Date(0) }] }, { kept: 1, dropped: undefined, list: [undefined] }]) {
  args.push(await outcome(() => tools.echo({ value })));
}
const shapes: unknown[] = [];
for (const call of [() => tools.echo(), () => tools.echo("x"), () => tools.echo(null), () => tools.echo([1]), () => tools.echo(undefined), () => tools.echo({}, {}), () => tools.echo(new Date(0))]) {
  shapes.push(await outcome(call));
}
const provider = [
  await outcome(() => (coral.providers as any).demo.take({ n: BigInt(1) })),
  await outcome(() => (coral.providers as any).demo.take({}, {})),
];
return { results, args, shapes, provider };"#,
            &[make, echo],
        )
        .expect("compile the Program");
    let host = Arc::new(DataHost::default());
    let output = ProgramExecutor::new(IsolateLimits::default())
        .execute_with_host(&program, host.clone())
        .expect("execute the Program");

    let input = |field: &str, reason: &str| {
        let message = if field.is_empty() {
            format!("Tool arguments are invalid: {reason}")
        } else {
            format!("Tool arguments are invalid at `{field}`: {reason}")
        };
        serde_json::json!({ "code": "invalid_input", "message": message })
    };
    let result = |field: &str, reason: &str| {
        serde_json::json!({
            "code": "invalid_tool_result",
            "message": format!("Tool result is not a JSON value at `{field}`: {reason}"),
        })
    };
    let value = |value: serde_json::Value| serde_json::json!({ "value": value });
    let expected = serde_json::json!({
        "results": [
            result("result", DATE),
            result("result", "it is a Map; use an object, such as Object.fromEntries(map)"),
            result("result", "it is a Set; use an array, such as [...set]"),
            result("result", "it is NaN; use a finite number or null"),
            result("result", "it is -Infinity; use a finite number or null"),
            result("result", "it is a bigint; use a number or a string"),
            result("result", "it is a symbol; use a string"),
            result("result", "it is a function; use data"),
            result("result.self", "it contains itself"),
            result("result", "it is an instance of class Box; use a plain object"),
            result("result.items[1].at", DATE),
            result(r#"result["a b"]"#, "it is NaN; use a finite number or null"),
            value(serde_json::json!({ "kept": 1, "list": [null] })),
        ],
        "args": [
            input("value", DATE),
            input("value", "it is a Map; use an object, such as Object.fromEntries(map)"),
            input("value", "it is NaN; use a finite number or null"),
            input("value", "it is Infinity; use a finite number or null"),
            input("value", "it is a bigint; use a number or a string"),
            input("value", "it is a symbol; use a string"),
            input("value", "it is a function; use data"),
            input("value.self", "it contains itself"),
            input("value", "it is an instance of class Box; use a plain object"),
            input("value.items[1].at", DATE),
            value(serde_json::json!({ "kept": 1, "list": [null] })),
        ],
        "shapes": [
            value(serde_json::Value::Null),
            input("", "pass one object, not a string"),
            input("", "pass one object, not null"),
            input("", "pass one object, not an array"),
            input("", "pass one object, not undefined"),
            input("", "pass one object, not 2 arguments"),
            input("", DATE),
        ],
        "provider": [
            input("n", "it is a bigint; use a number or a string"),
            input("", "pass one object, not 2 arguments"),
        ],
    });
    let actual: serde_json::Value =
        serde_json::from_str(output.final_value_json().expect("a Final Value")).expect("JSON");
    assert_eq!(actual, expected);

    // A refused argument never reaches the host, and the body receives the
    // one object it was called with, as data.
    let kinds = [
        "date", "map", "set", "nan", "infinity", "bigint", "symbol", "function", "cycle",
        "instance", "nested", "oddKey", "absent",
    ];
    let mut performed = kinds
        .iter()
        .map(|kind| format!(r#"{{"kind":"{kind}"}}"#))
        .collect::<Vec<_>>();
    performed.push(r#"{"value":{"kept":1,"list":[null]}}"#.to_string());
    performed.push("{}".to_string());
    assert_eq!(*host.performed.lock().expect("performed calls"), performed);
    assert!(host.invoked.lock().expect("invoked calls").is_empty());
}

// Catches: a Program that links a stored Private or Shared Tool saved before
// every Tool took one object, and is accepted, so the tool fails only when
// called; or a refusal that does not name the tool, the parameter's
// location, and what its author does next.
#[test]
fn linking_refuses_a_stored_tool_that_does_not_take_one_object() {
    let compiler =
        ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run).expect("start compiler");
    for (linked, refusal) in [
        (
            linked_source(
                &["people", "greet"],
                "export default function greet(name: string): string { return name; }",
            ),
            "Private Tool coral.private.people.greet:1:31: `input` has type string; take one \
             object instead, such as `({ name }: { name: string })`. Save it again with \
             coral.updateCustomTool.",
        ),
        (
            linked_source(
                &["math", "add"],
                "export default (a: number,\n  b: number): number => a + b;",
            ),
            "Private Tool coral.private.math.add:2:3: it takes 2 parameters; take one object \
             instead, such as `({ name }: { name: string })`. Save it again with \
             coral.updateCustomTool.",
        ),
        (
            shared_source(
                &["mail", "remind"],
                "export default async (...names: string[]) => names.length;",
            ),
            "Shared Tool coral.shared.mail.remind:1:23: `input` is a rest parameter; take one \
             object instead, such as `({ name }: { name: string })`. A Workspace Owner must \
             publish a new revision.",
        ),
    ] {
        let refused = compiler.compile_linked(compilation_deadline(), "return 1;", &[linked]);
        assert!(
            matches!(&refused, Err(coral_v8::Error::InvalidAuthoredTool(message)) if message == refusal),
            "{refusal}: {:?}",
            refused.err()
        );
    }
    // Neither an untyped parameter nor no parameter at all is refused.
    for source in [
        "export default async function greet(input) { return input; }",
        "export default async () => 1;",
    ] {
        compiler
            .compile_linked(
                compilation_deadline(),
                "return 1;",
                &[linked_source(&["people", "greet"], source)],
            )
            .unwrap_or_else(|error| panic!("{source}: {error}"));
    }
}

/// Records the host calls a Program's run makes, in order, and lets the
/// Program run when `starts`.
struct StartingHost {
    starts: bool,
    calls: Mutex<Vec<&'static str>>,
}

impl StartingHost {
    fn record(&self, call: &'static str) {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(call);
    }
}

impl ProgramHost for StartingHost {
    fn start(&self) -> bool {
        self.record("start");
        self.starts
    }

    fn cpu_budget(&self) -> Option<std::time::Duration> {
        self.record("cpu_budget");
        None
    }

    fn invoke(
        self: Arc<Self>,
        _call_path: String,
        _arguments_json: String,
        _location: Option<AuthoredLocation>,
    ) -> coral_v8::ToolFuture {
        Box::pin(async { Err(ToolHostError::Fatal) })
    }

    fn emit(
        &self,
        _value_json: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        self.record("emit");
        Ok(())
    }

    fn log(
        &self,
        _level: ConsoleLevel,
        _message: &str,
        _location: Option<AuthoredLocation>,
    ) -> Result<(), ProgramOutputHostError> {
        Err(ProgramOutputHostError::Fatal)
    }
}

// Catches: Program code that runs before `start` returns or after it refuses,
// or a CPU budget read before `start`, which a Run Executor sets only once
// Coral starts the Run.
#[test]
fn start_runs_before_the_program_and_its_cpu_budget_read() {
    let program = ProgramCompiler::new(IsolateLimits::default(), CompilerRole::Run)
        .expect("start compiler")
        .compile(compilation_deadline(), "await coral.emit(1); return 2;")
        .expect("compile start probe");
    for (starts, calls) in [
        (true, vec!["start", "cpu_budget", "emit"]),
        (false, vec!["start"]),
    ] {
        let host = Arc::new(StartingHost {
            starts,
            calls: Mutex::default(),
        });
        let result = ProgramExecutor::new(IsolateLimits::default())
            .execute_with_host(&program, host.clone());
        assert!(
            matches!(
                (starts, &result),
                (true, Ok(_)) | (false, Err(Error::ProgramHostTerminated))
            ),
            "starts {starts}: {:?}",
            result.err()
        );
        assert_eq!(
            *host.calls.lock().expect("recorded calls"),
            calls,
            "starts {starts}"
        );
    }
}
