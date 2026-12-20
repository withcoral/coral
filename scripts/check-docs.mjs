#!/usr/bin/env node
// Automated documentation checks for apps/docs (perfect-docs):
//   1. Examples:    type-checks TS blocks with Coral's vendored TypeScript 6.0.3
//                   compiler + host declarations, parses JSON blocks, and validates
//                   TOML config blocks (including embedded CORAL_CONFIG in Compose
//                   YAML) against Coral's config.toml schema.
//   2. Coverage:    compares Reference entries BOTH ways against Rust/TS source
//                   (MCP tools, Program runtime & Built-in tools, table-scoped
//                   config.toml keys, coral-web env vars, CLI subcommands/flags,
//                   coral.* metrics, and Enterprise Features).
//   3. Cross-links: checks that every inline-code export mention (including
//                   coral.* metrics) in Learn, Quick starts, and Guides links to
//                   its Reference page, and every Reference entry links to Learn.
//   4. Links:       verifies every internal link, anchor, nav page, and redirect
//                   destination resolves, and rejects anchor aliases inside <Tab>.
//   5. Redirects:   verifies apps/docs/urls.txt is up to date and any removed
//                   page/anchor from a prior baseline has a redirect or alias.

import { execFileSync } from 'node:child_process';
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';
import vm from 'node:vm';

const NON_CODE_LANGUAGES = new Set([
  'bash',
  'caddyfile',
  'dotenv',
  'hcl',
  'mermaid',
  'shell',
  'shellscript',
  'text',
]);

// Unreleased, internal, or cloud-only surfaces intentionally excluded from public docs.
const EXCLUDED_BUILTIN_TOOLS = new Set(['agent', 'cancelAgent']);
const EXCLUDED_CONFIG_TABLES = new Set([
  'cloud',
  'listeners.lifecycle',
  'auth.directory',
  'auth.provisioning',
]);
const EXCLUDED_CLI_SUBCOMMANDS = new Set(['embed-check', 'health-check']);
const EXCLUDED_CLI_FLAGS = new Set(['--token-stdin']);
const EXCLUDED_WEB_ENVS = new Set([
  'NODE_ENV',
  'CORAL_WEB_CONSOLE_URL',
  'CORAL_UPSTREAM_OAUTH_CALLBACK_URL',
]);
const EXCLUDED_METRIC_PREFIXES = ['coral.sub_agent.'];

/** Slugifies a Markdown heading matching Mintlify / GitHub slug conventions. */
export function slugifyHeading(raw) {
  const withoutId = raw.replace(/\s*\{#[^}]+\}\s*$/, '').trim();
  const plain = withoutId
    .replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/[`*_~]/g, '');
  return plain
    .toLowerCase()
    .replace(/[\[\]()'".,:;/\\!?+=@&%$#^*|<>]+/g, ' ')
    .trim()
    .replace(/\s+/g, '-');
}

/** Extracts all MDX files under a docs root, sorted deterministically. */
export function collectMdxFiles(docsRoot) {
  const files = [];
  function walk(dir) {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.name.startsWith('.') || entry.name === 'node_modules') continue;
      const full = join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (entry.name.endsWith('.mdx')) files.push(full);
    }
  }
  walk(docsRoot);
  return files.sort();
}

/** Converts an MDX file path to its root-relative route (e.g. /learn/why-coral). */
export function routeForFile(docsRoot, filePath) {
  const rel = relative(docsRoot, filePath).replaceAll('\\', '/').replace(/\.mdx$/, '');
  if (rel === 'index') return '/';
  if (rel.endsWith('/index')) return '/' + rel.slice(0, -'/index'.length);
  return '/' + rel;
}

/** Parses headings, anchor aliases, fenced code blocks, and non-code lines from an MDX file. */
export function parseMdx(content) {
  const lines = content.split(/\r?\n/);
  const anchors = new Set();
  const tabAnchorViolations = [];
  const headings = [];
  const codeBlocks = [];
  const outsideCodeLines = [];

  let idx = 0;
  if (lines[0] === '---') {
    idx = 1;
    while (idx < lines.length && lines[idx] !== '---') idx += 1;
    idx += 1;
  }

  let inFence = false;
  let fenceChar = '';
  let fenceLen = 0;
  let blockLang = '';
  let blockMeta = '';
  let blockStartLine = 0;
  let blockLines = [];
  let tabDepth = 0;

  for (; idx < lines.length; idx += 1) {
    const line = lines[idx];
    const lineNo = idx + 1;

    if (!inFence) {
      const open = /^\s*(`{3,}|~{3,})\s*([^\s`~]*)?(.*)$/.exec(line);
      if (open) {
        inFence = true;
        fenceChar = open[1][0];
        fenceLen = open[1].length;
        blockLang = (open[2] ?? '').trim();
        blockMeta = (open[3] ?? '').trim();
        blockStartLine = lineNo;
        blockLines = [];
        continue;
      }

      outsideCodeLines.push({ lineNo, text: line });

      const tabOpens = (line.match(/<Tab\b[^>]*>/g) ?? []).length;
      const tabCloses = (line.match(/<\/Tab>/g) ?? []).length;
      tabDepth += tabOpens;

      const heading = /^(#{1,6})\s+(.+?)\s*$/.exec(line);
      if (heading) {
        const level = heading[1].length;
        const rawText = heading[2];
        const customId = /\{#([^}]+)\}\s*$/.exec(rawText)?.[1];
        const id = customId ?? slugifyHeading(rawText);
        if (id) anchors.add(id);
        headings.push({ level, rawText, id, lineNo });
      }

      for (const m of line.matchAll(/<(div|span|a|Step|Accordion)\b[^>]*\bid=["']([^"']+)["']/g)) {
        const tag = m[1];
        const id = m[2];
        anchors.add(id);
        if (tabDepth > 0 && (tag === 'div' || tag === 'span' || tag === 'a')) {
          tabAnchorViolations.push({ lineNo, id });
        }
      }

      tabDepth = Math.max(0, tabDepth - tabCloses);
    } else {
      const closeRe = new RegExp(`^\\s*${fenceChar}{${fenceLen},}\\s*$`);
      if (closeRe.test(line)) {
        codeBlocks.push({
          lang: blockLang,
          meta: blockMeta,
          startLine: blockStartLine,
          code: blockLines.join('\n'),
        });
        inFence = false;
      } else {
        blockLines.push(line);
      }
    }
  }

  return { anchors, tabAnchorViolations, headings, codeBlocks, outsideCodeLines };
}

/** Collects every navigation page path from docs.json. */
function collectNavPages(node, out = []) {
  if (typeof node === 'string') {
    out.push(node);
  } else if (Array.isArray(node)) {
    for (const item of node) collectNavPages(item, out);
  } else if (node && typeof node === 'object') {
    if (Array.isArray(node.groups)) collectNavPages(node.groups, out);
    if (Array.isArray(node.pages)) collectNavPages(node.pages, out);
  }
  return out;
}

/** Loads Coral's vendored TypeScript 6.0.3 compiler and ES2025 lib declarations. */
function loadVendoredTypeScript(repoRoot) {
  const vendorDir = join(repoRoot, 'crates/coral-v8/vendor');
  const tsSource = readFileSync(join(vendorDir, 'typescript.js'), 'utf8');
  const libs = JSON.parse(readFileSync(join(vendorDir, 'typescript-libs.json'), 'utf8'));
  const sandbox = {
    module: { exports: {} },
    exports: {},
    console,
    setTimeout,
    clearTimeout,
    process,
    Buffer,
    URL,
    TextEncoder,
    TextDecoder,
  };
  vm.runInNewContext(tsSource, sandbox, { filename: 'typescript.js' });
  const ts =
    sandbox.module.exports && Object.keys(sandbox.module.exports).length > 0
      ? sandbox.module.exports
      : sandbox.ts;
  if (!ts || typeof ts.createProgram !== 'function') {
    throw new Error('Failed to load vendored TypeScript compiler');
  }
  return { ts, libs };
}

/** Coral ambient declarations matching crates/coral-v8/src/js/compiler/typescript_environment.js + built-ins. */
const CORAL_AMBIENT_DTS = `
declare namespace coral {
  interface ToolError extends Error {
    readonly code: string;
    readonly traceId?: string;
    readonly status?: number;
    readonly data?: unknown;
    readonly metadata?: unknown;
    readonly suggestions?: readonly string[];
  }
}

type CoralCredentialRoute = "none" | "fixed" | "caller";
type CoralToolAccessState = "enabled" | "approval_required" | "disabled";
type CoralProviderState = "active" | "disabled";
type CoralProviderSourceInput =
  | { kind: "openapi_document"; document: string }
  | { kind: "openapi_url"; url: string }
  | { kind: "mcp_url"; url: string };

declare const coral: {
  readonly providers: { readonly [namespace: string]: any };
  readonly private: { readonly [segment: string]: any };
  readonly shared: { readonly [segment: string]: any };
  readonly emit: (value: unknown) => Promise<void>;
  readonly ToolError: abstract new (...args: never) => coral.ToolError;
  readonly search: {
    (input: {
      query?: string;
      provider?: string | string[];
      limit?: number;
      offset?: number;
    }): Promise<{
      data: {
        hits: Array<{
          call_path: string;
          signature_line: string;
          complete: boolean;
          description_snippet: string;
          approval_required?: boolean;
          deprecated?: boolean;
        }>;
        next_offset?: number;
      };
      metadata: { kind: "builtin" };
    }>;
    (input: { paths: string[]; types?: string[] }): Promise<{
      data: {
        descriptions: Array<Record<string, unknown>>;
        missing: Array<{ call_path: string; suggestions: string[] }>;
      };
      metadata: { kind: "builtin" };
    }>;
  };
  readonly listProviders: () => Promise<{
    data: {
      providers: Array<{
        callRoot: string;
        namespace: string | null;
        state: CoralProviderState;
        displayName: string;
        credentialRoute: CoralCredentialRoute;
        authentication: string;
        tools: number;
        accountRequired: boolean;
      }>;
      setups: Array<{
        callRoot: string;
        credentialRoute: CoralCredentialRoute;
        state: string;
        url: string;
      }>;
    };
    metadata: { kind: "builtin" };
  }>;
  readonly addProvider: (input: {
    namespace: string;
    source: CoralProviderSourceInput;
    credentialRoute: CoralCredentialRoute;
    displayName?: string;
    servers?: Record<string, unknown>;
    authentication?: Record<string, unknown>;
    requestHeaders?: Record<string, string>;
    credentialFields?: Record<string, unknown>;
  }) => Promise<{
    data: { status: "needs_person"; url: string; namespace: string };
    metadata: { kind: "builtin" };
  }>;
  readonly getProvider: (input: { namespace: string }) => Promise<{
    data: Record<string, unknown>;
    metadata: { kind: "builtin" };
  }>;
  readonly updateProvider: (input: {
    namespace: string;
    source?: CoralProviderSourceInput;
    refresh?: true;
    credentialRoute?: CoralCredentialRoute;
    displayName?: string;
    servers?: Record<string, unknown>;
    authentication?: Record<string, unknown>;
    requestHeaders?: Record<string, string | null>;
    credentialFields?: Record<string, unknown>;
  }) => Promise<{
    data: Record<string, unknown>;
    metadata: { kind: "builtin" };
  }>;
  readonly getPolicy: (input?: { under?: string }) => Promise<{
    data: { rules: Record<string, CoralToolAccessState> };
    metadata: { kind: "builtin" };
  }>;
  readonly updatePolicy: (input: {
    tools: Record<string, CoralToolAccessState>;
  }) => Promise<{
    data: { tools: Record<string, CoralToolAccessState> };
    metadata: { kind: "builtin" };
  }>;
  readonly addCustomTool: (input: {
    path: string;
    description: string;
    source: (...args: any[]) => unknown;
    policy?: CoralToolAccessState;
  }) => Promise<{
    data: {
      call_path: string;
      description: string;
      declaration: string;
      diagnostics: unknown[];
      diagnostics_truncated: boolean;
      revision: number;
    };
    metadata: { kind: "builtin" };
  }>;
  readonly updateCustomTool: (input: {
    path: string;
    description: string;
    source: (...args: any[]) => unknown;
    expectedRevision?: number;
    policy?: CoralToolAccessState;
  }) => Promise<{
    data: {
      call_path: string;
      description: string;
      declaration: string;
      diagnostics: unknown[];
      diagnostics_truncated: boolean;
      revision: number;
    };
    metadata: { kind: "builtin" };
  }>;
  readonly removeCustomTool: (input: { path: string }) => Promise<{
    data: { call_path: string };
    metadata: { kind: "builtin" };
  }>;
};

declare const console: {
  readonly debug: (...values: unknown[]) => void;
  readonly info: (...values: unknown[]) => void;
  readonly log: (...values: unknown[]) => void;
  readonly warn: (...values: unknown[]) => void;
  readonly error: (...values: unknown[]) => void;
};
`;

/** Type-checks a TypeScript snippet against Coral's pinned TS 6.0.3 compiler. */
function typeCheckTs({ ts, libs, code, extraHeader = '', wrapInAsyncProgram = true, includeAmbient = true }) {
  const sourceText = wrapInAsyncProgram
    ? `${extraHeader}\nasync function __coral_program__() {\n${code}\n}\n`
    : `${extraHeader}\n${code}\n`;
  const fileName = 'example.ts';
  const ambient = includeAmbient ? { 'coral.d.ts': CORAL_AMBIENT_DTS } : {};
  const compilerOptions = {
    target: ts.ScriptTarget.ES2025,
    module: ts.ModuleKind.ESNext,
    strict: true,
    alwaysStrict: true,
    noEmit: true,
    skipLibCheck: true,
  };
  const host = {
    getSourceFile(name, langVersion) {
      const base = name.replaceAll('\\', '/').split('/').pop();
      if (name === fileName || base === fileName) {
        return ts.createSourceFile(name, sourceText, langVersion, true);
      }
      const text = ambient[base] ?? libs[base];
      return text !== undefined ? ts.createSourceFile(name, text, langVersion, true) : undefined;
    },
    getDefaultLibFileName: () => 'lib.es2025.d.ts',
    writeFile: () => {},
    getCurrentDirectory: () => '/',
    getCanonicalFileName: (f) => f,
    useCaseSensitiveFileNames: () => true,
    getNewLine: () => '\n',
    fileExists(name) {
      const base = name.replaceAll('\\', '/').split('/').pop();
      return base === fileName || ambient[base] !== undefined || libs[base] !== undefined;
    },
    readFile(name) {
      const base = name.replaceAll('\\', '/').split('/').pop();
      if (base === fileName) return sourceText;
      return ambient[base] ?? libs[base];
    },
    directoryExists: () => true,
    getDirectories: () => [],
  };
  const rootFiles = includeAmbient ? [fileName, 'coral.d.ts'] : [fileName];
  const program = ts.createProgram(rootFiles, compilerOptions, host);
  const sf = program.getSourceFile(fileName);
  const diagnostics = [
    ...program.getSyntacticDiagnostics(sf),
    ...program.getSemanticDiagnostics(sf),
  ];
  return diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'));
}

/** Strips everything from `#[cfg(test)]` onward in a Rust source file. */
function stripRustTests(source) {
  const idx = source.search(/^#\[cfg\(test\)\]/m);
  return idx === -1 ? source : source.slice(0, idx);
}

/** Extracts Rust struct field names from a `struct Name { ... }` block. */
function extractRustStructFields(source, structName) {
  const re = new RegExp(`struct\\s+${structName}\\s*\\{([\\s\\S]*?)\\n\\}`, 'm');
  const match = re.exec(source);
  if (!match) throw new Error(`Could not find Rust struct ${structName}`);
  const body = match[1];
  const fields = [];
  let renameNext = null;
  let skipNext = false;
  for (const rawLine of body.split('\n')) {
    const line = rawLine.trim();
    if (!line || line.startsWith('//')) continue;
    if (/#\[serde\([^)]*\b(?:flatten|skip)\b/.test(line)) {
      skipNext = true;
      continue;
    }
    const rename = /#\[serde\([^)]*rename\s*=\s*"([^"]+)"/.exec(line);
    if (rename) {
      renameNext = rename[1];
      continue;
    }
    if (line.startsWith('#[')) continue;
    const field = /^(?:pub(?:\([^)]*\))?\s+)?([a-zA-Z_][a-zA-Z0-9_]*)\s*:/.exec(line);
    if (field) {
      if (!skipNext) fields.push(renameNext ?? field[1]);
      renameNext = null;
      skipNext = false;
    }
  }
  return fields;
}

/** Extracts the complete public surface directly from Coral's Rust & TS source. */
export function extractSourceSurface(repoRoot) {
  const read = (rel) => readFileSync(join(repoRoot, rel), 'utf8');

  // 1. MCP tools from crates/coral-mcp/src/arguments.rs
  const mcpArgsSrc = stripRustTests(read('crates/coral-mcp/src/arguments.rs'));
  const mcpTools = [...mcpArgsSrc.matchAll(/const NAME:\s*&'static str\s*=\s*"([^"]+)";/g)]
    .map((m) => m[1])
    .sort();

  // 2. Program Runtime globals & Built-in Tools from crates/coral-catalog/src/builtin.rs
  const builtinSrc = read('crates/coral-catalog/src/builtin.rs');
  const nonToolMatch = /NON_TOOL_ROOT_MEMBERS:\s*\[&str;\s*\d+\]\s*=\s*\[([\s\S]*?)\];/.exec(
    builtinSrc,
  );
  if (!nonToolMatch) throw new Error('Could not find NON_TOOL_ROOT_MEMBERS');
  const hostGlobals = [
    ...[...nonToolMatch[1].matchAll(/"([^"]+)"/g)].map((m) => `coral.${m[1]}`),
    'console',
  ].sort();

  const keyFnMatch = /pub const fn key\(self\)[\s\S]*?match self \{([\s\S]*?)\n\s*\}/.exec(
    builtinSrc,
  );
  if (!keyFnMatch) throw new Error('Could not find BuiltinTool::key');
  const builtinTools = [...keyFnMatch[1].matchAll(/Self::\w+\s*=>\s*"([^"]+)"/g)]
    .map((m) => m[1])
    .filter((k) => !EXCLUDED_BUILTIN_TOOLS.has(k))
    .map((k) => `coral.${k}`)
    .sort();

  // 3. CLI subcommands & flags from crates/coral/src/lib.rs
  const cliSrc = read('crates/coral/src/lib.rs');
  const cmdEnumMatch = /enum Command\s*\{([\s\S]*?)\n\}/.exec(cliSrc);
  if (!cmdEnumMatch) throw new Error('Could not find enum Command');
  const cliSubcommands = ['coral'];
  let hideNext = false;
  for (const rawLine of cmdEnumMatch[1].split('\n')) {
    const line = rawLine.trim();
    if (!line || line.startsWith('//')) continue;
    if (line.includes('hide = true')) {
      hideNext = true;
      continue;
    }
    if (line.startsWith('#[')) continue;
    const variant = /^([A-Z][a-zA-Z0-9]*)\(/.exec(line);
    if (variant) {
      const kebab = variant[1].replace(/([a-z0-9])([A-Z])/g, '$1-$2').toLowerCase();
      if (!hideNext && !EXCLUDED_CLI_SUBCOMMANDS.has(kebab)) {
        cliSubcommands.push(`coral ${kebab}`);
      }
      hideNext = false;
    }
  }
  const cliFlags = [];
  for (const field of extractRustStructFields(cliSrc, 'RunExecutorArgs')) {
    const flag = '--' + field.replaceAll('_', '-');
    if (!EXCLUDED_CLI_FLAGS.has(flag)) cliFlags.push(flag);
  }

  // 4. config.toml tables & keys
  const serverCfg = read('crates/coral-app/src/bootstrap/server_config.rs');
  const authCfg = read('crates/coral-app/src/auth/config.rs');
  const oidcCfg = read('crates/coral-app/src/auth/oidc_mode.rs');
  const dbCfg = read('crates/coral-app/src/state/database_config.rs');
  const otelCfg = read('crates/coral-app/src/telemetry/config.rs');
  const samlCfg = read('ee/crates/coral-ee-saml/src/settings.rs');
  const envStoreCfg = read('crates/coral-secret-store/src/env.rs');
  const eeStoreCfg = read('ee/crates/coral-ee-secret-stores/src/lib.rs');

  const configKeysByTable = {
    'listeners.grpc': extractRustStructFields(serverCfg, 'GrpcSettings'),
    'listeners.mcp': extractRustStructFields(serverCfg, 'RawMcpHttpSettings'),
    'listeners.auth': extractRustStructFields(authCfg, 'AuthListenerSettings'),
    'listeners.web': extractRustStructFields(authCfg, 'WebSettings'),
    'listeners.run_executor': extractRustStructFields(serverCfg, 'RawRunExecutorListenerSettings'),
    credentials: extractRustStructFields(serverCfg, 'CredentialSettings'),
    notifications: extractRustStructFields(serverCfg, 'NotificationSettings'),
    outbound: extractRustStructFields(serverCfg, 'OutboundSettings'),
    runtime: extractRustStructFields(serverCfg, 'RuntimeSettings'),
    search: extractRustStructFields(serverCfg, 'SearchSettings'),
    updates: extractRustStructFields(serverCfg, 'UpdateSettings'),
    license: extractRustStructFields(serverCfg, 'LicenseSettings').filter(
      (k) => k !== 'aws_marketplace',
    ),
    'license.aws_marketplace': extractRustStructFields(serverCfg, 'RawAwsMarketplace'),
    otel: extractRustStructFields(otelCfg, 'OtlpConfig'),
    auth: extractRustStructFields(authCfg, 'RawAuthSettings').filter(
      (k) => !['session', 'provider', 'directory', 'provisioning'].includes(k),
    ),
    'auth.session': extractRustStructFields(authCfg, 'SessionTokenSettings'),
    'auth.provider.oidc': [
      'mode',
      ...extractRustStructFields(oidcCfg, 'OidcProviderSettings').filter((k) => k !== 'access_token'),
    ],
    'auth.provider.access_token': extractRustStructFields(oidcCfg, 'AccessTokenAdmission'),
    'auth.provider.saml': ['mode', ...extractRustStructFields(samlCfg, 'RawSettings')],
    database: extractRustStructFields(dbCfg, 'RawPersistedDatabaseConfig'),
    'secret_stores.common': ['name', 'kind'],
    'secret_stores.env': extractRustStructFields(envStoreCfg, 'RawSettings'),
    'secret_stores.kv-v2': [
      ...extractRustStructFields(eeStoreCfg, 'RawSettings').filter((k) => k !== 'auth'),
      ...extractRustStructFields(eeStoreCfg, 'RawAuth').map((k) => `auth.${k}`),
    ],
    'secret_stores.aws-secrets-manager': extractRustStructFields(eeStoreCfg, 'RawAwsSettings'),
  };

  const serverTopTables = extractRustStructFields(serverCfg, 'ServerConfigFile').filter(
    (t) => !EXCLUDED_CONFIG_TABLES.has(t),
  );
  const listenerTables = extractRustStructFields(serverCfg, 'ListenerSettings')
    .map((l) => `listeners.${l}`)
    .filter((t) => !EXCLUDED_CONFIG_TABLES.has(t));

  const eeMainSrc = read('ee/crates/coral-ee/src/main.rs');
  const eeFeatures = [...eeMainSrc.matchAll(/\.with\((?:[a-z0-9_]+::)+([A-Z0-9_]+)\)/g)].map(
    (m) => m[1],
  );

  // 5. coral-web env vars from apps/reef
  const reefEnvFiles = [
    'apps/reef/app/auth/config.server.ts',
    'apps/reef/app/lib/coral-endpoint.server.ts',
    'apps/reef/app/lib/runtime-config.server.ts',
    'apps/reef/server.js',
    'apps/reef/server-tracing.js',
  ];
  const webEnvSet = new Set();
  for (const rel of reefEnvFiles) {
    const src = read(rel);
    for (const m of src.matchAll(/\b(?:env|process\.env)\.([A-Z][A-Z0-9_]{2,})\b/g)) {
      if (!EXCLUDED_WEB_ENVS.has(m[1])) webEnvSet.add(m[1]);
    }
    for (const m of src.matchAll(/\b(?:env|process\.env)\[['"]([A-Z][A-Z0-9_]{2,})['"]\]/g)) {
      if (!EXCLUDED_WEB_ENVS.has(m[1])) webEnvSet.add(m[1]);
    }
    if (rel.endsWith('server-tracing.js')) {
      for (const m of src.matchAll(/['"](OTEL_[A-Z0-9_]+)['"]/g)) {
        webEnvSet.add(m[1]);
      }
    }
  }
  for (const otelStd of [
    'OTEL_EXPORTER_OTLP_HEADERS',
    'OTEL_SERVICE_NAME',
    'OTEL_RESOURCE_ATTRIBUTES',
  ]) {
    webEnvSet.add(otelStd);
  }
  const webEnvVars = [...webEnvSet].sort();

  // 6. coral.* metrics from crates/coral-telemetry/src/metric.rs
  const metricSrc = read('crates/coral-telemetry/src/metric.rs');
  const metricSet = new Set();
  for (const m of metricSrc.matchAll(/"(coral\.[a-z0-9_.]+)"/g)) {
    const name = m[1];
    if (EXCLUDED_METRIC_PREFIXES.some((p) => name.startsWith(p))) continue;
    metricSet.add(name);
  }
  const metrics = [...metricSet].sort();

  return {
    mcpTools,
    hostGlobals,
    builtinTools,
    cliSubcommands,
    cliFlags: [...new Set(cliFlags)].sort(),
    serverTopTables,
    listenerTables,
    configKeysByTable,
    webEnvVars,
    metrics,
    eeFeatures,
  };
}

/** Validates TOML blocks syntactically and checks every [table] and key against Coral's schema. */
function validateTomlBlock(code, knownTables, knownKeys) {
  const errors = [];
  const lines = code.split(/\r?\n/);
  let currentTable = null;
  let inMultilineString = false;

  for (let i = 0; i < lines.length; i += 1) {
    const trimmed = lines[i].trim();
    if (inMultilineString) {
      if (trimmed.includes('"""')) inMultilineString = false;
      continue;
    }
    if (!trimmed || trimmed.startsWith('#')) continue;

    const tableHeader = /^\[\[?([a-zA-Z0-9_.-]+)\]?\]$/.exec(trimmed);
    if (tableHeader) {
      currentTable = tableHeader[1];
      if (!knownTables.has(currentTable)) {
        errors.push(`line ${i + 1}: unknown TOML table [${currentTable}]`);
      }
      continue;
    }

    const kv = /^([a-zA-Z0-9_.-]+)\s*=\s*(.+)$/.exec(trimmed);
    if (!kv) {
      errors.push(`line ${i + 1}: invalid TOML line "${trimmed}"`);
      continue;
    }
    const key = kv[1];
    const value = kv[2];
    if (value.includes('"""') && (value.match(/"""/g)?.length ?? 0) === 1) {
      inMultilineString = true;
    }
    if (currentTable && knownKeys.has(currentTable)) {
      const allowed = knownKeys.get(currentTable);
      if (!allowed.has(key)) {
        errors.push(`line ${i + 1}: unknown key "${key}" in [${currentTable}]`);
      }
    }
  }
  return errors;
}

/** Extracts any embedded `CORAL_CONFIG: |` TOML payloads from a YAML block. */
function extractEmbeddedCoralConfigs(yamlCode) {
  const configs = [];
  const lines = yamlCode.split(/\r?\n/);
  for (let i = 0; i < lines.length; i += 1) {
    const m = /^(\s*)CORAL_CONFIG:\s*\|[-+]?\s*$/.exec(lines[i]);
    if (!m) continue;
    const baseIndent = m[1].length;
    const body = [];
    let minChildIndent = null;
    for (let j = i + 1; j < lines.length; j += 1) {
      const line = lines[j];
      if (line.trim() === '') {
        body.push('');
        continue;
      }
      const indent = /^(\s*)/.exec(line)[1].length;
      if (indent <= baseIndent) break;
      if (minChildIndent === null) minChildIndent = indent;
      body.push(line.slice(minChildIndent));
    }
    if (body.length > 0) configs.push({ startOffset: i + 1, toml: body.join('\n') });
  }
  return configs;
}

/** Runs Check 1: Examples. */
export function checkExamples(repoRoot, docsRoot, pages, surface) {
  const errors = [];
  const { ts, libs } = loadVendoredTypeScript(repoRoot);

  const knownTables = new Set([
    'listeners.grpc',
    'listeners.mcp',
    'listeners.auth',
    'listeners.web',
    'listeners.run_executor',
    'credentials',
    'notifications',
    'outbound',
    'runtime',
    'search',
    'updates',
    'license',
    'license.aws_marketplace',
    'secret_stores',
    'secret_stores.auth',
    'otel',
    'auth',
    'auth.session',
    'auth.provider',
    'auth.provider.access_token',
    'database',
  ]);
  const knownKeys = new Map();
  for (const [table, keys] of Object.entries(surface.configKeysByTable)) {
    if (table.startsWith('auth.provider.') && table !== 'auth.provider.access_token') {
      if (!knownKeys.has('auth.provider')) knownKeys.set('auth.provider', new Set());
      for (const k of keys) knownKeys.get('auth.provider').add(k);
    } else if (table.startsWith('secret_stores.')) {
      if (!knownKeys.has('secret_stores')) knownKeys.set('secret_stores', new Set());
      if (!knownKeys.has('secret_stores.auth')) knownKeys.set('secret_stores.auth', new Set());
      for (const k of keys) {
        if (k.startsWith('auth.')) knownKeys.get('secret_stores.auth').add(k.slice(5));
        else knownKeys.get('secret_stores').add(k);
      }
    } else {
      knownKeys.set(table, new Set(keys));
    }
  }

  for (const page of pages) {
    if (page.route.startsWith('/legal')) continue;

    for (const block of page.parsed.codeBlocks) {
      const loc = `${relative(repoRoot, page.filePath)}:${block.startLine}`;
      if (!block.lang) {
        errors.push(`${loc}: code block is missing a language tag`);
        continue;
      }
      if (block.meta.split(/\s+/).includes('no-check') || NON_CODE_LANGUAGES.has(block.lang)) {
        continue;
      }

      if (block.lang === 'ts' || block.lang === 'typescript') {
        const isSignature = block.meta.split(/\s+/).includes('signature');
        const tsErrors = typeCheckTs({
          ts,
          libs,
          code: block.code,
          wrapInAsyncProgram: !isSignature,
          includeAmbient: !isSignature,
        });
        for (const msg of tsErrors) {
          errors.push(`${loc} (ts): ${msg}`);
        }
      } else if (block.lang === 'json') {
        try {
          JSON.parse(block.code);
        } catch (err) {
          errors.push(`${loc} (json): ${err.message}`);
        }
      } else if (block.lang === 'toml') {
        for (const msg of validateTomlBlock(block.code, knownTables, knownKeys)) {
          errors.push(`${loc} (toml): ${msg}`);
        }
      } else if (block.lang === 'yaml') {
        if (!block.code.trim()) {
          errors.push(`${loc} (yaml): empty YAML block`);
        }
        const yamlLines = block.code.split(/\r?\n/);
        for (let i = 0; i < yamlLines.length; i += 1) {
          if (/^\t/.test(yamlLines[i])) {
            errors.push(`${loc} (yaml): line ${i + 1} uses tab indentation`);
          }
        }
        // Validate any embedded CORAL_CONFIG TOML inside Docker Compose YAML.
        for (const embedded of extractEmbeddedCoralConfigs(block.code)) {
          for (const msg of validateTomlBlock(embedded.toml, knownTables, knownKeys)) {
            errors.push(`${loc} (yaml CORAL_CONFIG): ${msg}`);
          }
        }
      } else {
        errors.push(
          `${loc}: unchecked code block language "${block.lang}" (mark non-code explicitly or add checker)`,
        );
      }
    }
  }
  return errors;
}

/** Extracts first-column inline-code tokens from markdown tables inside a section slice. */
function extractTableKeys(slice) {
  const keys = [];
  for (const m of slice.matchAll(/^\|\s*`([^`]+)`\s*\|/gm)) {
    keys.push(m[1]);
  }
  return keys;
}

/** Slices an MDX page's text under each heading of a given set of levels. */
function sliceByHeadings(page) {
  const lines = page.content.split(/\r?\n/);
  const headings = page.parsed.headings;
  const sections = new Map();
  for (let i = 0; i < headings.length; i += 1) {
    const h = headings[i];
    let end = lines.length;
    for (let j = i + 1; j < headings.length; j += 1) {
      if (headings[j].level <= h.level) {
        end = headings[j].lineNo - 1;
        break;
      }
    }
    sections.set(h.id, lines.slice(h.lineNo - 1, end).join('\n'));
  }
  return sections;
}

/** Runs Check 2: Coverage (both directions against source). */
export function checkCoverage(repoRoot, pagesByRoute, surface) {
  const errors = [];
  const requirePage = (route) => {
    const p = pagesByRoute.get(route);
    if (!p) errors.push(`coverage: missing Reference page ${route}`);
    return p;
  };

  // 2a. MCP tools (both ways)
  const mcpPage = requirePage('/reference/mcp-tools');
  if (mcpPage) {
    const entryAnchors = new Set(
      mcpPage.parsed.headings
        .filter((h) => h.level === 2 && !['endpoints'].includes(h.id))
        .map((h) => h.id),
    );
    const sourceSet = new Set(surface.mcpTools);
    for (const tool of sourceSet) {
      if (!entryAnchors.has(tool)) {
        errors.push(`coverage (/reference/mcp-tools): missing entry for MCP tool "${tool}"`);
      }
    }
    for (const entry of entryAnchors) {
      if (!sourceSet.has(entry)) {
        errors.push(`coverage (/reference/mcp-tools): stale entry "${entry}" not found in coral-mcp`);
      }
    }
  }

  // 2b. Program runtime & Built-in tools (both ways)
  const runtimePage = requirePage('/reference/program-runtime');
  if (runtimePage) {
    const expected = new Set([...surface.hostGlobals, ...surface.builtinTools]);
    const entryAnchors = new Set(
      runtimePage.parsed.headings.filter((h) => h.level === 3).map((h) => h.id),
    );
    for (const sym of expected) {
      if (!entryAnchors.has(sym)) {
        errors.push(`coverage (/reference/program-runtime): missing entry for "${sym}"`);
      }
    }
    for (const entry of entryAnchors) {
      if (!expected.has(entry)) {
        errors.push(
          `coverage (/reference/program-runtime): stale entry "${entry}" not found in coral-catalog/coral-v8`,
        );
      }
    }
  }

  // 2c. CLI subcommands & flags (both ways)
  const cliPage = requirePage('/reference/cli');
  if (cliPage) {
    const entryAnchors = new Set(
      cliPage.parsed.headings.filter((h) => h.level === 2).map((h) => h.id),
    );
    const expectedAnchors = new Set(surface.cliSubcommands.map((c) => c.replaceAll(' ', '-')));
    for (const anchor of expectedAnchors) {
      if (!entryAnchors.has(anchor)) {
        errors.push(`coverage (/reference/cli): missing entry for CLI command "${anchor}"`);
      }
    }
    for (const entry of entryAnchors) {
      if (!expectedAnchors.has(entry)) {
        errors.push(`coverage (/reference/cli): stale CLI entry "${entry}"`);
      }
    }
    const docFlags = new Set(extractTableKeys(cliPage.content).filter((k) => k.startsWith('--')));
    const srcFlags = new Set(surface.cliFlags);
    for (const flag of srcFlags) {
      if (!docFlags.has(flag)) {
        errors.push(`coverage (/reference/cli): missing CLI flag "${flag}"`);
      }
    }
    for (const flag of docFlags) {
      if (!srcFlags.has(flag)) {
        errors.push(`coverage (/reference/cli): stale CLI flag "${flag}" not found in coral`);
      }
    }
  }

  // 2d. config.toml tables & keys (table-scoped, both ways) + coral-web env vars (both ways)
  const cfgPage = requirePage('/reference/configuration');
  if (cfgPage) {
    const sections = sliceByHeadings(cfgPage);
    const tableToSectionId = {
      'listeners.grpc': 'listeners-grpc',
      'listeners.mcp': 'listeners-mcp',
      'listeners.auth': 'listeners-auth',
      'listeners.web': 'listeners-web',
      'listeners.run_executor': 'listeners-run_executor',
      credentials: 'credentials',
      notifications: 'notifications',
      outbound: 'outbound',
      runtime: 'runtime',
      search: 'search',
      updates: 'updates',
      license: 'license',
      'license.aws_marketplace': 'license-aws_marketplace',
      otel: 'otel',
      auth: 'auth',
      'auth.session': 'auth-session',
      'auth.provider.oidc': 'sign-in-with-oidc',
      'auth.provider.access_token': 'auth-provider-access_token',
      'auth.provider.saml': 'sign-in-with-saml',
      database: 'database',
      'secret_stores.common': 'common-keys',
      'secret_stores.env': 'read-from-environment-variables',
      'secret_stores.kv-v2': 'read-from-hashicorp-vault-or-openbao-kv-version-2',
      'secret_stores.aws-secrets-manager': 'read-from-aws-secrets-manager',
    };

    const expectedTopTables = new Set([
      ...surface.serverTopTables.filter((t) => t !== 'listeners'),
      ...surface.listenerTables,
    ]);
    for (const table of expectedTopTables) {
      const token = table === 'secret_stores' ? `[[${table}]]` : `[${table}]`;
      if (!cfgPage.content.includes(token)) {
        errors.push(`coverage (/reference/configuration): missing config table ${token}`);
      }
    }

    for (const [table, srcKeys] of Object.entries(surface.configKeysByTable)) {
      const sectionId = tableToSectionId[table];
      const slice = sections.get(sectionId);
      if (!slice) {
        errors.push(
          `coverage (/reference/configuration): missing section #${sectionId} for table [${table}]`,
        );
        continue;
      }
      const docKeySet = new Set(extractTableKeys(slice));
      const srcKeySet = new Set(srcKeys);
      for (const k of srcKeySet) {
        if (!docKeySet.has(k)) {
          errors.push(
            `coverage (/reference/configuration): missing key "${k}" in section #${sectionId} ([${table}])`,
          );
        }
      }
      for (const k of docKeySet) {
        if (!srcKeySet.has(k)) {
          errors.push(
            `coverage (/reference/configuration): stale key "${k}" in section #${sectionId} ([${table}])`,
          );
        }
      }
    }

    // coral-web env vars (both ways across Web interface & Web UI OpenTelemetry sections)
    const webSlice = sections.get('web-interface') ?? '';
    const docWebEnvs = new Set(extractTableKeys(webSlice));
    const srcWebEnvs = new Set(surface.webEnvVars);
    for (const envVar of srcWebEnvs) {
      if (!docWebEnvs.has(envVar)) {
        errors.push(`coverage (/reference/configuration): missing coral-web env var "${envVar}"`);
      }
    }
    for (const envVar of docWebEnvs) {
      if (!srcWebEnvs.has(envVar)) {
        errors.push(
          `coverage (/reference/configuration): stale coral-web env var "${envVar}" not found in apps/reef`,
        );
      }
    }
  }

  // 2e. Metrics (both ways)
  const metricsPage = requirePage('/reference/metrics');
  if (metricsPage) {
    const docMetrics = new Set(
      extractTableKeys(metricsPage.content).filter((k) => k.startsWith('coral.')),
    );
    const sourceSet = new Set(surface.metrics);
    for (const metric of sourceSet) {
      if (!docMetrics.has(metric)) {
        errors.push(`coverage (/reference/metrics): missing metric "${metric}"`);
      }
    }
    for (const metric of docMetrics) {
      if (!sourceSet.has(metric)) {
        errors.push(
          `coverage (/reference/metrics): stale metric "${metric}" not found in coral-telemetry`,
        );
      }
    }
  }

  // 2f. Enterprise Features
  const editionsPage = requirePage('/reference/editions');
  if (editionsPage) {
    const featureMatchers = {
      EXTERNAL_SECRET_STORES: 'kv-v2',
      SAML_SIGN_IN: 'mode = "saml"',
    };
    for (const feat of surface.eeFeatures) {
      const marker = featureMatchers[feat];
      if (!marker) {
        errors.push(
          `coverage (/reference/editions): unrecognized Enterprise Feature "${feat}" in coral-ee`,
        );
      } else if (!editionsPage.content.includes(marker)) {
        errors.push(
          `coverage (/reference/editions): missing Enterprise Feature "${feat}" (${marker})`,
        );
      }
    }
  }

  return errors;
}

/** Runs Check 3: Cross-links (including target verification and coral.* metrics). */
export function checkCrossLinks(repoRoot, pages, surface) {
  const errors = [];

  const exportToRefPage = new Map();
  for (const tool of surface.mcpTools) {
    exportToRefPage.set(tool, '/reference/mcp-tools');
  }
  for (const sym of [...surface.hostGlobals, ...surface.builtinTools]) {
    exportToRefPage.set(sym, '/reference/program-runtime');
  }
  for (const cmd of surface.cliSubcommands.filter((c) => c !== 'coral')) {
    exportToRefPage.set(cmd, '/reference/cli');
  }
  for (const metric of surface.metrics) {
    exportToRefPage.set(metric, '/reference/metrics');
  }
  const configTables = [
    '[listeners.grpc]',
    '[listeners.mcp]',
    '[listeners.auth]',
    '[listeners.web]',
    '[listeners.run_executor]',
    '[credentials]',
    '[notifications]',
    '[outbound]',
    '[runtime]',
    '[search]',
    '[updates]',
    '[license]',
    '[license.aws_marketplace]',
    '[[secret_stores]]',
    '[otel]',
    '[auth]',
    '[auth.session]',
    '[auth.provider]',
    '[auth.provider.access_token]',
    '[database]',
  ];
  for (const table of configTables) {
    exportToRefPage.set(table, '/reference/configuration');
  }

  for (const page of pages) {
    const rel = relative(repoRoot, page.filePath);
    const isLearnOrGuide =
      page.route.startsWith('/learn/') ||
      page.route.startsWith('/guides/') ||
      page.route.startsWith('/quick-starts/');
    const isReference = page.route.startsWith('/reference/');

    if (isLearnOrGuide) {
      if (
        (page.route.startsWith('/guides/') || page.route.startsWith('/quick-starts/')) &&
        !/\]\(\/learn\//.test(page.content)
      ) {
        errors.push(`cross-links (${rel}): Guide/Quick start has no link to /learn/`);
      }

      for (const { lineNo, text } of page.parsed.outsideCodeLines) {
        if (/^#{1,6}\s/.test(text)) continue;

        // 1) Verify every linked inline-code export actually points to its Reference page.
        const linkRe = /\[((?:`[^`]+`|[^\]])*)\]\(([^)\s]+)(?:\s+"[^"]*")?\)/g;
        for (const m of text.matchAll(linkRe)) {
          const label = m[1];
          const href = m[2];
          for (const codeMatch of label.matchAll(/`([^`]+)`/g)) {
            const token = codeMatch[1];
            const expectedPage = exportToRefPage.get(token);
            if (expectedPage && !href.startsWith(expectedPage)) {
              errors.push(
                `cross-links (${rel}:${lineNo}): export \`${token}\` links to "${href}" instead of ${expectedPage}`,
              );
            }
          }
        }

        // 2) Verify no tracked inline-code export appears outside a markdown link.
        const withoutLinks = text.replace(linkRe, '');
        for (const m of withoutLinks.matchAll(/`([^`]+)`/g)) {
          const token = m[1];
          const expectedPage = exportToRefPage.get(token);
          if (expectedPage) {
            errors.push(
              `cross-links (${rel}:${lineNo}): unlinked export \`${token}\` (link to ${expectedPage})`,
            );
          }
        }
      }
    }

    if (isReference) {
      if (page.route === '/reference/editions') {
        if (!/\]\(\/learn\//.test(page.content)) {
          errors.push(`cross-links (${rel}): Reference page has no link to /learn/`);
        }
        continue;
      }

      const entryLevel =
        page.route === '/reference/program-runtime' || page.route === '/reference/configuration'
          ? 3
          : 2;
      const lines = page.content.split(/\r?\n/);
      const entryHeadings = page.parsed.headings.filter((h) => h.level === entryLevel);
      for (let i = 0; i < entryHeadings.length; i += 1) {
        const h = entryHeadings[i];
        if (page.route === '/reference/configuration' && h.id === 'web-otel') continue;
        const start = h.lineNo - 1;
        const end =
          i + 1 < entryHeadings.length ? entryHeadings[i + 1].lineNo - 1 : lines.length;
        const slice = lines.slice(start, end).join('\n');
        if (!/\]\(\/learn\//.test(slice)) {
          errors.push(
            `cross-links (${rel}:${h.lineNo}): Reference entry "${h.id}" has no link to /learn/`,
          );
        }
      }
    }
  }

  return errors;
}

/** Runs Check 4: Internal links, anchors, navigation, redirects, and <Tab> anchor placement. */
export function checkLinks(repoRoot, docsRoot, pages, pagesByRoute, docsJson) {
  const errors = [];

  for (const navPage of collectNavPages(docsJson.navigation)) {
    const route = navPage === 'index' ? '/' : '/' + navPage.replace(/\/index$/, '');
    if (!pagesByRoute.has(route)) {
      errors.push(`links (docs.json): navigation page "${navPage}" (${route}) does not exist`);
    }
  }

  const jsonTargets = [];
  for (const link of docsJson.navbar?.links ?? []) {
    if (link.href?.startsWith('/'))
      jsonTargets.push({ source: 'docs.json navbar', href: link.href });
  }
  for (const group of docsJson.footer?.links ?? []) {
    for (const item of group.items ?? []) {
      if (item.href?.startsWith('/'))
        jsonTargets.push({ source: 'docs.json footer', href: item.href });
    }
  }
  for (const r of docsJson.redirects ?? []) {
    if (r.destination?.startsWith('/')) {
      jsonTargets.push({ source: `docs.json redirect ${r.source}`, href: r.destination });
    }
  }

  const verifyTarget = (source, currentRoute, rawHref) => {
    const [pathPart, hashPart] = rawHref.split('#');
    let targetRoute = pathPart === '' ? currentRoute : pathPart;
    if (targetRoute.length > 1 && targetRoute.endsWith('/')) {
      targetRoute = targetRoute.slice(0, -1);
    }
    const targetPage = pagesByRoute.get(targetRoute);
    if (!targetPage) {
      errors.push(`links (${source}): broken link "${rawHref}" (page "${targetRoute}" not found)`);
      return;
    }
    if (hashPart && !targetPage.parsed.anchors.has(hashPart)) {
      errors.push(
        `links (${source}): broken anchor "${rawHref}" ("#${hashPart}" not found on ${targetRoute})`,
      );
    }
  };

  for (const { source, href } of jsonTargets) {
    verifyTarget(source, '/', href);
  }

  for (const page of pages) {
    const rel = relative(repoRoot, page.filePath);
    for (const v of page.parsed.tabAnchorViolations) {
      errors.push(
        `links (${rel}:${v.lineNo}): anchor alias "#${v.id}" sits inside a <Tab> panel (move it above <Tabs> so Mintlify does not unmount it)`,
      );
    }
    for (const { lineNo, text } of page.parsed.outsideCodeLines) {
      for (const m of text.matchAll(/(?<!!)\[(?:`[^`]+`|[^\]])*\]\(([^)\s]+)(?:\s+"[^"]*")?\)/g)) {
        const href = m[1];
        if (href.startsWith('/') || href.startsWith('#')) {
          if (href.startsWith('/images/') || href.startsWith('/snippets/')) continue;
          verifyTarget(`${rel}:${lineNo}`, page.route, href);
        }
      }
      for (const m of text.matchAll(/\bhref=["']([^"']+)["']/g)) {
        const href = m[1];
        if (href.startsWith('/') || href.startsWith('#')) {
          if (href.startsWith('/images/') || href.startsWith('/snippets/')) continue;
          verifyTarget(`${rel}:${lineNo}`, page.route, href);
        }
      }
    }
  }

  return errors;
}

/** Generates the canonical sorted URL list (every page and every page#anchor). */
export function buildUrlList(pages) {
  const urls = [];
  for (const page of pages) {
    urls.push(page.route);
    for (const anchor of [...page.parsed.anchors].sort()) {
      urls.push(`${page.route}#${anchor}`);
    }
  }
  return [...new Set(urls)].sort();
}

/** Runs Check 5: Committed URL list and redirect/alias guarantees. */
export function checkRedirects(
  repoRoot,
  docsRoot,
  pages,
  pagesByRoute,
  docsJson,
  baselineUrls = null,
) {
  const errors = [];
  const urlListPath = join(docsRoot, 'urls.txt');
  const currentUrls = buildUrlList(pages);
  const currentSet = new Set(currentUrls);

  if (!existsSync(urlListPath)) {
    errors.push(`redirects: missing ${relative(repoRoot, urlListPath)} (run with --write-urls)`);
  } else {
    const committed = readFileSync(urlListPath, 'utf8')
      .split(/\r?\n/)
      .map((l) => l.trim())
      .filter(Boolean);
    const committedSet = new Set(committed);
    for (const u of currentUrls) {
      if (!committedSet.has(u)) {
        errors.push(`redirects: URL "${u}" missing from apps/docs/urls.txt (run with --write-urls)`);
      }
    }
    for (const u of committed) {
      if (!currentSet.has(u)) {
        errors.push(
          `redirects: URL "${u}" in apps/docs/urls.txt no longer exists (update urls.txt and add redirect/alias)`,
        );
      }
    }
  }

  const redirectMap = new Map();
  for (const r of docsJson.redirects ?? []) {
    if (pagesByRoute.has(r.source)) {
      errors.push(`redirects (docs.json): redirect source "${r.source}" collides with a live page`);
    }
    redirectMap.set(r.source, r.destination);
  }

  let previousUrls = baselineUrls;
  if (previousUrls === null) {
    try {
      const out = execFileSync('git', ['show', 'origin/main:apps/docs/urls.txt'], {
        cwd: repoRoot,
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'ignore'],
      });
      previousUrls = out
        .split(/\r?\n/)
        .map((l) => l.trim())
        .filter(Boolean);
    } catch {
      previousUrls = [];
    }
  }

  for (const oldUrl of previousUrls) {
    if (currentSet.has(oldUrl)) continue;
    const [oldPath, oldHash] = oldUrl.split('#');
    if (!oldHash) {
      if (!redirectMap.has(oldPath)) {
        errors.push(`redirects: removed page "${oldPath}" has no redirect in docs.json`);
      }
    } else if (pagesByRoute.has(oldPath)) {
      errors.push(
        `redirects: removed anchor "${oldUrl}" needs an alias (<div id="${oldHash}" />) on ${oldPath}`,
      );
    } else if (!redirectMap.has(oldPath)) {
      errors.push(
        `redirects: removed page "${oldPath}" (from "${oldUrl}") has no redirect in docs.json`,
      );
    }
  }

  return errors;
}

/** Runs all 5 checks against a repo/docs directory. */
export function runAllChecks(repoRoot, docsRoot = join(repoRoot, 'apps/docs'), options = {}) {
  const docsJson = JSON.parse(readFileSync(join(docsRoot, 'docs.json'), 'utf8'));
  const files = collectMdxFiles(docsRoot);
  const pages = files.map((filePath) => {
    const content = readFileSync(filePath, 'utf8');
    return {
      filePath,
      route: routeForFile(docsRoot, filePath),
      content,
      parsed: parseMdx(content),
    };
  });
  const pagesByRoute = new Map(pages.map((p) => [p.route, p]));
  const surface = extractSourceSurface(repoRoot);

  if (options.writeUrls) {
    const urls = buildUrlList(pages);
    writeFileSync(join(docsRoot, 'urls.txt'), urls.join('\n') + '\n');
  }

  return {
    examples: checkExamples(repoRoot, docsRoot, pages, surface),
    coverage: checkCoverage(repoRoot, pagesByRoute, surface),
    crossLinks: checkCrossLinks(repoRoot, pages, surface),
    links: checkLinks(repoRoot, docsRoot, pages, pagesByRoute, docsJson),
    redirects: checkRedirects(
      repoRoot,
      docsRoot,
      pages,
      pagesByRoute,
      docsJson,
      options.baselineUrls ?? null,
    ),
  };
}

const invokedDirectly =
  process.argv[1] && resolve(process.argv[1]) === resolve(new URL(import.meta.url).pathname);

if (invokedDirectly) {
  const args = new Set(process.argv.slice(2));
  const repoRoot = resolve(new URL('..', import.meta.url).pathname);
  const docsRoot = join(repoRoot, 'apps/docs');
  const results = runAllChecks(repoRoot, docsRoot, { writeUrls: args.has('--write-urls') });

  const checks = [
    ['examples', results.examples],
    ['coverage', results.coverage],
    ['cross-links', results.crossLinks],
    ['links', results.links],
    ['redirects', results.redirects],
  ];

  let totalErrors = 0;
  for (const [name, errs] of checks) {
    if (errs.length === 0) {
      console.log(`PASS  ${name}`);
    } else {
      console.error(`FAIL  ${name} (${errs.length})`);
      for (const e of errs) console.error(`  - ${e}`);
      totalErrors += errs.length;
    }
  }
  if (totalErrors > 0) {
    process.exitCode = 1;
  }
}
