// Self-tests for scripts/check-docs.mjs across all 5 perfect-docs checks:
// examples, coverage, cross-links, links, and redirects.

import assert from 'node:assert/strict';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  buildUrlList,
  checkCoverage,
  checkCrossLinks,
  checkExamples,
  checkLinks,
  checkRedirects,
  collectMdxFiles,
  extractSourceSurface,
  parseMdx,
  routeForFile,
  runAllChecks,
} from './check-docs.mjs';

const REPO_ROOT = resolve(fileURLToPath(new URL('..', import.meta.url)));
const DOCS_ROOT = join(REPO_ROOT, 'apps/docs');

function withTempDocs(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'coral-check-docs-'));
  const docsCopy = join(dir, 'docs');
  cpSync(DOCS_ROOT, docsCopy, { recursive: true });
  try {
    return fn(docsCopy);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('current apps/docs passes all 5 automated checks', () => {
  const results = runAllChecks(REPO_ROOT, DOCS_ROOT);
  assert.deepEqual(results.examples, []);
  assert.deepEqual(results.coverage, []);
  assert.deepEqual(results.crossLinks, []);
  assert.deepEqual(results.links, []);
  assert.deepEqual(results.redirects, []);
});

test('examples check fails on TS errors, unknown TOML keys, and bad embedded CORAL_CONFIG', () => {
  withTempDocs((docsCopy) => {
    const surface = extractSourceSurface(REPO_ROOT);
    const badTs = join(docsCopy, 'learn/programs-and-runs.mdx');
    writeFileSync(
      badTs,
      readFileSync(badTs, 'utf8') + '\n```ts\nconst x: number = "not a number";\nreturn x;\n```\n',
    );
    const badToml = join(docsCopy, 'reference/configuration.mdx');
    writeFileSync(
      badToml,
      readFileSync(badToml, 'utf8') + '\n```toml\n[runtime]\nnonexistent_setting = 1\n```\n',
    );
    const badCompose = join(docsCopy, 'quick-starts/shared-server.mdx');
    writeFileSync(
      badCompose,
      readFileSync(badCompose, 'utf8') +
        '\n```yaml\nservices:\n  coral:\n    environment:\n      CORAL_CONFIG: |\n        [runtime]\n        bogus_compose_key = true\n```\n',
    );
    const pages = collectMdxFiles(docsCopy).map((filePath) => {
      const content = readFileSync(filePath, 'utf8');
      return {
        filePath,
        route: routeForFile(docsCopy, filePath),
        content,
        parsed: parseMdx(content),
      };
    });
    const errors = checkExamples(REPO_ROOT, docsCopy, pages, surface);
    assert.ok(
      errors.some((e) => e.includes('not assignable to type')),
      `expected TS error, got: ${errors}`,
    );
    assert.ok(
      errors.some((e) => e.includes('unknown key "nonexistent_setting"')),
      `expected TOML error, got: ${errors}`,
    );
    assert.ok(
      errors.some((e) => e.includes('unknown key "bogus_compose_key"')),
      `expected embedded CORAL_CONFIG error, got: ${errors}`,
    );
  });
});

test('coverage check is bidirectional for MCP tools, table-scoped config.toml keys, and Enterprise features', () => {
  const surface = extractSourceSurface(REPO_ROOT);
  assert.deepEqual(surface.configKeysByTable['auth.provisioning'], [
    'mode',
    'token_env',
    'link_by',
    'allow_owner_invitations',
  ]);
  assert.ok(
    surface.eeFeatures.includes('SCIM_PROVISIONING'),
    `expected SCIM_PROVISIONING in eeFeatures, got: ${surface.eeFeatures}`,
  );

  withTempDocs((docsCopy) => {
    const mcpPath = join(docsCopy, 'reference/mcp-tools.mdx');
    writeFileSync(
      mcpPath,
      readFileSync(mcpPath, 'utf8').replace('## `end_task` {#end_task}', '## `stale_tool` {#stale_tool}'),
    );
    const cfgPath = join(docsCopy, 'reference/configuration.mdx');
    writeFileSync(
      cfgPath,
      readFileSync(cfgPath, 'utf8')
        .replace(
          '| `bind` | Bind address and port for Coral\'s gRPC API. | No | `127.0.0.1:0` |',
          '| `stale_grpc_key` | Stale key. | No | `127.0.0.1:0` |',
        )
        .replace('| `link_by` |', '| `stale_provisioning_key` |'),
    );
    const editionsPath = join(docsCopy, 'reference/editions.mdx');
    writeFileSync(
      editionsPath,
      readFileSync(editionsPath, 'utf8').replaceAll('mode = "scim"', 'mode = "removed"'),
    );

    const results = runAllChecks(REPO_ROOT, docsCopy, { baselineUrls: [] });
    assert.ok(
      results.coverage.some((e) => e.includes('missing entry for MCP tool "end_task"')),
      `expected missing MCP entry, got: ${results.coverage}`,
    );
    assert.ok(
      results.coverage.some((e) => e.includes('stale entry "stale_tool"')),
      `expected stale MCP entry, got: ${results.coverage}`,
    );
    assert.ok(
      results.coverage.some((e) => e.includes('missing key "bind" in section #listeners-grpc')),
      `expected table-scoped missing key, got: ${results.coverage}`,
    );
    assert.ok(
      results.coverage.some((e) =>
        e.includes('stale key "stale_grpc_key" in section #listeners-grpc'),
      ),
      `expected stale config key, got: ${results.coverage}`,
    );
    assert.ok(
      results.coverage.some((e) =>
        e.includes('missing key "link_by" in section #auth-provisioning'),
      ),
      `expected missing [auth.provisioning] key, got: ${results.coverage}`,
    );
    assert.ok(
      results.coverage.some((e) =>
        e.includes('stale key "stale_provisioning_key" in section #auth-provisioning'),
      ),
      `expected stale [auth.provisioning] key, got: ${results.coverage}`,
    );
    assert.ok(
      results.coverage.some((e) => e.includes('missing Enterprise Feature "SCIM_PROVISIONING"')),
      `expected missing SCIM_PROVISIONING feature error, got: ${results.coverage}`,
    );
  });

  // Reverse direction: removing an Enterprise Feature from source leaves a stale Editions entry.
  const livePages = collectMdxFiles(DOCS_ROOT).map((filePath) => {
    const content = readFileSync(filePath, 'utf8');
    return {
      filePath,
      route: routeForFile(DOCS_ROOT, filePath),
      content,
      parsed: parseMdx(content),
    };
  });
  const staleSurface = {
    ...surface,
    eeFeatures: surface.eeFeatures.filter((f) => f !== 'SCIM_PROVISIONING'),
  };
  const reverseErrors = checkCoverage(
    REPO_ROOT,
    new Map(livePages.map((p) => [p.route, p])),
    staleSurface,
  );
  assert.ok(
    reverseErrors.some((e) =>
      e.includes('stale Enterprise Feature "SCIM_PROVISIONING" (mode = "scim")'),
    ),
    `expected stale SCIM_PROVISIONING feature error, got: ${reverseErrors}`,
  );
});

test('cross-links check fails on unlinked exports, wrong link targets, and unlinked metrics', () => {
  withTempDocs((docsCopy) => {
    const surface = extractSourceSurface(REPO_ROOT);
    const learnFile = join(docsCopy, 'learn/why-coral.mdx');
    writeFileSync(
      learnFile,
      readFileSync(learnFile, 'utf8') +
        '\nCall `coral.search` directly, watch `coral.run.ended`, or configure `[auth.provisioning]`.\nWrong link: [`coral.emit`](/learn/programs-and-runs#programs).\n',
    );

    const pages = collectMdxFiles(docsCopy).map((filePath) => {
      const content = readFileSync(filePath, 'utf8');
      return {
        filePath,
        route: routeForFile(docsCopy, filePath),
        content,
        parsed: parseMdx(content),
      };
    });
    const errors = checkCrossLinks(REPO_ROOT, pages, surface);
    assert.ok(
      errors.some((e) => e.includes('unlinked export `coral.search`')),
      `expected unlinked export error, got: ${errors}`,
    );
    assert.ok(
      errors.some((e) => e.includes('unlinked export `coral.run.ended`')),
      `expected unlinked metric error, got: ${errors}`,
    );
    assert.ok(
      errors.some((e) => e.includes('unlinked export `[auth.provisioning]`')),
      `expected unlinked [auth.provisioning] error, got: ${errors}`,
    );
    assert.ok(
      errors.some((e) => e.includes('export `coral.emit` links to "/learn/programs-and-runs#programs"')),
      `expected wrong link target error, got: ${errors}`,
    );
  });
});

test('links check fails on broken pages, broken anchors, and anchor aliases inside <Tab>', () => {
  withTempDocs((docsCopy) => {
    const docsJson = JSON.parse(readFileSync(join(docsCopy, 'docs.json'), 'utf8'));
    const file = join(docsCopy, 'learn/why-coral.mdx');
    writeFileSync(
      file,
      readFileSync(file, 'utf8') +
        '\nSee [missing](/learn/does-not-exist) and [bad anchor](/learn/custom-tools#no-such-heading).\n<Tabs><Tab title="A">\n<div id="inside-tab" />\n</Tab></Tabs>\n',
    );
    const pages = collectMdxFiles(docsCopy).map((filePath) => {
      const content = readFileSync(filePath, 'utf8');
      return {
        filePath,
        route: routeForFile(docsCopy, filePath),
        content,
        parsed: parseMdx(content),
      };
    });
    const pagesByRoute = new Map(pages.map((p) => [p.route, p]));
    const errors = checkLinks(REPO_ROOT, docsCopy, pages, pagesByRoute, docsJson);
    assert.ok(
      errors.some((e) => e.includes('/learn/does-not-exist')),
      `expected broken page, got: ${errors}`,
    );
    assert.ok(
      errors.some((e) => e.includes('#no-such-heading')),
      `expected broken anchor, got: ${errors}`,
    );
    assert.ok(
      errors.some((e) => e.includes('anchor alias "#inside-tab" sits inside a <Tab>')),
      `expected <Tab> alias error, got: ${errors}`,
    );
  });
});

test('redirects check fails when a baseline page or anchor disappears without redirect or alias', () => {
  withTempDocs((docsCopy) => {
    const docsJson = JSON.parse(readFileSync(join(docsCopy, 'docs.json'), 'utf8'));
    const pages = collectMdxFiles(docsCopy).map((filePath) => {
      const content = readFileSync(filePath, 'utf8');
      return {
        filePath,
        route: routeForFile(docsCopy, filePath),
        content,
        parsed: parseMdx(content),
      };
    });
    const pagesByRoute = new Map(pages.map((p) => [p.route, p]));
    const baseline = [
      ...buildUrlList(pages),
      '/removed-page-without-redirect',
      '/learn/why-coral#removed-anchor-without-alias',
    ];
    const errors = checkRedirects(REPO_ROOT, docsCopy, pages, pagesByRoute, docsJson, baseline);
    assert.ok(
      errors.some((e) => e.includes('removed page "/removed-page-without-redirect"')),
      `expected missing redirect error, got: ${errors}`,
    );
    assert.ok(
      errors.some((e) =>
        e.includes('removed anchor "/learn/why-coral#removed-anchor-without-alias"'),
      ),
      `expected missing anchor alias error, got: ${errors}`,
    );
  });
});

test('all pre-restructure public pages and live-page anchors are preserved', () => {
  const docsJson = JSON.parse(readFileSync(join(DOCS_ROOT, 'docs.json'), 'utf8'));
  const pages = collectMdxFiles(DOCS_ROOT).map((filePath) => {
    const content = readFileSync(filePath, 'utf8');
    return {
      filePath,
      route: routeForFile(DOCS_ROOT, filePath),
      content,
      parsed: parseMdx(content),
    };
  });
  const pagesByRoute = new Map(pages.map((p) => [p.route, p]));
  const redirectSources = new Set((docsJson.redirects ?? []).map((r) => r.source));

  const preRestructureRoutes = [
    '/',
    '/examples/custom-tools',
    '/getting-started/install-locally',
    '/getting-started/installation',
    '/getting-started/quickstart',
    '/getting-started/self-host',
    '/getting-started/self-host/aws-marketplace',
    '/getting-started/self-host/docker-compose',
    '/getting-started/self-host/kubernetes',
    '/guides/concepts',
    '/guides/connect-an-identity-provider',
    '/guides/notifications',
    '/guides/permissions',
    '/guides/providers',
    '/guides/providers/aws',
    '/guides/providers/databases',
    '/guides/providers/slack',
    '/guides/query-databases',
    '/guides/saml-sign-in',
    '/guides/self-host-with-docker',
    '/legal',
    '/legal/cla-corporate',
    '/reference/configuration',
    '/reference/editions',
  ];

  for (const route of preRestructureRoutes) {
    assert.ok(
      pagesByRoute.has(route) || redirectSources.has(route),
      `pre-restructure URL "${route}" must remain live or have a redirect in docs.json`,
    );
  }

  const preRestructureAnchors = [
    '/#get-started',
    '/#quick-links',
    '/guides/connect-an-identity-provider#before-you-move-from-built-in-sign-in',
    '/guides/connect-an-identity-provider#sign-in-with-oidc',
    '/guides/connect-an-identity-provider#sign-in-with-saml',
    '/guides/connect-an-identity-provider#first-sign-in-after-the-move',
    '/guides/connect-an-identity-provider#rotate-signing-certificates',
    '/guides/connect-an-identity-provider#troubleshooting-saml',
    '/guides/connect-an-identity-provider#refusal-codes',
    '/guides/connect-an-identity-provider#common-issues',
    '/guides/providers/aws#before-you-start',
    '/guides/providers/aws#set-up-the-bridge',
    '/guides/providers/aws#check-the-connection',
    '/guides/providers/aws#troubleshooting',
    '/guides/providers/databases#run-toolbox',
    '/guides/providers/databases#add-toolbox-to-coral',
    '/guides/providers/databases#query-through-coral',
    '/guides/providers/databases#deploy-with-coral',
    '/guides/providers/databases#local',
    '/guides/providers/databases#docker-compose',
    '/guides/providers/databases#kubernetes',
    '/guides/providers/slack#configuring-your-slack-app-manually',
    '/reference/configuration#secret_stores',
    '/reference/configuration#give-coral-aws-credentials',
    '/reference/configuration#give-the-role-least-privilege',
    '/reference/configuration#limit-what-each-store-can-read',
    '/reference/configuration#allow-coral-to-reach-the-store',
    '/reference/configuration#concurrency-bottlenecks',
    '/reference/configuration#usage-data',
    '/reference/configuration#turn-off-sharing',
    '/reference/editions#compare-the-editions',
    '/reference/editions#turn-on-the-enterprise-edition',
    '/reference/editions#aws-marketplace',
    '/reference/editions#kinds-of-license',
    '/reference/editions#run-without-a-license',
    '/reference/editions#build-coral-from-source',
  ];

  for (const url of preRestructureAnchors) {
    const [route, anchor] = url.split('#');
    const page = pagesByRoute.get(route);
    assert.ok(page, `expected live page ${route}`);
    assert.ok(page.parsed.anchors.has(anchor), `missing pre-restructure anchor ${url}`);
  }
});
