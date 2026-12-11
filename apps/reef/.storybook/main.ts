// This file has been automatically migrated to valid ESM format by Storybook.
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

import { mergeConfig, type PluginOption } from 'vite'
import type { StorybookConfig } from '@storybook/react-vite'

const __dirname = dirname(fileURLToPath(import.meta.url))

const config: StorybookConfig = {
  stories: [
    '../app/wax/**/*.stories.@(js|jsx|mjs|ts|tsx)',
    '../app/components/**/*.stories.@(js|jsx|mjs|ts|tsx)',
    '../app/views/**/*.stories.@(js|jsx|mjs|ts|tsx)',
  ],
  addons: [
    '@chromatic-com/storybook',
    '@storybook/addon-docs',
    '@storybook/addon-a11y',
    '@storybook/addon-vitest',
  ],
  framework: {
    name: '@storybook/react-vite',
    options: {},
  },
  // Controls and the Docs args table read each component's props through
  // react-docgen. Storybook 11's own docgen needs the compiler API that
  // TypeScript 7 does not have.
  features: { docgenServer: false },
  typescript: { reactDocgen: 'react-docgen' },
  viteFinal: (config) => {
    const flattenPlugins = (plugins: PluginOption[] = []): PluginOption[] =>
      plugins.flatMap((plugin) => (Array.isArray(plugin) ? flattenPlugins(plugin) : [plugin]))

    config.plugins = flattenPlugins(config.plugins as PluginOption[]).filter((plugin) => {
      const name =
        typeof plugin === 'object' && plugin && !Array.isArray(plugin) && 'name' in plugin
          ? plugin.name
          : undefined
      // React Router's framework-mode Vite plugins require the React Router dev/build
      // runtime and fail inside Storybook's separate Vite preview server. Storybook only
      // needs React + the Wax styling plugin, which comes from vite.config.ts. Don't add
      // a second vanilla-extract plugin: each one starts a hidden Vite server that binds
      // port 24678, so two of them clash.
      return typeof name !== 'string' || !name.startsWith('react-router')
    })

    config.resolve ??= {}
    const existingAliases = Array.isArray(config.resolve.alias)
      ? config.resolve.alias
      : Object.entries(config.resolve.alias ?? {}).map(([find, replacement]) => ({
          find,
          replacement,
        }))

    config.resolve.alias = [
      // Use array format to ensure specific aliases are matched first.
      { find: '@', replacement: resolve(__dirname, '../app') },
      { find: '~', replacement: resolve(__dirname, '../app') },
      ...existingAliases,
    ]

    config.optimizeDeps ??= {}
    const existingOptimizeIncludes = config.optimizeDeps.include ?? []
    config.optimizeDeps.include = [
      ...new Set([
        ...existingOptimizeIncludes,
        '@bufbuild/protobuf',
        '@bufbuild/protobuf/codegenv2',
      ]),
    ]

    // `build-storybook` writes storybook-static inside the watched folder, so
    // each build would reload the open Storybook tab. Set it here: Storybook
    // replaces the `server` options from vite.config.ts.
    return mergeConfig(config, { server: { watch: { ignored: ['**/storybook-static/**'] } } })
  },
}
export default config
