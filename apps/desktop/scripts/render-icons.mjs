// Regenerate Desktop's flat icons and Reef's web app icons from Reef's app
// icon, and Reef's favicon.ico from its favicon, with electron-builder's own
// icon converter. Run `npm run icons` in apps/desktop after changing either.
import { runIconsTool } from 'app-builder-lib/out/toolsets/icons.js'
import { copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

const desktopRoot = resolve(import.meta.dirname, '..')
const directory = join(desktopRoot, 'resources', 'icons')
const reefPublic = join(desktopRoot, '..', 'reef', 'public')
const source = await readFile(join(reefPublic, 'app-icon.svg'), 'utf8')
// Reef's app icon places its 20-unit mark at 16 of the tile's 32 units, centered.
const placement = 'translate(8 8) scale(0.8)'
if (!source.includes(placement))
  throw new Error(`Reef's app icon no longer places its mark with ${placement}; update this script`)
// Enlarge the mark by 35% around the tile's center without changing the tile.
const favicon = source.replace(placement, 'translate(5.2 5.2) scale(1.08)')
// The macOS menu bar takes a template image: the mark alone, in black on a
// transparent ground, which macOS tints for a light or dark menu bar. The
// image is as tall as the menu bar, 24 points, and the mark fills 19 of them,
// as the system's own items do.
const trayTemplate = favicon
  .replace(/\s*<rect[^>]*\/>/, '')
  .replace('translate(5.2 5.2) scale(1.08)', 'translate(3.33 3.33) scale(1.2667)')
  .replace('fill="#111111"', 'fill="#000000"')
// A Home Screen crops a web app's icon to its own shape, so the tile fills the
// square. A maskable icon keeps only the middle 80%, so it keeps the smaller
// mark of the app icon.
const square = (svg) => svg.replace(' rx="6"', '')
if (square(source) === source)
  throw new Error('Reef\'s app icon no longer rounds its tile with rx="6"; update this script')
const macArtwork = (svg) =>
  svg
    .replace(
      /<svg[^>]*>/,
      '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1024 1024" fill="none">\n  <g transform="translate(112 112) scale(25)">',
    )
    .replace('</svg>', '  </g>\n</svg>')
// Reef's favicon.ico serves browsers that cannot show favicon.svg. An ICO cannot
// follow the color scheme, so it drops the SVG's style and keeps the light mark.
const reefFavicon = (await readFile(join(reefPublic, 'favicon.svg'), 'utf8'))
  .replace(/\s*<style>.*<\/style>/, '')
  .replace('<path', '<path fill="#000000"')

const scratch = await mkdtemp(join(tmpdir(), 'coral-icons-'))
try {
  const flat = join(scratch, 'icon')
  await mkdir(flat)
  const flatInput = join(flat, 'source.svg')
  await writeFile(flatInput, favicon)
  await runIconsTool({ inputFile: flatInput, outputFormat: 'set', outDir: flat })
  await runIconsTool({ inputFile: flatInput, outputFormat: 'ico', outDir: flat })
  await copyFile(join(flat, '512x512.png'), join(directory, 'icon.png'))
  await copyFile(join(flat, 'icon.ico'), join(directory, 'icon.ico'))

  const mac = join(scratch, 'icon-mac')
  await mkdir(mac)
  const macInput = join(mac, 'source.svg')
  await writeFile(macInput, macArtwork(favicon))
  await runIconsTool({ inputFile: macInput, outputFormat: 'icns', outDir: mac })
  await copyFile(join(mac, 'icon.icns'), join(directory, 'icon.icns'))
  const tray = join(scratch, 'tray')
  await mkdir(tray)
  const inputFile = join(tray, 'source.svg')
  await writeFile(inputFile, trayTemplate)
  await runIconsTool({ inputFile, outputFormat: 'set', outDir: tray })
  // Electron reads the `Template` suffix, and `@2x` for Retina displays.
  await copyFile(join(tray, '24x24.png'), join(directory, 'trayTemplate.png'))
  await copyFile(join(tray, '48x48.png'), join(directory, 'trayTemplate@2x.png'))
  for (const [name, artwork] of [
    ['icon-512.png', square(favicon)],
    ['icon-maskable-512.png', square(source)],
  ]) {
    const web = join(scratch, name)
    await mkdir(web)
    await writeFile(join(web, 'source.svg'), artwork)
    await runIconsTool({ inputFile: join(web, 'source.svg'), outputFormat: 'set', outDir: web })
    await copyFile(join(web, '512x512.png'), join(reefPublic, name))
  }
  const legacy = join(scratch, 'favicon')
  await mkdir(legacy)
  await writeFile(join(legacy, 'source.svg'), reefFavicon)
  await runIconsTool({ inputFile: join(legacy, 'source.svg'), outputFormat: 'ico', outDir: legacy })
  await copyFile(join(legacy, 'icon.ico'), join(reefPublic, 'favicon.ico'))
} finally {
  await rm(scratch, { recursive: true, force: true })
}
