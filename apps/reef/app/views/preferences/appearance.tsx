import { useSyncExternalStore } from 'react'
import { SettingsGroup } from '@/components/settings/settings-page'
import { Section } from '@/views/management/layout'
import { Radio } from '@/wax/components'
import { CoralMark } from '@/wax/components/brand/brand-art'
import { getThemeClass, useTheme } from '@/wax/theme/theme-provider'
import { theme } from '@/wax/theme/theme.css'
import * as styles from './preferences.css'

const options = [
  { value: 'system', label: 'System' },
  { value: 'light', label: 'Light' },
  { value: 'dark', label: 'Dark' },
] as const

// useTheme subscribes to changes. The server cannot read the browser's saved
// choice, so hydrate the radios with the same selection the server rendered.
const noSubscription = () => () => {}

export function Appearance() {
  return (
    <SettingsGroup title="Appearance" description="Choose how Coral looks in this browser.">
      <Theme />
    </SettingsGroup>
  )
}

function Theme() {
  const { themePreference, setTheme } = useTheme()
  const selected = useSyncExternalStore(
    noSubscription,
    () => themePreference,
    () => 'system' as const,
  )
  return (
    <Section title="Theme" level={3} description="To match your device's theme, choose System.">
      <Radio.Group<typeof themePreference>
        aria-label="Theme"
        layout="columns"
        value={selected}
        onValueChange={setTheme}
        className={styles.choices}
      >
        {options.map(({ value, label }) => (
          <Radio.Item key={value} value={value} className={styles.choice}>
            <span className={styles.preview} aria-hidden>
              {value !== 'dark' && <WorkspacePreview scheme="light" />}
              {value !== 'light' && <WorkspacePreview scheme="dark" />}
            </span>
            {label}
          </Radio.Item>
        ))}
      </Radio.Group>
    </Section>
  )
}

// Each miniature uses the workspace's own palette, regardless of the active theme.
function WorkspacePreview({ scheme }: { scheme: 'light' | 'dark' }) {
  return (
    <span className={`${styles.screen} ${getThemeClass(scheme)}`}>
      <svg
        width="100%"
        height="100%"
        viewBox="0 0 220 104"
        preserveAspectRatio="none"
        fill="currentColor"
      >
        <rect width="63" height="104" fill={theme.surface.main} />
        <rect x="22" y="12" width="23" height="4" rx="2" opacity=".8" />
        <rect x="6" y="43" width="51" height="12" rx="3" fill={theme.sidebar.button.selected} />
        {[30, 25, 21, 28].map((width, i) => (
          <g key={width} transform={`translate(11 ${31 + i * 16})`} opacity={i === 1 ? 0.7 : 0.29}>
            <rect width="5" height="5" rx="1.5" />
            <rect x="9" y="1" width={width} height="3" rx="1.5" />
          </g>
        ))}
        <rect x="76" y="14" width="39" height="5" rx="2.5" opacity=".75" />
        <rect x="177" y="12" width="29" height="9" rx="3" fill={theme.button.primary.default} />
        <rect
          x="76"
          y="32"
          width="130"
          height="61"
          rx="6"
          fill={theme.surface.card}
          stroke={theme.stroke.floating}
        />
        {[49, 66, 39].map((width, i) => (
          <g key={width} transform={`translate(87 ${43 + i * 19})`}>
            <circle r="3" fill={i === 1 ? theme.chart.amber.fill : theme.chart.green.fill} />
            <rect x="9" y="-2" width={width} height="4" rx="2" opacity=".35" />
            <rect x="92" y="-2" width="17" height="4" rx="2" opacity=".15" />
          </g>
        ))}
      </svg>
      <CoralMark className={styles.mark} />
    </span>
  )
}
