import { createContext, useContext, type ReactNode } from 'react'
import { toolOwner } from '@/lib/call-root'
import type { ProviderView } from '@/views/providers/types'
import { Logo, type LogoIcons } from '@/wax/components/logo'
import { ToolName, type ToolNameProps } from '@/wax/components/tool-name'
import * as styles from './call-tool.css'

/** A provider of the workspace, as a call under its Call Root names its tool. */
export type ProviderMark = Pick<ProviderView, 'callRoot' | 'displayName' | 'icons'>

/** The workspace's providers. Without them, every call names its tool by its full Call Path. */
export const ProviderMarksContext = createContext<readonly ProviderMark[]>([])

/** The provider that owns `callPath`, and the tool path inside it. Null when no provider of
 * the workspace owns it now, as after the provider is removed. */
export function useToolOwner(callPath: string) {
  return toolOwner(callPath, useContext(ProviderMarksContext))
}

/**
 * A call's tool, named one way wherever Reef lists calls: its provider's logo, then the
 * tool's path inside that provider. A call whose provider is gone shows its full Call Path.
 * Native titles show the full Call Path unless the caller supplies its own compact summary.
 * Activity keeps summaries compact; open detail to read the full identity.
 */
export function CallTool({
  callPath,
  size,
  showTitle = true,
  children,
}: {
  /** What stands for the tool's name, such as one with a Find's matches marked. */
  children?: ReactNode
  callPath: string
  size?: ToolNameProps['size']
  showTitle?: boolean
}) {
  const owner = useToolOwner(callPath)
  return (
    <ToolName
      size={size}
      title={showTitle ? callPath : undefined}
      provider={
        owner ? { name: owner.provider.displayName, icons: owner.provider.icons } : undefined
      }
    >
      {children ?? owner?.relativePath ?? callPath}
    </ToolName>
  )
}

/** A provider as a panel's heading shows it: by its logo, named for a screen reader. */
export interface CallProvider {
  name: string
  icons?: LogoIcons
}

/** The provider of `callPath` as a heading shows it, while the workspace has that provider. */
export function useCallProvider(callPath: string): CallProvider | null {
  const owner = useToolOwner(callPath)
  return owner ? { name: owner.provider.displayName, icons: owner.provider.icons } : null
}

/** A call's title in a panel's heading: its provider's logo, then its full Call Path. */
export function CallTitle({ callPath, provider }: { callPath: string; provider: CallProvider }) {
  return (
    <span className={styles.title}>
      <span role="img" aria-label={provider.name} className={styles.logo}>
        <Logo name={provider.name} icons={provider.icons} size="20" />
      </span>
      {callPath}
    </span>
  )
}
