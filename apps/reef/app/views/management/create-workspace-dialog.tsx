import type { RefObject } from 'react'
import { ActionDialog, NameInput } from './forms'
import type { FormContext } from './types'

type Opening =
  | {
      /** Opened by a control of the caller's, such as a menu item. */
      open: boolean
      onOpenChange: (open: boolean) => void
      /** The control that opened the dialog, which takes focus when it closes. */
      finalFocus?: RefObject<HTMLElement | null>
      primary?: never
    }
  | {
      /** Shows its own Create workspace button, with the primary look when set. */
      primary?: boolean
      open?: never
      onOpenChange?: never
      finalFocus?: never
    }

/**
 * Creates a Workspace and opens it. Its creator becomes its first owner.
 * Either the caller opens it, or it shows its own Create workspace button.
 */
export function CreateWorkspaceDialog({ form, ...opening }: Opening & { form: FormContext }) {
  return (
    <ActionDialog
      {...opening}
      title="Create workspace"
      description="Organize providers and run programs together. You'll start as the workspace owner."
      form={form}
      intent="createWorkspace"
      action="/workspaces"
    >
      <NameInput label="Workspace name" />
    </ActionDialog>
  )
}
