import type { RefObject } from 'react'
import { ActionDialog, NameInput } from './forms'
import type { FormContext } from './types'

/**
 * Creates a Workspace and opens it. Its creator becomes its first owner.
 * Without `open`, it shows its own Create workspace button.
 */
export function CreateWorkspaceDialog({
  open,
  onOpenChange,
  finalFocus,
  primary,
  form,
}: {
  open?: boolean
  onOpenChange?: (open: boolean) => void
  /** The control that opened the dialog, which takes focus when it closes. */
  finalFocus?: RefObject<HTMLElement | null>
  /** Gives its own button the primary look, as the one action of an empty page. */
  primary?: boolean
  form: FormContext
}) {
  return (
    <ActionDialog
      open={open}
      onOpenChange={onOpenChange}
      finalFocus={finalFocus}
      primary={primary}
      title="Create workspace"
      description="Create a workspace to manage providers and run programs. You become its first owner."
      form={form}
      intent="createWorkspace"
      action="/workspaces"
    >
      <NameInput label="Workspace name" />
    </ActionDialog>
  )
}
