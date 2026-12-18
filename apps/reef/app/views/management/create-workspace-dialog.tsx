import type { RefObject } from 'react'
import { ActionDialog, NameInput } from './forms'
import type { FormContext } from './types'

/** Creates a Workspace and opens it. Its creator becomes its first owner. */
export function CreateWorkspaceDialog({
  open,
  onOpenChange,
  finalFocus,
  form,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  /** The control that opened the dialog, which takes focus when it closes. */
  finalFocus?: RefObject<HTMLElement | null>
  form: FormContext
}) {
  return (
    <ActionDialog
      open={open}
      onOpenChange={onOpenChange}
      finalFocus={finalFocus}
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
