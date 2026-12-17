import { createContext, useEffect, useId, useRef, useState } from 'react'
import { useFetcher } from 'react-router'

import { Banner, Button, Dialog, Inputs, Typography } from '@/wax/components'
import type { ButtonSize, ButtonVariant } from '@/wax/components/button/button.css'
import type { PickerOption } from '@/wax/components/picker'

import type { ActionResult, FormContext } from './types'
import * as styles from './management.css'

/** The app shell's form context, for controls that sit outside any one page's loader. */
export const ShellFormContext = createContext<FormContext | undefined>(undefined)

export function NameInput({ label, defaultValue }: { label: string; defaultValue?: string }) {
  const id = useId()
  return (
    <div className={styles.field}>
      <Typography.BodySmallStrong as="label" htmlFor={id}>
        {label}
      </Typography.BodySmallStrong>
      <Inputs.TextInput
        id={id}
        name="displayName"
        defaultValue={defaultValue}
        required
        maxLength={256}
      />
    </div>
  )
}

export function Fields({
  form,
  intent,
  etag,
  name,
}: {
  form: FormContext
  intent: string
  etag?: string
  name?: string
}) {
  return (
    <>
      <input type="hidden" name="csrf" value={form.csrf} />
      <input type="hidden" name="requestId" value={form.requestId} />
      <input type="hidden" name="intent" value={intent} />
      {etag && <input type="hidden" name="etag" value={etag} />}
      {name && <input type="hidden" name="name" value={name} />}
    </>
  )
}

export const ROLE_OPTIONS: readonly PickerOption<'member' | 'owner'>[] = [
  { value: 'member', label: 'Member' },
  { value: 'owner', label: 'Owner' },
]

interface ActionDialogProps {
  title: string
  description?: string
  submit?: string
  form: FormContext
  intent: string
  action?: string
  etag?: string
  name?: string
  children?: React.ReactNode
  disabled?: boolean
  destructive?: boolean
  primary?: boolean
  open?: boolean
  onOpenChange?: (open: boolean) => void
  onSuccess?: (result: ActionResult) => void
  onError?: (result: ActionResult) => void
  size?: Dialog.PopupSize
  /** The size of the button that opens the dialog. */
  triggerSize?: ButtonSize
  /** Overrides the opening button's look, as for a destructive action repeated down a list. */
  triggerVariant?: ButtonVariant
  finalFocus?: Dialog.PopupProps['finalFocus']
  /**
   * Asks again in a stacked dialog before the form submits, as for a change that
   * takes something away. Its button submits the form.
   */
  confirm?: ConfirmProps | null
}

interface ConfirmProps {
  title: string
  description: string
  submit: string
  /** Shows below the description, such as the people the question is about. */
  children?: React.ReactNode
  /** Asks without a warning: the submit button is primary, not destructive. */
  primary?: boolean
}

export function ActionDialog(props: ActionDialogProps) {
  const [localOpen, setLocalOpen] = useState(false)
  const [pending, setPending] = useState(false)
  const open = props.open ?? localOpen
  const setOpen = props.onOpenChange ?? setLocalOpen
  return (
    <Dialog.Root
      open={open}
      onOpenChange={(next) => {
        if (!pending) setOpen(next)
      }}
    >
      {props.open === undefined && (
        <Dialog.Trigger
          render={
            <Button.Container
              disabled={props.disabled}
              size={props.triggerSize}
              variant={
                props.triggerVariant ??
                (props.destructive ? 'destructive' : props.primary ? 'primary' : 'secondary')
              }
            />
          }
        >
          <Button.Text>{props.title}</Button.Text>
        </Dialog.Trigger>
      )}
      {open && (
        <Dialog.Portal>
          <Dialog.Backdrop />
          <Dialog.Popup finalFocus={props.finalFocus} size={props.size}>
            <ActionDialogContent
              {...props}
              onPendingChange={setPending}
              onCancel={() => setOpen(false)}
              onSuccess={(result) => {
                props.onSuccess?.(result)
                setOpen(false)
              }}
            />
          </Dialog.Popup>
        </Dialog.Portal>
      )}
    </Dialog.Root>
  )
}

/**
 * The form body inside a dialog popup: freezes its form context on open, shows
 * errors while the page reloads, and calls `onSuccess` once the page behind is current.
 */
export function ActionDialogContent({
  onCancel,
  onPendingChange,
  onSuccess,
  onError,
  validateSuccess,
  ...props
}: ActionDialogProps & {
  onCancel: () => void
  onPendingChange: (pending: boolean) => void
  /** Returns an error message when a settled non-error response is incomplete. */
  validateSuccess?: (result: ActionResult) => string | null
}) {
  const fetcher = useFetcher<ActionResult>()
  const formId = useId()
  const pending = fetcher.state !== 'idle'
  const [confirming, setConfirming] = useState(false)
  // The result before you confirmed, so a new error closes the stacked dialog and shows
  // in the dialog behind, beside what you chose.
  const [beforeConfirm, setBeforeConfirm] = useState<ActionResult | undefined>(undefined)
  const confirmOpen =
    confirming && (pending || !fetcher.data?.error || fetcher.data === beforeConfirm)
  const [submission] = useState({ form: props.form, etag: props.etag, name: props.name })
  const handled = useRef<ActionResult | undefined>(undefined)
  const validationError =
    fetcher.data && !fetcher.data.error && !pending
      ? (validateSuccess?.(fetcher.data) ?? null)
      : null
  const error = fetcher.data?.error ?? validationError
  // A question that goes away, as when you remove everyone it asks about,
  // closes; it does not open again by itself when it comes back.
  const asks = Boolean(props.confirm)
  const [asked, setAsked] = useState(asks)
  if (asks !== asked) {
    setAsked(asks)
    if (!asks) setConfirming(false)
  }
  useEffect(() => {
    onPendingChange(pending)
    return () => onPendingChange(false)
  }, [pending, onPendingChange])
  useEffect(() => {
    if (!fetcher.data || handled.current === fetcher.data) return
    // An error shows while the page reloads, so act on it then: waiting would
    // undo what the person changes in the meantime. Success closes the dialog
    // only once the page behind it is current.
    if (fetcher.data.error ? fetcher.state === 'submitting' : pending) return
    handled.current = fetcher.data
    if (fetcher.data.error) {
      onError?.(fetcher.data)
      return
    }
    if (validateSuccess?.(fetcher.data)) return
    onSuccess?.(fetcher.data)
  }, [pending, fetcher.state, fetcher.data, validateSuccess, onSuccess, onError])
  return (
    <>
      <Dialog.Title>{props.title}</Dialog.Title>
      {props.description && <Dialog.Description>{props.description}</Dialog.Description>}
      <fetcher.Form
        id={formId}
        method="post"
        action={props.action}
        className={styles.stack}
        aria-busy={pending}
        onSubmit={(event) => {
          if (pending || props.disabled) event.preventDefault()
          else if (props.confirm && !confirmOpen) {
            event.preventDefault()
            setBeforeConfirm(fetcher.data)
            setConfirming(true)
          }
        }}
      >
        <Fields
          form={submission.form}
          intent={props.intent}
          name={submission.name}
          etag={submission.etag}
        />
        {props.children}
        {error && (
          <Banner variant={fetcher.data?.error && fetcher.data.warning ? 'warning' : 'error'}>
            {error}
          </Banner>
        )}
        <Dialog.Actions>
          <Button.TextButton
            type="button"
            variant="secondary"
            disabled={pending}
            onClick={onCancel}
          >
            Cancel
          </Button.TextButton>
          <Button.TextButton
            type="submit"
            variant={props.destructive ? 'destructive' : 'primary'}
            disabled={pending || props.disabled}
            busy={pending}
          >
            {props.submit ?? props.title}
          </Button.TextButton>
        </Dialog.Actions>
      </fetcher.Form>
      {props.confirm && (
        <Dialog.Root
          open={confirmOpen}
          onOpenChange={(next) => {
            if (!pending) setConfirming(next)
          }}
        >
          <Dialog.Portal>
            <Dialog.Popup>
              <Dialog.Title>{props.confirm.title}</Dialog.Title>
              <Dialog.Description>{props.confirm.description}</Dialog.Description>
              {props.confirm.children}
              <Dialog.Actions>
                <Button.TextButton
                  type="button"
                  variant="secondary"
                  disabled={pending}
                  onClick={() => setConfirming(false)}
                >
                  Cancel
                </Button.TextButton>
                <Button.TextButton
                  type="submit"
                  form={formId}
                  variant={props.confirm.primary ? 'primary' : 'destructive'}
                  disabled={pending}
                  busy={pending}
                >
                  {props.confirm.submit}
                </Button.TextButton>
              </Dialog.Actions>
            </Dialog.Popup>
          </Dialog.Portal>
        </Dialog.Root>
      )}
    </>
  )
}

/** An error stays on the page; a success shows in the page itself. */
export function ActionNotice({ result }: { result?: ActionResult }) {
  return result?.error ? <Banner variant="error">{result.error}</Banner> : null
}
