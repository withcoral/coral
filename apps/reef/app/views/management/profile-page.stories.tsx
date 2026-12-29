import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { userEvent, within } from 'storybook/test'
import { dismissAllToasts, ToastContainer } from '@/wax/components/toast'
import { ProfilePage, type ProfilePageProps } from './profile-page'

const form = { csrf: 'storybook-csrf', requestId: 'storybook-request' }

const clearToasts = () => {
  dismissAllToasts()
  return () => dismissAllToasts()
}

const meta = {
  title: 'Management/Profile',
  component: ProfilePage,
  parameters: { layout: 'fullscreen' },
  args: {
    displayName: 'Ada Lovelace',
    email: 'ada@example.test',
    form,
  } satisfies ProfilePageProps,
  decorators: [
    (Story, context) => {
      const Stub = createRoutesStub([
        {
          path: '*',
          Component: () => (
            <>
              <Story />
              <ToastContainer />
            </>
          ),
          action: async () =>
            context.parameters.actionResult ?? {
              error: null,
              message: 'Name saved.',
            },
        },
      ])
      return <Stub initialEntries={['/profile']} />
    },
  ],
} satisfies Meta<typeof ProfilePage>

export default meta
type Story = StoryObj<typeof meta>

export const Default: Story = {}

export const EmptyName: Story = {
  args: { displayName: '', email: 'invited@example.test' },
}

export const DirectoryManaged: Story = {
  args: {
    canChangeProfileName: false,
    displayName: 'Ada Lovelace',
    email: 'ada@example.test',
  },
}

export const PasswordTicketError: Story = {
  args: {
    result: {
      error: 'You cannot open the password page right now. Try again.',
    },
  },
}

// Visual state of an inline name refusal; behavior is tested in profile-page.test.tsx.
export const NameRefusal: Story = {
  beforeEach: clearToasts,
  parameters: {
    actionResult: {
      error: 'Your sign-in settings do not allow this action. Reload the page.',
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const input = canvas.getByRole('textbox', { name: 'Name' })
    await userEvent.clear(input)
    await userEvent.type(input, 'Grace Hopper')
    await userEvent.click(canvas.getByRole('button', { name: 'Save' }))
    await canvas.findByRole('alert')
  },
}

export const Dark: Story = { globals: { backgrounds: { value: 'dark' } } }
export const Light: Story = { globals: { backgrounds: { value: 'light' } } }
export const Narrow: Story = {
  globals: { viewport: { value: 'mobile2' } },
  parameters: { chromatic: { viewports: [390] } },
}
