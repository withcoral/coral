import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState } from 'react'
import { expect, userEvent, waitFor, within } from 'storybook/test'
import { CodeBlock } from './code-block'
import { PrettyCodeBlock, usePrettySource } from './pretty-source'

const meta = {
  title: 'Wax/CodeBlock',
  component: CodeBlock,
  args: { value: '{"assignee":"me","limit":50,"fields":["id","title","state"]}', format: 'json' },
} satisfies Meta<typeof CodeBlock>
export default meta
type Story = StoryObj<typeof meta>
export const Json: Story = {
  play: async ({ canvasElement }) => {
    await expect(within(canvasElement).getByText(/"assignee"/).textContent).toBe(`{
  "assignee": "me",
  "limit": 50,
  "fields": ["id", "title", "state"]
}`)
  },
}
export const ExactNumbersAndEmbeddedText: Story = {
  args: {
    value: String.raw`{"id":9007199254740993,"content":[{"type":"text","text":"{\"id\":9007199254740993}"}]}`,
  },
}
export const Source: Story = {
  args: {
    format: 'text',
    value: 'const result = await coral.providers.billing.listInvoices({});\nreturn result;',
  },
}
export const TypeScript: Story = {
  args: {
    format: 'typescript',
    framed: true,
    value: `type Input = { days?: number; assignee?: string };

const DAY_MS = 24 * 60 * 60 * 1000;

/** Open issues nobody has updated in \`days\` days, oldest first. */
export default async function staleIssues(input: Input = {}): Promise<Issue[]> {
  const cutoff = new Date(Date.now() - (input.days ?? 14) * DAY_MS);
  const { data } = await coral.providers.linear.listIssues({ assignee: input.assignee ?? "me" });
  return data.issues.filter((issue: Issue) => new Date(issue.updatedAt) < cutoff);
}`,
  },
}
/** A long value stays open, grows to `maxLines`, then scrolls inside the block. */
export const Capped: Story = {
  args: {
    format: 'typescript',
    framed: true,
    maxLines: 8,
    value: Array.from(
      { length: 40 },
      (_, index) =>
        `type Field${index} = { "id": number; "name": string; "created_at": string | null; "labels": Array<string>; "url": string };`,
    ).join('\n'),
  },
}
export const FramedWrapped: Story = {
  args: {
    format: 'typescript',
    framed: true,
    wrap: true,
    value:
      'merge(input: { body?: PutReposOwnerRepoPullsPull_numberMergeBodyInput; owner: string; pull_number: number; repo: string }): Promise<{ data: PullRequestMergeResult }>',
  },
}
/** A capped block keeps `wrap`: one long line wraps instead of scrolling sideways. */
export const CappedWrapped: Story = {
  args: { ...FramedWrapped.args, maxLines: 8 },
  play: async ({ canvasElement }) => {
    const block = canvasElement.querySelector('pre')!
    await expect(getComputedStyle(block).whiteSpace).toBe('pre-wrap')
    await expect(block.scrollWidth).toBeLessThanOrEqual(block.clientWidth)
  },
}
export const Empty: Story = { args: { value: '{}' } }
export const Framed: Story = {
  args: { format: 'text', framed: true, value: 'dd-api-key: ‹API key›\nx-api-version: 2024-01' },
}
/** The copy button sits in the frame beside the code, which scrolls sideways without running under it. */
export const Copyable: Story = {
  args: {
    format: 'text',
    value:
      'claude mcp add --transport http coral https://coral.example.com/workspaces/demo/mcp --header "Authorization: Bearer ••••••••••••"',
    copy: { text: 'storybook-only-command', label: 'Copy command' },
  },
  play: async ({ canvasElement }) => {
    await expect(within(canvasElement).getByRole('button', { name: 'Copy command' })).toBeVisible()
  },
}

const SAVED_TOOL =
  'const args={owner:"withcoral",repo:"coral",state:"open",labels:["bug","ui"],perPage:50};export default async function openBugs(){return await coral.providers.github.issues.listForRepo(args)}'

function Fitted() {
  const [box, setBox] = useState(380)
  const view = usePrettySource(SAVED_TOOL)
  return (
    <>
      <button onClick={() => setBox(1100)}>Widen</button>
      <div style={{ width: box }}>
        <PrettyCodeBlock view={view} />
      </div>
    </>
  )
}

/** The formatted source is printed to the columns the box shows, and again when the box widens. */
export const PrettySourceFitsItsBox: Story = {
  render: () => <Fitted />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await waitFor(() =>
      expect(canvas.getByRole('button', { name: 'Pretty-print source' })).toHaveAttribute(
        'aria-pressed',
        'true',
      ),
    )
    // A 380px box shows about 45 columns, so the object literal breaks over lines.
    const lines = () => canvasElement.querySelector('pre')!.textContent!.split('\n').length
    await waitFor(() => expect(lines()).toBeGreaterThan(8))
    const narrow = lines()
    await userEvent.click(canvas.getByRole('button', { name: 'Widen' }))
    // Pending shows the one-line original, so the formatted view must hold together with fewer lines.
    await waitFor(() => {
      expect(canvas.getByRole('button', { name: 'Pretty-print source' })).toHaveAttribute(
        'aria-pressed',
        'true',
      )
      expect(lines()).toBeGreaterThan(1)
      expect(lines()).toBeLessThan(narrow)
    })
  },
}

function WithHeading() {
  const view = usePrettySource(SAVED_TOOL)
  return (
    <div style={{ width: 600 }}>
      <PrettyCodeBlock view={view} heading={<h4>Source</h4>} />
    </div>
  )
}

/** The button sits on the heading's row, centred on it and at the right edge of the code box. */
export const PrettyButtonAlignsWithHeading: Story = {
  render: () => <WithHeading />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const button = await canvas.findByRole('button', { name: /source/i })
    const heading = canvas.getByRole('heading', { name: 'Source' })
    const centre = (element: Element) => {
      const box = element.getBoundingClientRect()
      return box.top + box.height / 2
    }
    await expect(Math.abs(centre(button) - centre(heading))).toBeLessThan(2)
    const frame = canvasElement.querySelector('pre')!.getBoundingClientRect()
    await expect(Math.abs(button.getBoundingClientRect().right - frame.right)).toBeLessThan(2)
  },
}
