import type { On } from 'claude-code'
import { expect, test } from 'claude-code/testing'

const PANE = {
  plugin: 'issue-worker',
  component: 'Pane',
  requestId: 'issues',
  props: {
    title: 'Issues',
    isFocused: false,
    bodyColumns: 60,
    placement: 'dock',
    scroll: { offset: 0, bodyRows: 40 },
    view: {},
  },
} as const

const open = [
  {
    ref: 'SHOP-1',
    title: 'Checkout is dead',
    status: 'open',
    url: 'https://github.com/me/shop/issues/1',
    filed_by: 'someone',
  },
  { ref: 'SHOP-2', title: 'Wrong currency', status: 'in_progress', claimed_session_id: 'live-1' },
  {
    ref: 'SHOP-3',
    title: 'Guest checkout',
    status: 'awaiting_answer',
    block_question: 'Ask for a phone number?\n[note for the agent]',
  },
  // What WatchTower prints for a GitHub issue whose agent asked something.
  {
    ref: 'SHOP-5',
    title: 'Refund wording',
    status: 'in_progress',
    needs_input: true,
    block_question: 'Hello or Hi?',
    blocked_at: '2026-12-25T14:38:18Z',
  },
]
const closed = [
  { ref: 'SHOP-4', title: 'Typo', status: 'closed', claimed_session_id: 'done-4' },
]
const shop = { queue: 'SHOP', repo_path: '/shop', github_repo: 'me/shop', auto_drain: false }

type Setup = {
  queues?: Record<string, unknown>[]
  visibility?: string
  version?: string
  from?: string
}

// Stands in for `wt`, `gh`, `claude` and the shell; returns every command run.
const machine = (
  on: On,
  { queues = [shop], visibility = 'PRIVATE', version, from }: Setup,
) => {
  const ran: string[] = []
  on('process.run', (_, e) => {
    const line = e.argv.join(' ').replace('/usr/bin/env ', '')
    ran.push(line)
    const answers: [RegExp, string][] = [
      [/^wt --version/, version ?? 'wt 1\nsource: /x/watchtower'],
      [/^wt queue ls/, JSON.stringify(queues)],
      [
        /^wt config -q \S+ --json/,
        JSON.stringify({
          config: { desired_workers: 3, repo_path: '/shop', auto_drain_from: from },
          roles: { builder: { engine: 'codex', model: 'gpt-6.2-sol' } },
        }),
      ],
      [/^wt models/, JSON.stringify({ models: ['gpt-6.2-sol', 'gpt-6.3-astra'] })],
      [/--closed-since/, JSON.stringify({ items: closed })],
      [/^wt ls/, JSON.stringify(open)],
      [/^wt run/, 'RUNNABLE: SHOP-1\n[watchtower] spawned worker w-1'],
      [/^gh repo view/, JSON.stringify({ visibility })],
    ]

    return {
      value: {
        exitCode: 0,
        stdout: answers.find(([pattern]) => pattern.test(line))?.[1] ?? '',
        stderr: '',
        isStdoutTruncated: false,
        isStderrTruncated: false,
      },
    }
  })
  on('session.repo', () => ({
    value: {
      root: '/shop',
      remote: 'https://github.com/me/shop.git',
      internal: false,
      name: null,
    },
  }))
  on('env.get', () => ({ value: '/home/me' }))
  on('ui.open', () => ({ value: { isPlaced: true } }))
  on('ui.toast', () => ({ value: undefined }))

  return ran
}

test('lists the queue, answers, starts a fix, opens a finished session', async ($, on) => {
  const ran = machine(on, {})
  await $.command.run({ command: 'issues', args: '' } as never)
  const ui = await $.ui.mount({ ...PANE, surface: 'desktop' })

  expect((await ui.find({ type: 'Text', text: /Needs you/ }))?.text).toBe('Needs you (2)')
  expect(await ui.find({ type: 'Text', text: /note for the agent/ })).toBe(undefined)
  // A session still being worked on must not be opened: Desktop would copy it.
  expect(await ui.find({ key: 'open-SHOP-2' })).toBe(undefined)

  await ui.input({ key: 'answer-SHOP-3', text: 'No' })
  await ui.press({ key: 'fix-SHOP-1' })
  await ui.press({ key: 'open-SHOP-4' })
  await ui.press({ key: 'auto' })
  expect(ran).toContain('wt answer SHOP-3 No --by human')
  expect(ran).toContain('wt run SHOP-1')
  expect(ran).toContain('claude --desktop --resume done-4')
  expect(ran).toContain('wt config -q SHOP --auto-drain on')
  await ui.unmount()
})

for (const visibility of ['PUBLIC', ''])
  test(`limits automatic fixing to members when visibility is "${visibility}"`, async ($, on) => {
    const ran = machine(on, { visibility, from: 'anyone' })
    await $.command.run({ command: 'issues', args: '' } as never)
    const ui = await $.ui.mount({ ...PANE, surface: 'desktop' })

    await ui.press({ key: 'auto' })
    expect(ran).toContain('wt config -q SHOP --auto-drain on --auto-drain-from maintainers')
    expect(ran).not.toContain('wt config -q SHOP --auto-drain on')
    await ui.unmount()
  })

test('offers the limit when a public repo already takes anyone', async ($, on) => {
  const ran = machine(on, {
    visibility: 'PUBLIC',
    from: 'anyone',
    queues: [{ ...shop, auto_drain: true }],
  })
  await $.command.run({ command: 'issues', args: '' } as never)
  const ui = await $.ui.mount({ ...PANE, surface: 'desktop' })

  await ui.press({ key: 'members-only' })
  expect(ran).toContain('wt config -q SHOP --auto-drain-from maintainers')
  await ui.unmount()
})

for (const visibility of ['PUBLIC', ''])
  test(`hides it from an older WatchTower when visibility is "${visibility}"`, async ($, on) => {
    machine(on, { visibility })
    await $.command.run({ command: 'issues', args: '' } as never)
    const ui = await $.ui.mount({ ...PANE, surface: 'desktop' })

    expect(await ui.find({ key: 'auto' })).toBe(undefined)
    expect((await ui.find({ key: 'fix-SHOP-1' })) === undefined).toBe(false)
    expect((await ui.find({ type: 'Text', text: /update WatchTower/ })) === undefined).toBe(false)
    await ui.unmount()
  })

test('opens the queue with the GitHub issues when a project has several', async ($, on) => {
  const local = { ...shop, queue: 'A-LOCAL-LIST', github_repo: '' }
  const ran = machine(on, { queues: [local, shop] })
  await $.command.run({ command: 'issues', args: '' } as never)

  expect(ran).toContain('wt ls -q SHOP --json')
})

test('sets up without taking over another project’s queue', async ($, on) => {
  const other = { ...shop, repo_path: '/elsewhere/shop', github_repo: 'them/shop' }
  const ran = machine(on, { queues: [other] })
  await $.command.run({ command: 'issues', args: '' } as never)
  const ui = await $.ui.mount({ ...PANE, surface: 'desktop' })

  await ui.press({ key: 'set-up' })
  expect(ran).toContain(
    'wt config -q SHOP-2 --engine claude --workers 1 --auto-drain off --repo-path /shop --backend github --github-repo me/shop',
  )
  await ui.unmount()
})

test('says how to install WatchTower when `wt` is another program', async ($, on) => {
  const ran = machine(on, { version: 'wt 0.40 (worktrunk)' })
  await $.command.run({ command: 'issues', args: '' } as never)
  const ui = await $.ui.mount({ ...PANE, surface: 'desktop' })

  expect((await ui.find({ type: 'Text', text: /not installed yet/ })) === undefined).toBe(false)
  expect(ran.some(line => line.startsWith('wt queue'))).toBe(false)
  await ui.unmount()
})

test('opens from a link, which Claude Desktop hands over as pasted text', async ($, on) => {
  const ran = machine(on, {})
  on('prompt.submit', (_, e) => ({ text: e.text }))
  const pasted = (text: string) => `\n<pasted_content id="4fff">\n${text}\n</pasted_content id="4fff">\n`

  const other = await $.prompt.submit({ text: pasted('what do /issues do?') } as never)
  expect(other.drop).toBe(undefined)
  expect(ran).toEqual([])

  const linked = await $.prompt.submit({ text: pasted('/issues') } as never)
  expect(linked.drop === undefined).toBe(false)
  expect(ran).toContain('wt ls -q SHOP --json')
})

test('shows and changes which agent works on the queue', async ($, on) => {
  const ran = machine(on, {})
  await $.command.run({ command: 'issues', args: '' } as never)
  const ui = await $.ui.mount({ ...PANE, surface: 'desktop' })

  await ui.select({ key: 'model', value: 'gpt-6.3-astra' })
  await ui.select({ key: 'effort', value: 'high' })
  await ui.select({ key: 'at-once', value: '1' })
  await ui.select({ key: 'agent', value: 'claude' })
  expect(ran).toContain('wt config -q SHOP --model gpt-6.3-astra')
  expect(ran).toContain('wt config -q SHOP --effort high')
  expect(ran).toContain('wt config -q SHOP --workers 1')
  expect(ran).toContain('wt config -q SHOP --engine claude --model  --effort ')
  await ui.unmount()
})
