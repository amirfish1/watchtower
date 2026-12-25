import { atom, read, update } from 'claude-code'
import type { EngineInterface, Register, RenderChildren } from 'claude-code'

import type { Board, Settings, Ticket } from '../types'

const PANE = 'issues'
const POLL_MS = 15_000
const INSTALL = 'uv tool install git+https://github.com/amirfish1/watchtower.git'
const AGENTS = ['claude', 'codex', 'kimi', 'devin', 'antigravity']
const EFFORTS = ['low', 'medium', 'high', 'xhigh', 'max']
const EMPTY: Board = {
  queue: '',
  repo: '',
  isAuto: false,
  isPublic: false,
  isInstalled: true,
  settings: {
    agent: '',
    model: '',
    defaultModel: '',
    models: [],
    effort: '',
    atOnce: '1',
    from: '',
    folder: '',
  },
  tickets: [],
  problem: '',
  isLoaded: false,
}
const board = atom({ plugin: 'issue-worker', key: 'board' } as const, EMPTY, {
  shape: 'board-5',
})

type Row = Record<string, unknown>
const text = (value: unknown): string => (typeof value === 'string' ? value : '')

class NotInstalled extends Error {}
let path = ''

const runTool = ($: EngineInterface, argv: string[]) =>
  $.process.run(['/usr/bin/env', ...argv], {
    timeoutMs: 60_000,
    ...(path ? { env: { PATH: path } } : {}),
  })

// Windows Terminal and worktrunk also install a `wt`, so the name is not proof.
const isWatchTower = async ($: EngineInterface) => {
  const ran = await runTool($, ['wt', '--version'])

  return ran.exitCode === 0 && ran.stdout.includes('watchtower')
}

// The desktop app may start without the shell's PATH. WatchTower needs that PATH
// too, to find `claude` and `gh`, so it is read from the person's own shell.
const findWatchTower = async ($: EngineInterface) => {
  if (await isWatchTower($)) return
  const home = (await $.env.get('HOME')) ?? ''
  const shell = (await $.env.get('SHELL')) || '/bin/sh'
  let found = (await $.env.get('PATH')) ?? ''
  try {
    const ran = await $.process.run([shell, '-lic', 'printf "\\n@PATH@%s" "$PATH"'], {
      timeoutMs: 10_000,
    })
    found = ran.stdout.split('@PATH@').at(-1)?.trim() || found
  } catch {
    // A shell that will not start leaves the usual folders below.
  }
  path = [`${home}/.local/bin`, found, '/opt/homebrew/bin', '/usr/local/bin'].join(':')
  if (await isWatchTower($)) return
  path = ''
  throw new NotInstalled()
}

let isFound = false
const wt = async ($: EngineInterface, args: string[]): Promise<string> => {
  if (!isFound) await findWatchTower($)
  isFound = true
  const ran = await runTool($, ['wt', ...args])
  if (ran.exitCode !== 0)
    throw new Error(
      // The last line of a Python error, without the name of its class.
      (ran.stderr || ran.stdout).trim().split('\n').at(-1)?.replace(/^[\w.]+(Error|Exception): /, ''),
    )

  return ran.stdout
}

const toTicket = (row: Row): Ticket => ({
  ref: text(row.ref),
  title: text(row.title) || text(row.note),
  url: text(row.url).startsWith('https://') ? text(row.url) : '',
  author: text(row.filed_by),
  status: text(row.status),
  // Later lines are notes for the agent, not part of the question.
  question: text(row.block_question).split('\n')[0] ?? '',
  sessionId: text(row.claimed_session_id),
  isRequested: row.run_requested === true,
  // A GitHub issue with a question stays `in_progress` and only raises the flag.
  isAsking:
    row.status !== 'closed' &&
    (row.needs_input === true || row.status === 'awaiting_answer') &&
    !(text(row.answered_at) > text(row.blocked_at)),
  isAnswered: text(row.answered_at) > text(row.blocked_at),
  at: text(row.updated_at),
})

// `wt ls` prints a bare list, or `{ items }` once a time window is asked for.
const list = async ($: EngineInterface, args: string[]): Promise<Row[]> => {
  const found = JSON.parse(await wt($, ['ls', ...args, '--json'])) as Row[] | Row

  return Array.isArray(found) ? found : ((found.items ?? []) as Row[])
}

const slugOf = (remote: string | null) =>
  /github\.com[/:]([^/]+\/[^/]+?)(?:\.git)?$/.exec(remote ?? '')?.[1] ?? ''

const listQueues = async ($: EngineInterface): Promise<Row[]> => {
  const queues = JSON.parse(await wt($, ['queue', 'ls', '--json'])) as Row[]
  if (queues[0] && !('repo_path' in queues[0]))
    throw new Error('Update WatchTower: uv tool upgrade watchtower-cli')

  return queues
}

// Anyone can file an issue on a public repo, so one that cannot be checked counts
// as public.
const readPublic = async ($: EngineInterface, slug: string) => {
  if (!slug) return false
  const ran = await runTool($, ['gh', 'repo', 'view', slug, '--json', 'visibility'])

  return !/"(private|internal)"/i.test(ran.stdout)
}

const modelsOf = new Map<string, string[]>()

const readSettings = async ($: EngineInterface, queue: string): Promise<Settings> => {
  const found = JSON.parse(await wt($, ['config', '-q', queue, '--json'])) as {
    config: Row
    roles?: { builder?: Row }
  }
  const { config, roles } = found
  const agent = text(roles?.builder?.engine) || text(config.engine) || 'claude'
  let models = modelsOf.get(agent)
  if (!models) {
    const listed = JSON.parse(await wt($, ['models', '--engine', agent, '--json'])) as Row
    models = (listed.models ?? []) as string[]
    modelsOf.set(agent, models)
  }
  const model = text(config.model)
  const from = config.auto_drain_from

  return {
    agent,
    model,
    defaultModel: model ? '' : text(roles?.builder?.model),
    models,
    effort: text(config.effort),
    atOnce: String(config.desired_workers ?? 1),
    from: from === 'maintainers' || from === 'anyone' ? from : '',
    folder: text(config.repo_path),
  }
}

const refresh = async ($: EngineInterface) => {
  try {
    const repo = await $.session.repo()
    if (!repo) throw new Error('Open a project that is a git repository.')
    const known = await read($, board)
    const slug = slugOf(repo.remote)
    const queues = await listQueues($)
    const found =
      queues.find(one => known.repo === repo.root && one.queue === known.queue) ??
      // A project can have several queues; the one holding its GitHub issues wins.
      queues.find(one => one.repo_path === repo.root && one.github_repo) ??
      queues.find(one => one.repo_path === repo.root) ??
      queues.find(one => slug !== '' && one.github_repo === slug)
    const queue = text(found?.queue)
    const isPublic =
      known.isLoaded && known.queue === queue && known.repo === repo.root && !known.problem
        ? known.isPublic
        : await readPublic($, text(found?.github_repo))
    const rows = queue
      ? [
          ...(await list($, ['-q', queue])),
          ...(await list($, ['-q', queue, '--closed-since', '7d'])),
        ]
      : []
    const settings = queue ? await readSettings($, queue) : EMPTY.settings
    const byRef = new Map(rows.map(row => [text(row.ref), toTicket(row)]))
    await update($, board, () => ({
      queue,
      repo: repo.root,
      isAuto: found?.auto_drain === true,
      isPublic,
      isInstalled: true,
      settings,
      tickets: [...byRef.values()],
      problem: '',
      isLoaded: true,
    }))
  } catch (error) {
    const isInstalled = !(error instanceof NotInstalled)
    const problem = error instanceof Error ? error.message : String(error)
    await update($, board, was => ({ ...was, isInstalled, problem, isLoaded: true }))
  }
}

const act = async ($: EngineInterface, args: string[], done: string) => {
  try {
    await wt($, args)
    $.ui.toast(done)
  } catch (error) {
    $.ui.toast(error instanceof Error ? error.message : String(error))
  }
  await refresh($)
}

// `wt run` answers with what it did, which is not always starting an agent.
const fix = async ($: EngineInterface, ref: string) => {
  try {
    const said = await wt($, ['run', ref])
    const reason = /\[watchtower\] (.*)/.exec(said)?.[1] ?? ''
    $.ui.toast(
      /^(spawned|nudged)/.test(reason) ? `An agent is starting on ${ref}` : `${ref}: ${reason || 'queued'}`,
    )
  } catch (error) {
    $.ui.toast(error instanceof Error ? error.message : String(error))
  }
  await refresh($)
}

// Watches GitHub issues where the project has a GitHub remote, else a local list.
const setUp = async ($: EngineInterface) => {
  const repo = await $.session.repo()
  if (!repo) return
  const slug = slugOf(repo.remote)
  const base =
    (repo.root.split('/').at(-1) ?? '')
      .toUpperCase()
      .replace(/[^A-Z0-9]+/g, '-')
      .replace(/^-+|-+$/g, '') || 'ISSUES'
  // A taken name belongs to another project: reusing it would repoint that queue.
  const taken = new Set((await listQueues($)).map(one => text(one.queue)))
  let name = base
  for (let n = 2; taken.has(name); n += 1) name = `${base}-${n}`
  await act(
    $,
    [
      ...['config', '-q', name, '--engine', 'claude', '--workers', '1'],
      ...['--auto-drain', 'off', '--repo-path', repo.root],
      ...(slug ? ['--backend', 'github', '--github-repo', slug] : []),
    ],
    slug ? `Watching issues in ${slug}` : `Started a local list called ${name}`,
  )
}

const MEMBERS = ['--auto-drain-from', 'maintainers']

// On a public repo it only ever goes on together with the limit to members' issues.
const setAuto = async ($: EngineInterface, queue: string, isAuto: boolean) => {
  const { isPublic } = await read($, board)
  await update($, board, was => ({ ...was, isAuto }))
  const every = isPublic
    ? "Agents will work through project members' issues"
    : 'Agents will work through every waiting issue'
  await act(
    $,
    [
      ...['config', '-q', queue, '--auto-drain', isAuto ? 'on' : 'off'],
      ...(isAuto && isPublic ? MEMBERS : []),
    ],
    isAuto ? every : 'Issues wait for you to press Fix',
  )
}

const set = async (
  $: EngineInterface,
  queue: string,
  changed: Partial<Settings>,
  args: string[],
) => {
  await update($, board, was => ({ ...was, settings: { ...was.settings, ...changed } }))
  await act($, ['config', '-q', queue, ...args], 'Saved. The next agent uses it.')
}

const openSession = async ($: EngineInterface, ticket: Ticket) => {
  // Codex numbers its sessions with version 7 ids, Claude with version 4.
  if (ticket.sessionId[14] === '7')
    return $.ui.toast(`Codex worked on this one. Run: codex resume ${ticket.sessionId}`)
  try {
    const ran = await runTool($, ['claude', '--desktop', '--resume', ticket.sessionId])
    if (ran.exitCode !== 0) throw new Error(ran.stderr || ran.stdout)
    $.ui.toast(ran.stdout.trim() || 'Opening the session')
  } catch {
    $.ui.toast(`Could not open Claude Desktop. Run: claude --resume ${ticket.sessionId}`)
  }
}

const showPane = async ($: EngineInterface, queue: string) => {
  const root = (await $.session.repo())?.root ?? ''
  if (queue) await update($, board, () => ({ ...EMPTY, queue, repo: root }))
  const opened = await $.ui.open({ id: PANE, title: 'Issues' })
  await refresh($)

  return opened.isPlaced
    ? 'Issue queue opened.'
    : `The issue queue cannot be shown here: ${opened.reason}`
}

const isLinkedCommand = (text: string) =>
  text.replace(/<\/?pasted_content[^>]*>/g, '').trim() === '/issues'

// The current value stays pickable even when the list does not name it.
const choices = (known: string[], current: string) =>
  (current && !known.includes(current) ? [...known, current] : known).map(value => ({ value }))

export const register: Register = on => {
  on('session.start', async ($, e, next) => {
    await $.command.register({
      name: 'issues',
      description: 'Show the issue queue and the agents working on it',
    })
    $.clock.every(POLL_MS, async () => {
      const isOpen = (await $.ui.panes()).some(pane => pane.id === PANE)
      if (isOpen) await refresh($)
    })

    return next(e)
  })

  // `/issues NAME` shows that queue; alone, the one watching this project.
  on('command.run', { command: 'issues' }, async ($, e) => ({
    text: await showPane($, (e.args ?? '').trim()),
  }))

  // Claude Desktop marks text that came from a link as pasted, so `/issues` in
  // a link would reach the model as a message instead of running the command.
  // It shows every dropped prompt as an error, so the text says none happened.
  on('prompt.submit', async ($, e, next) =>
    e.command || !isLinkedCommand(e.text)
      ? next(e)
      : { drop: `${await showPane($, '')} Nothing went wrong: type /issues to avoid this notice.` },
  )

  on('ui.render', { component: 'Pane', requestId: PANE }, async ($, e) => {
    const { Box, Button, Code, Input, Link, Select, Text } = $.ui.resolve(e)
    const now = await read($, board)
    const { queue, isAuto, isPublic, settings, tickets, problem } = now
    if (!now.isLoaded) return <Text dimColor>Loading issues…</Text>
    if (!now.isInstalled)
      return (
        <Box flexDirection="column" gap={1}>
          <Text>WatchTower runs the agents, and it is not installed yet. Install it:</Text>
          <Code source={INSTALL} language="sh" />
          <Text dimColor>This pane picks it up by itself afterwards.</Text>
        </Box>
      )
    if (problem) return <Text color="error">{problem}</Text>
    if (!queue)
      return (
        <Box flexDirection="column" gap={1}>
          <Text>
            Press Fix on an issue and a Claude agent works on it in the background, in this
            project's folder. It asks here when it needs a decision.
          </Text>
          <Text dimColor>
            Agents run commands without asking permission, so read an issue before you
            press Fix.
          </Text>
          <Button key="set-up" variant="primary" onPress={() => setUp($)}>
            Watch this project's issues
          </Button>
        </Box>
      )

    const asking = tickets.filter(one => one.isAsking)
    const waiting = tickets.filter(one => one.status === 'open' && !one.isAsking)
    const working = tickets.filter(
      one => !one.isAsking && one.status !== 'open' && one.status !== 'closed',
    )
    const done = tickets
      .filter(one => one.status === 'closed')
      .sort((a, b) => b.at.localeCompare(a.at))
      .slice(0, 5)
    if (e.props.placement === 'widget')
      return (
        <Text>
          {asking.length} need you · {working.length} working · {waiting.length} waiting
        </Text>
      )

    const row = (ticket: Ticket, button?: RenderChildren) => (
      <Box key={`row-${ticket.ref}`} justifyContent="space-between" gap={1}>
        <Box flexShrink={1}>
          <Text wrap="truncate-end">
            <Text dimColor>{ticket.ref}</Text>{' '}
            {ticket.url ? <Link href={ticket.url} label={ticket.title} /> : ticket.title}
            {ticket.url && ticket.author ? <Text dimColor> by {ticket.author}</Text> : null}
          </Text>
        </Box>
        {button}
      </Box>
    )
    const open = (ticket: Ticket) =>
      ticket.sessionId ? (
        <Button key={`open-${ticket.ref}`} onPress={() => openSession($, ticket)}>
          Open session
        </Button>
      ) : null

    const setting = (name: string, control: RenderChildren) => (
      <Box key={`setting-${name}`} justifyContent="space-between" gap={1}>
        <Text>{name}</Text>
        {control}
      </Box>
    )

    return (
      <Box flexDirection="column" gap={1}>
        <Text bold>{queue}</Text>
        {isPublic && isAuto && settings.from !== 'maintainers' && (
          <Box flexDirection="column">
            <Text color="warning">
              This repo is public: anyone who files an issue starts an agent here.
            </Text>
            {settings.from !== '' && (
              <Button
                key="members-only"
                onPress={() => set($, queue, { from: 'maintainers' }, MEMBERS)}
              >
                Only project members' issues
              </Button>
            )}
          </Box>
        )}
        {asking.length > 0 && (
          <Box flexDirection="column">
            <Text bold color="warning">
              Needs you ({asking.length})
            </Text>
            {asking.map(ticket => (
              <Box key={`ask-${ticket.ref}`} flexDirection="column">
                {row(ticket, open(ticket))}
                <Text>{ticket.question}</Text>
                <Input
                  key={`answer-${ticket.ref}`}
                  placeholder="Your answer"
                  submitLabel="Answer"
                  onSubmit={value =>
                    act(
                      $,
                      ['answer', ticket.ref, value, '--by', 'human'],
                      `Answer sent to ${ticket.ref}`,
                    )
                  }
                />
              </Box>
            ))}
          </Box>
        )}
        {working.length > 0 && (
          <Box flexDirection="column">
            <Text bold>Working ({working.length})</Text>
            {working.map(ticket =>
              row(
                ticket,
                ticket.isAnswered ? (
                  <Text dimColor>answer sent</Text>
                ) : null,
              ),
            )}
          </Box>
        )}
        {waiting.length > 0 && (
          <Box flexDirection="column">
            <Text bold>Waiting ({waiting.length})</Text>
            {waiting.map(ticket =>
              row(
                ticket,
                ticket.isRequested ? (
                  <Text dimColor>starting</Text>
                ) : (
                  <Button
                    key={`fix-${ticket.ref}`}
                    onPress={() => fix($, ticket.ref)}
                  >
                    Fix
                  </Button>
                ),
              ),
            )}
          </Box>
        )}
        {done.length > 0 && (
          <Box flexDirection="column">
            <Text bold>Done this week ({done.length})</Text>
            {done.map(ticket => row(ticket, open(ticket)))}
          </Box>
        )}
        {tickets.length === 0 && <Text dimColor>No open issues.</Text>}
        <Box flexDirection="column">
          <Text bold>Settings</Text>
          {setting(
            'Automatic fixing',
            isPublic && !isAuto && settings.from === '' ? (
              <Text dimColor>Off: update WatchTower to use it on a public repo</Text>
            ) : (
              <Button key="auto" onPress={() => setAuto($, queue, !isAuto)}>
                {isAuto ? 'On' : 'Off'}
              </Button>
            ),
          )}
          {(settings.from === 'maintainers' || (isPublic && settings.from !== '' && !isAuto)) &&
            setting('Issues it may start', <Text>From project members</Text>)}
          {setting(
            'Agent',
            <Select
              key="agent"
              value={settings.agent}
              options={choices(AGENTS, settings.agent)}
              onSelect={agent =>
                // A model or effort picked for one agent means nothing to another.
                set($, queue, { agent, model: '', defaultModel: '', models: [], effort: '' }, [
                  ...['--engine', agent, '--model', '', '--effort', ''],
                ])
              }
            />,
          )}
          {setting(
            'Model',
            <Select
              key="model"
              value={settings.model}
              options={[
                {
                  value: '',
                  label: settings.defaultModel ? `Default (${settings.defaultModel})` : 'Default',
                },
                ...choices(settings.models, settings.model),
              ]}
              onSelect={model => set($, queue, { model }, ['--model', model])}
            />,
          )}
          {setting(
            'Effort',
            <Select
              key="effort"
              value={settings.effort}
              options={[{ value: '', label: 'Default' }, ...choices(EFFORTS, settings.effort)]}
              onSelect={effort => set($, queue, { effort }, ['--effort', effort])}
            />,
          )}
          {setting(
            'Agents at once',
            <Select
              key="at-once"
              value={settings.atOnce}
              options={choices(['1', '2', '3', '4'], settings.atOnce)}
              onSelect={atOnce => set($, queue, { atOnce }, ['--workers', atOnce])}
            />,
          )}
          {setting('Folder', <Text wrap="truncate-start">{settings.folder}</Text>)}
        </Box>
      </Box>
    )
  })
}
