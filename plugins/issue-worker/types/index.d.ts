export type Ticket = {
  ref: string
  title: string
  url: string
  author: string
  status: string
  question: string
  sessionId: string
  isRequested: boolean
  isAsking: boolean
  isAnswered: boolean
  at: string
}

export type Settings = {
  agent: string
  /** Empty: the agent's default, which `defaultModel` names when it is known. */
  model: string
  defaultModel: string
  models: string[]
  effort: string
  atOnce: string
  folder: string
}

export type Board = {
  queue: string
  repo: string
  isAuto: boolean
  isPublic: boolean
  isInstalled: boolean
  settings: Settings
  tickets: Ticket[]
  problem: string
  isLoaded: boolean
}

declare module 'claude-code' {
  interface PluginState {
    'issue-worker': { board: Shaped<Board> }
  }
}
