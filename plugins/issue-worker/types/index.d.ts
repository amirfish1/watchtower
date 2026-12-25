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

export type Board = {
  queue: string
  repo: string
  isAuto: boolean
  isPublic: boolean
  isInstalled: boolean
  tickets: Ticket[]
  problem: string
  isLoaded: boolean
}

declare module 'claude-code' {
  interface PluginState {
    'issue-worker': { board: Shaped<Board> }
  }
}
