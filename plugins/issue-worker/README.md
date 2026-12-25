# Issue Worker

Your GitHub issues in a pane beside the chat, in Claude Code. Press **Fix** and an agent
works on that issue in the background while you keep working. It closes the issue
when it is done, and asks you in the pane when it needs a decision.

- **Needs you**: a question from an agent, with a box to answer it.
- **Working**: issues an agent has right now.
- **Waiting**: open issues, each with a Fix button.
- **Done this week**: finished issues, each with a button that opens the agent's session in
  Claude Desktop.
- **Settings**: automatic fixing, which agent works on the issues (Claude, Codex or another
  one you have installed), its model and effort, and how many work at once.

A project without a GitHub remote gets a local list instead.

> **Early release.** The full loop (Fix, question, answer, closed issue) has been checked in
> a terminal session on Linux. On macOS the pane has been seen listing issues in Claude
> Desktop, but Fix has not been tried there yet. Please
> [report what you see](https://github.com/amirfish1/watchtower/issues).

## Install

You need Claude Code 2.1.286 or later, macOS or Linux, Python 3.11+, and the
[GitHub CLI](https://cli.github.com) signed in (`gh auth login`).

1. Install WatchTower, which runs the agents:

   ```bash
   uv tool install git+https://github.com/amirfish1/watchtower.git
   ```

   Or use `pipx install` with the same address.

2. Add the plugin, in your terminal:

   ```bash
   claude plugin install issue-worker --marketplace amirfish1/watchtower
   ```

   Claude Code in the terminal and local Code sessions in Claude Desktop share this install,
   so it covers both. The Plugins window in Claude Desktop's sidebar lists the plugins of your
   Claude account, not this one. For an SSH session, install it on the remote machine.

## Open the pane

**In Claude Desktop**, open the **Code** tab, start a new session in your project's folder
and type `/issues`. To open that session from a terminal, run this in the folder:

```bash
open "claude://code/new?folder=${PWD// /%20}"
```

On Linux, use `xdg-open` instead of `open`.

The pane works only in the **Code** tab, in a session that runs on your computer (**Local**).
In a regular Claude chat `/issues` is just text, even with your project's folder attached.

**In a terminal**, run `claude` in your project's folder and type `/issues`.

The first time, press **Watch this project's issues**. `/issues NAME` shows another
WatchTower queue.

## Before you press Fix

- **Agents run commands without asking permission.** They have the same access to your
  computer as you do. Read an issue and its comments first, above all when someone else
  wrote them: that text is what the agent acts on.
- **Agents work in your project's main folder**, not in a copy, and may commit there.
- **"Automatic fixing"** in Settings works through the open issues, including the ones
  already waiting. It also starts WatchTower's background service, which keeps running after
  you close Claude. `wt stop` stops it.
- **On a public repo, automatic fixing starts only project members' issues**: those filed by
  an owner, member or collaborator, and those where one of them added the queue's label
  (`watchtower:NAME`) after reading the issue. Others wait for you to press Fix. A repo whose
  visibility cannot be checked is treated as public.
- **A finished agent closes by itself** about a minute after its last message. With
  WatchTower's service running (`wt start`), it stays ready for more work and the service
  closes it later. An agent waiting for your answer stays open for an hour, idle:
  about 200 MB of memory and no tokens. If it has closed by then, your answer starts it
  again where it left off. The service passes your answers on, so run `wt start` if an
  answered agent does not continue.
- Agents use the plan of the agent you chose, one at a time unless you raise "Agents at
  once". A changed setting applies to the next agent that starts. Their questions and
  results are posted as comments on the issue.

## License

Part of WatchTower and under the same [license](../../LICENSE): free for personal,
non-commercial use. Commercial use needs a separate license.
