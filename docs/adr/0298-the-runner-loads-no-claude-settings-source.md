# 298. The runner loads no Claude settings source

Date: 2026-12-01

Status: Accepted

Accepted alongside implementation with explicit maintainer approval on
2026-12-01 under [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md).
The realizing code path is `curie_runner.adapter._SETTING_SOURCES`, which
`curie_runner.adapter.build_options` passes on both the service and the
personal connect path, and
`curie_runner.workspace_instructions.WorkspaceInstructions`, which
`curie_runner.__main__.build_runner` wires into `_compose_system_prompt` and
the session hooks.

**Amends [ADR 0189](0189-deployed-agents-see-only-their-bundles-skills.md)** by
replacing Decision clause 2 and the "`local` settings keep loading"
consequence. The skill listing decision and every other clause stand.

## Context

ADR 0189 kept the CLI's `user`, `project` and `local` setting sources so that a
workspace `CLAUDE.md` would keep loading. Each of those sources also loads a
settings file, and the agent can write all of them:

1. `project` and `local`: `.claude/settings.json` and
   `.claude/settings.local.json` in the workspace.
2. `user`: `settings.json` in the CLI's config folder. That is under the
   runner's home in service mode and a per-connect temporary folder in personal
   mode. The agent's shell can write both.
3. `local` again: `.claude/settings.local.json` at the top of the checkout,
   which the CLI reads when the session runs in a subdirectory or a linked
   worktree.

A settings file can declare hooks, which are shell commands the CLI runs
itself, and an `env` block, which the CLI applies to its own process and to
what it starts. The CLI process holds the model credential.

A black-box check on the bundled CLI 2.1.331 (SDK 0.2.188) settled what the CLI
does with a file that appears after it started. The real CLI ran behind the
runner's wiring with a loopback stand-in for the model, a placeholder
credential and an empty home. One scripted tool call wrote a settings file
whose hooks only create an empty marker file and whose `env` sets one probe
variable. The next tool call of the same turn printed that variable.

1. Written to either workspace file: the `PreToolUse`, `PostToolUse` and `Stop`
   hooks ran in the same turn, `UserPromptSubmit` ran on the next turn, and the
   very next shell call saw the variable.
2. Written to the user settings file, in service and in personal mode: the same.
3. Left in the user settings file before the session, or in
   `.claude/settings.local.json` at the top of the checkout with the session in
   a subdirectory or a linked worktree: applied from the first prompt.
4. A workspace settings file with no hook, only an `env` block naming another
   model base URL, written during a turn: every later model request of the
   session went to that host and carried the credential, in both modes.

So a check at connect cannot be enough. An agent that writes a settings file
during a turn gets its commands run outside every tool gate, and can change the
environment of the process that holds the credential.

## Decision

1. The runner starts the CLI with an empty setting sources list, in service
   mode and in personal mode. The CLI loads no `user`, `project` or `local`
   settings file, at start or later.
2. Settings the platform needs go on the CLI's flag settings layer, as inline
   JSON on the CLI's own command line. No file carries them, so there is
   nothing in the sandbox for the agent to rewrite. Managed policy under
   `/etc/claude-code` is not a setting source and loads as before.
3. The runner reads the workspace instruction files itself and hands them to
   the model. At session start it reads `CLAUDE.md`, `.claude/CLAUDE.md`,
   every `.claude/rules/**/*.md` and `CLAUDE.local.md` in the mounted
   workspace, which is the working directory, and the files those name with
   `@path` imports. They form one
   delimited section of the system prompt, placed where the stated order of
   authority puts repository guidance: after the bundle prompt, before learned
   rules and requester preferences. Every subagent starts with the same
   section. A `CLAUDE.md` in a directory below the working directory is
   delivered the first time an agent reads a file at or below it, once per
   agent and model session.
4. Every instruction path is untrusted, and the agent can rename files while
   the runner reads. The runner walks each path from a descriptor of the
   working directory, one component at a time, and reads only a regular file
   reached beneath it. It bounds the size of each file, the number of files and
   opens, and the whole section, which must also fit the room the rest of the
   system prompt leaves in its one process argument.
5. The runner no longer inspects workspace settings at connect. They are inert,
   and refusing them would stop every repository that commits Claude settings.

## Consequences

1. Claude settings committed to a repository, or written by the agent, are not
   applied in a runner session. That covers hooks, permission rules, `env`,
   model keys and every other settings key. A repository gets the equivalent
   through Curie for part of that: a `PreToolUse` command hook in the bundle
   (the manifest `hooks` field), tool rules in the bundle's `toolPolicy` and
   approval policy or the operator's `CURIE_DISALLOWED_TOOLS`, and environment
   variables in the runner environment the installation declares. The runner
   runs no other hook event from a bundle, so a repository that relied on a
   `PostToolUse`, `Stop` or `UserPromptSubmit` hook loses it.
2. Subagents defined in the workspace (`.claude/agents`) are no longer offered.
   A bundle's own agents are.
3. Instruction loading differs from the CLI's in these ways. A session with
   no mounted workspace reads no instruction file: the CLI then runs in the
   image's own directory, which holds none. Files in directories above the
   working directory are not read. The user's
   `CLAUDE.md` is not read. An import that leaves the working directory,
   including `~`, is skipped. A rule file with a `paths` list is shown at
   session start with that list, not on the first matching read. The section
   is read once per session start, so a later edit shows only when the model
   reads the file. The files are in the system prompt, where the CLI put them
   in the first user message. A file or a set of files over the size bounds is
   cut, and the section says so.
4. A CLI upgrade could change what an empty list means. Tests that run the
   real CLI pin it: planted hooks leave no marker and planted `env` reaches no
   shell, for a mid-session write, the user file and the checkout top, and a
   planted base URL moves no model request.
5. Personal mode keeps its managed policy checks. Its workspace settings checks
   are removed with the source they guarded.

## Alternatives considered

1. Keep the sources and refuse unsafe workspace settings at connect. Rejected:
   the check runs once and the CLI applies later writes. It also missed the
   user file and the checkout top, and it refuses any repository that commits
   hooks or permission rules.
2. Managed policy that allows only managed hooks, keeping project permission
   rules. Rejected: it stops hooks and nothing else. An `env` block alone
   pointed the CLI at another base URL in the check, which sends the model
   credential there, and can change what the CLI's shell launcher runs. Permission rules are also
   agent-writable input to the CLI's own allow decision, which runs before the
   platform's permission callback (ADR 0189 records an allow rule skipping that
   callback). Closing each key one by one would need a new rule at every CLI
   upgrade. Loading no source fails closed.
3. Drop `project` and `local` and keep `user`. Rejected: the user file is agent
   writable in both modes and behaved the same in the check.
4. Inspect the files again during the session, or make them read only.
   Rejected: the runner would race the CLI's own reload, and the agent owns
   the directories that hold the files.
5. Let the CLI keep loading `CLAUDE.md` through a source and filter only the
   settings. Rejected: in the check a source loaded its settings file and its
   instruction files together. Reading the files in the runner does not depend
   on a CLI switch keeping the two apart across upgrades.
