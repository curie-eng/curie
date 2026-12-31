# How to write the ticket text

Adapted from Matt Pocock's `to-tickets` skill (https://github.com/mattpocock/skills, MIT), with a plain summary added on top.

## Order

1. **Title.** What a person sees going wrong, or what they will be able to do. When the repository has title rules, those win.
2. `## In short`, at most 110 words, for someone on their first day who has never seen the product:
   - One sentence: what the product is and what this part of it does.
   - `Example:` and one made-up person: what they try to do and what goes wrong. The person is made up. What the product does is not.
   - What they will see when it is done.
   Use everyday words. No code words, file names or ticket numbers. Explain a product word the first time.
3. `## What to build`. The behavior from start to end, as the user sees it, not a list of changes per layer.
4. The required sections, all visible: `## Problem`, `## Base`, `## Blocked by`, `## Decisions`, `## Preconditions`, `## Acceptance criteria`, `## Out of scope`.

In `## Problem`, keep these apart, each under its bold name: **Reported** (who saw what), **Read in the code** (nobody ran it) and **Not checked**. In `## Decisions`, say what is still open, with a proposed default. In `## Acceptance criteria`, include what must stay the same and the case that must never happen.

## Last check

Write `In short` last. Then read every sentence again:

1. Find where it comes from: the code, a run, or the person who reported it. Correct or delete what has no source.
2. A reporter's guess, or a cause that nobody traced, is written as a guess or as likely, in the title too.
3. Do not say more than the source. One install is not "all installs". Write "We don't know" instead of a likely answer.
4. No criterion may repeat something the report says fails, undo behavior that works today, or add work that nobody asked for.
5. When two parts disagree, find out which one is wrong and correct it.

## Example

```markdown
# Reminder button shows no message

## In short

Curie is a helper that runs tasks for a team. This part sends a short email about tasks that are still open.

Example: Maya, who works at Northwind Books, wants her team to finish a task. She opens the team page and presses the send reminder button, but the page shows no message. She cannot tell whether a reminder was sent. When this is done, she will see a clear message that says whether the reminder was sent, and what to do if it failed.

## What to build

A person opens a team page and chooses to send a reminder for an open task. When the send finishes, the page shows one clear message: a success message when the reminder was accepted, or a failure message with a next step when it was not. The reminder button stays available so the person can try again.

## Problem

**Reported**: A teammate pressed the reminder button on the team page and saw no success or failure message, so they could not tell whether a reminder was sent.

**Read in the code**: The team page handles the button press but has no message for a successful or failed send.

**Not checked**: Whether the reminder email was delivered after the request.

## Base

Target `main`. Inspected at `0123456789abcdef0123456789abcdef01234567`.

## Blocked by

None.

## Decisions

1. **A reminder send always shows an outcome.**  
   The team page shows a success message after a reminder is accepted and a failure message when the request fails.
2. **A failure message names the next step.**  
   The failure message tells the person to try again later and keeps the reminder button available.
3. **The email wording is open.**  
   Proposed default: keep the existing reminder email text.

## Preconditions

None beyond the repository's normal Python setup (`uv`).

## Acceptance criteria

1. **A sent reminder shows a success message.**  
   Sending a reminder from the team page shows a message that it was sent.
   Verified by: `uv run pytest -q tests/test_reminders.py`
   Runs in: sandbox
2. **A failed reminder shows a next step.**  
   When the send request fails, the team page shows a message that tells the person to try again later.
   Verified by: `uv run pytest -q tests/test_reminders.py`
   Runs in: sandbox
3. **Reminder behavior that works today stays the same.**  
   The reminder button stays available after a failed send, and the existing reminder schedule does not change.
   Verified by: `uv run pytest -q tests/test_reminders.py`
   Runs in: sandbox
4. **A sent reminder never reports a false failure.**  
   A reminder accepted by the server never shows the failure message.
   Verified by: `uv run pytest -q tests/test_reminders.py`
   Runs in: sandbox

## Out of scope

Changing reminder schedules, delivery providers, or email templates.
```

## License

Source: [Matt Pocock's `to-tickets` skill](https://github.com/mattpocock/skills).

MIT License, Copyright (c) 2026 Matt Pocock

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
