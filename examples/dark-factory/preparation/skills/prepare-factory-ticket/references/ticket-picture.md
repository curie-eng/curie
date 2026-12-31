# How to add a picture to a ticket

Only for GitHub and GitLab, and only for a new or materially revised ticket. Finish and check the ticket text first. Adding a picture never changes it.

1. **Decide if a picture helps.** Add one when three or more steps, parts or states work together. Otherwise add none, and don't mention it in the ticket.
2. **Use one `mermaid` flowchart** with at most 6 boxes, decisions included. Put it directly under `## Acceptance criteria`, before the numbered list. Show the main path and the outcomes that matter most.
3. **Draw only what the ticket says.** No new parts, numbers, names, results or promises. Keep limits such as "within 10 minutes", and say from when.
4. **Use everyday words.** No code words, file names or commands. Explain a product name in the box, or leave it out.
5. **Number the boxes.** A box that shows a criterion starts with its number and says in words what it is.
6. **Colors.** Green only for what is new. Red only for what must never happen. Everything else is gray.
7. **Open choices** say "proposed, still open". Don't mark what already works today as new or proposed.
8. **One line under the picture:** `Sketch. The numbers match the list below. If they differ, the list is right. Green is new.` Leave out the last sentence when nothing is green. When a criterion, or part of one, is not drawn, add `Not shown:` with its number and a few words.
9. **Check it.** List every label, arrow, color and number. Find the words in the ticket that say it. Correct or delete what has none.
10. **Get a second check** from a separate agent that did not draw it and sees only the ticket. Correct what it finds. If you can't start one, tell the developer that nobody else checked the picture.
11. **Show it to the developer** with the complete ticket, before publishing. Afterwards, check that the picture shows in the tracker. If it doesn't, propose a correction and wait for approval.

## Example

````markdown
## Acceptance criteria

```mermaid
flowchart TD
  A["Sam asks to send a reminder"] --> B{"Is there an open task?"}
  B -->|"no"| C["<b>3</b> · No email is sent"]
  B -->|"yes"| D{"Was the email accepted?"}
  D -->|"yes"| E["<b>1</b> · The page says the reminder was sent"]
  D -->|"no"| F["<b>2</b> · The page says what to try next"]
  classDef plain fill:#f3f4f6,stroke:#6b7280,color:#111827
  classDef new fill:#dcfce7,stroke:#15803d,color:#111827
  class A,B,C,D plain
  class E,F new
```

Sketch. The numbers match the list below. If they differ, the list is right. Green is new. Not shown: 4 (the reminder days).

1. **A sent reminder is confirmed.** New: when Sam asks to send a reminder and the email is accepted, the page says the reminder was sent.
2. **A failed reminder says what to do.** New: when the email is not accepted, the page says what to try next.
3. **Nothing to remind about.** When there is no open task, no email is sent, as today.
4. **The reminder days stay the same.**
````
