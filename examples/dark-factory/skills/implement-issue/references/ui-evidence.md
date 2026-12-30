# Before and after screenshots

Screenshots let the person who reviews the pull request see the change without
running it. The platform reads `.curie/ui-evidence/` when you publish and posts
one comment on the pull request. The files are never part of the change.

Take them whenever the plan names them. When one is missing, the pull request
text says which one and why. When any step here fails, go on with the ticket.
When less than `S/4` of the time budget remains, or a round has taken 5 minutes,
take no more. Take at most 3 pages or states, and do all of this with Bash, not
with an edit tool. Run every command from the root of the checkout.

## Before: after the plan review, before you write a test or edit source

1. Prepare the directory:

   ```bash start
   if test -n "$(git ls-files .curie/ui-evidence)"; then
     echo "The repository owns this directory."
   else
     rm -rf .curie/ui-evidence
     mkdir -p .curie/ui-evidence "$(git rev-parse --git-path info)"
     printf '\n/.curie/ui-evidence/\n' >> "$(git rev-parse --git-path info/exclude)"
     git rev-parse HEAD > .curie/ui-evidence/base
     test -z "$(git status --porcelain --untracked-files=all -- .curie/ui-evidence)" ||
       { rm -rf .curie/ui-evidence; echo "The repository would publish these files."; }
   fi
   ```

   When this prints anything, take no screenshots and skip the rest of this
   file, including the steps after the review.
2. Take `before-1-<page>.png`, `before-2-<page>.png` and so on.

## After: once the diff reviewer approved, before `publish_changes`

1. Remove what an earlier round left, because an old image must not stand for
   the new change: `rm -f .curie/ui-evidence/after-*.png .curie/ui-evidence/manifest.json`.
   Do this even when you skip the new ones. Note what
   `git status --porcelain --untracked-files=all` prints.
2. Take `after-<n>-<page>.png` with the same number and page as its `before`. A
   page that did not exist before has only an `after` file.
3. Run `git status --porcelain --untracked-files=all` again and delete whatever
   the screenshots added, such as a test report. An extra file would need a new
   diff review.
4. Write the manifest. When a planned screenshot is missing, set `REASON` to
   one of these, word for word: `The page did not load.`,
   `The browser did not start.`, `There was no time left.`

   ```bash finish
   REASON='' python3 -I - <<'PY'
   import json, os, pathlib, re, time
   from curie_runner.workspace_snapshot import build_candidate
   root = pathlib.Path(".curie/ui-evidence")
   base = (root / "base").read_text().strip()
   tree = build_candidate(
       pathlib.Path.cwd(), base, render_patch=False, deadline=time.monotonic() + 15
   ).tree
   names = sorted(root.glob("*.png"), key=lambda p: (p.name < "b", p.name))
   images = []
   for path in names:
       if m := re.fullmatch(r"(before|after)-\d+-([a-z0-9-]+)\.png", path.name):
           label = m[2].replace("-", " ").capitalize()
           images.append({"path": path.name, "label": label, "state": m[1]})
   reason = os.environ["REASON"] or (None if images else "No screenshot could be taken.")
   status = "complete" if not reason else "partial" if images else "skipped"
   manifest = {"version": 1, "status": status, "reason": reason, "base_sha": base}
   manifest |= {"candidate_tree": tree, "images": images}
   (root / "manifest.json").write_text(json.dumps(manifest, indent=2))
   print(status, [image["path"] for image in images])
   PY
   ```

   When this fails, run `rm -rf .curie/ui-evidence`.
5. Publish. After a CI repair round, do these steps again before you publish
   the repair.

`<page>` is a few lowercase words joined by `-`, for example `work-list`.

## How to take one

Use fixture data only. Never use a real account, a live service or a page that
shows a secret.

When a browser test in the repository already opens the page, reuse it. That
test knows the server, the fixtures and the answers the page needs from an API.
Write a copy outside the checkout that keeps the setup and the steps that reach
the state, replaces the assertions with a wait for the text or element that
proves the state, and ends with
`await page.screenshot({ path: process.env.SHOT })`. Then, in one Bash command
so that the copy is always removed, put it beside the original, run only that
file and delete it:

```bash
root=$PWD; copy=$root/web/e2e/curie-shot.spec.ts
test ! -e "$copy" && cp /tmp/curie-shot.spec.ts "$copy" && trap 'rm -f "$copy"' EXIT &&
  cd web && SHOT="$root/.curie/ui-evidence/before-1-work-list.png" \
  timeout 180 pnpm exec playwright test e2e/curie-shot.spec.ts
```

When the page needs no API and no browser test opens it, serve it with the
repository's own command and run this from the directory whose `node_modules`
holds Playwright:

```bash
root=$(git rev-parse --show-toplevel); url=http://localhost:4273/
node --input-type=module -e '
import { chromium } from "@playwright/test";
const [url, out] = process.argv.slice(1);
const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: 1280, height: 800 } });
await page.goto(url, { waitUntil: "networkidle" });
await page.screenshot({ path: out });
await browser.close();
' "$url" "$root/.curie/ui-evidence/before-1-work-list.png"
```

Look at each image with the Read tool. Retake a blank page, an error page, a
sign-in page you did not mean to show, or a loading state. Delete an image you
can't fix.
