# Software Factory with Linear and GitHub

Delegate a Linear issue and review the resulting GitHub pull request. This
walkthrough creates a disposable local kind cluster. Linear holds the issue and
the factory's status comment; GitHub holds the code, pull request, checks and
review.

Linear support is unreleased, and live qualification against a real Linear
workspace is pending. Until a release includes it, run this walkthrough with a
`curie` built from a source checkout that contains it, and add
`--candidate <commit>` to both quickstart commands, naming the full commit of
that checkout once its images are published, so the cluster runs those images. See
[Linear](factory-quickstart-reference.md#linear) for the chart values and for
GitLab or Bitbucket code hosts, which quickstart does not configure.

You need two separate credentials: a personal API key of a Linear factory user
and a GitHub App installed on the trial repository. Linear does not replace the
App. Initial publication is automatic; Curie never merges the pull request.
Quickstart configures a ceiling per model session, 25 USD for a Claude model on
an Anthropic key and 1000 USD otherwise, not a shared daily budget. Implementation and review both incur provider costs. See
[budget limits](../administering-co-workers.md#configure-model-roles-and-bounded-runs).

## Prepare the repository, Linear user and tools

Install Docker, kind, kubectl and Helm using the
[shared tool prerequisites](dark-factory-quickstart.md#what-you-need). Return
here for both quickstart passes and the Linear delegation steps.

Create a small GitHub trial repository with an initial commit on its default
branch. Establish passing checks before delegation. For a Python trial, commit
`greeting.py` with a `greet(name)` function returning `f"Hello, {name}!"`, and
a unittest under `tests/` checking `greet("Ada")`. Run
`python3 -m unittest discover -s tests -v`. Configure GitHub CI to run that
command if you want the trial to produce CI evidence; the factory cannot
publish changes under `.github/`.

Create a dedicated Linear user for the factory and add it to the teams the
trial uses. Signed in as that user, create a
[personal API key](https://linear.app/docs/api-and-webhooks) under Settings,
Account, Security and access. Admins can always create keys; a Member can only
when an admin allows member API keys under Settings, Administration, API.

Linear lets a key have the full access of its user or only selected
permissions (Read, Write, Admin, Create and update issues, Create comments),
and lets you limit it to specific teams. Give the factory's key Read and
Write. The factory posts one status comment and edits it as the run moves,
adds and removes its state labels, and attaches the pull request link. Linear
documents its OAuth comment-creation scope as not allowing comment edits
([OAuth scopes](https://linear.app/developers/oauth-2-0-authentication)), so do
not rely on Create comments alone.

Limit the key to the teams the factory should serve: the factory sees every issue the key can read that carries the trigger
label. Curie sends the key as the `Authorization` header exactly as Linear's
[GraphQL API](https://linear.app/developers/graphql) documents for personal
keys, with no `Bearer` prefix and no username.

Save the key in a local file outside the repository using your editor. Keep it
out of command arguments, commits, and chat. Quickstart stores it in the API's
Kubernetes Secret.

Choose a separate human who can authorize trial work and look up that person's
Linear user id. A user id is a UUID; a name or email address is not a
substitute. Linear does not show user ids in its settings, so read them with
one GraphQL query. Build a header file from the key file, so the key never
appears in a command argument:

```bash
read -r -p "Linear key file (absolute path): " CURIE_LINEAR_KEY_FILE
CURIE_LINEAR_HEADER=$(mktemp)
chmod 600 -- "$CURIE_LINEAR_HEADER"
printf 'Authorization: %s\n' "$(cat -- "$CURIE_LINEAR_KEY_FILE")" > "$CURIE_LINEAR_HEADER"
curl -sS https://api.linear.app/graphql -H @"$CURIE_LINEAR_HEADER" \
  -H 'Content-Type: application/json' \
  --data '{"query":"{ viewer { id name } organization { id urlKey } users(first: 50) { nodes { id name email active app } } }"}'
rm -f -- "$CURIE_LINEAR_HEADER"
```

The answer names the factory user (`viewer`), the workspace's id and URL key
(`organization`, where the URL key is the `acme` in `https://linear.app/acme`),
and the first 50 users. Take the authorized human's `id` from `users`. The
factory user, an app user (`app` true) and an inactive user cannot start a
run, and quickstart refuses them. Quickstart reads the factory user, the
workspace id and the URL key itself, so you pass only the human's id.

## Select an isolated local trial

Use interactive Bash and keep the same session open through cleanup. Run each
prompt separately and answer before copying the next block.

```bash
read -r -p "GitHub trial repository (owner/name): " CURIE_REPO
```

```bash
read -r -p "Linear key file (absolute path): " CURIE_LINEAR_KEY_FILE
```

Restrict the key file to your user:

```bash
chmod 600 -- "$CURIE_LINEAR_KEY_FILE"
```

Curie ignores spaces, tabs and line breaks around the key, so a file saved
with a trailing newline works. A key with a line break or other control
character inside it is refused before any request.

```bash
read -r -p "Authorized human Linear user id: " CURIE_START_ACCOUNT
```

```bash
read -r -p "Published full commit to install: " CURIE_CANDIDATE
```

Enter a real Anthropic or OpenRouter model key silently:

```bash
read -r -s -p "Model API key: " CURIE_CREDENTIALS
printf '\n'
export CURIE_CREDENTIALS
```

Select explicit models for that credential:

```bash
case "$CURIE_CREDENTIALS" in
  sk-ant-*) CURIE_MODEL=claude-sonnet-5-6; CURIE_REVIEWER_MODEL=claude-opus-5-5 ;;
  sk-or-*) CURIE_MODEL=z-ai/glm-5.3-flash; CURIE_REVIEWER_MODEL=openai/gpt-6.2-sol ;;
  *) printf 'Use an Anthropic or OpenRouter key.\n'; false ;;
esac
```

Continue only after that block succeeds. Initialize an isolated kubeconfig and
unique kind name once:

```bash
CURIE_PREVIOUS_KUBECONFIG=${KUBECONFIG-}
CURIE_HAD_KUBECONFIG=${KUBECONFIG+x}
CURIE_TRIAL_DIR=$(mktemp -d)
CURIE_TRIAL_KUBECONFIG="$CURIE_TRIAL_DIR/kubeconfig"
touch "$CURIE_TRIAL_KUBECONFIG"
export KUBECONFIG="$CURIE_TRIAL_KUBECONFIG"
CURIE_KIND_NAME="curie-linear-$(date +%s)-${RANDOM}"
CURIE_CONTEXT="kind-$CURIE_KIND_NAME"
CURIE_NAMESPACE=curie
CURIE_RELEASE=curie
```

This empty kubeconfig prevents an existing current context from being
selected. Keep these variables and the temporary file for both passes,
retries, inspection and cleanup.

## Install and register the GitHub App

The first pass includes all Linear flags but stops at GitHub App registration:

```bash
curie factory quickstart --tracker linear --code-host github \
  --repo "$CURIE_REPO" --token-file "$CURIE_LINEAR_KEY_FILE" \
  --start-account "$CURIE_START_ACCOUNT" --kind-name "$CURIE_KIND_NAME" \
  --namespace "$CURIE_NAMESPACE" --release "$CURIE_RELEASE" \
  --model "$CURIE_MODEL" --candidate "$CURIE_CANDIDATE"
```

Quickstart uses Linear's endpoint, `https://api.linear.app/graphql`, unless
`--forge-url` names another. `--start-account` is repeatable; `--start-group`,
`--forge-username` and `--review-account` are refused for Linear.

Check that the printed Kubernetes context equals `CURIE_CONTEXT`. Stop if it
does not. Open the printed link and create the private GitHub App. Record the
App ID, generate a private key, and install the App only on the trial
repository. Run each prompt separately:

```bash
read -r -p "GitHub App ID: " CURIE_APP_ID
```

```bash
read -r -p "GitHub App key file (absolute path): " CURIE_APP_KEY_FILE
```

Rerun with the same tracker, credential, authority, cluster and model flags:

```bash
curie factory quickstart --tracker linear --code-host github \
  --repo "$CURIE_REPO" --token-file "$CURIE_LINEAR_KEY_FILE" \
  --start-account "$CURIE_START_ACCOUNT" --kind-name "$CURIE_KIND_NAME" \
  --context "$CURIE_CONTEXT" --namespace "$CURIE_NAMESPACE" \
  --release "$CURIE_RELEASE" --model "$CURIE_MODEL" \
  --candidate "$CURIE_CANDIDATE" \
  --app-id "$CURIE_APP_ID" --private-key-file "$CURIE_APP_KEY_FILE"
```

This pass validates the App's repository access, then authenticates to Linear
with the key, reads the factory user, the workspace id and its URL key, and
checks that each start account is an active person and not the factory user or
an app. It does all of that before any cluster mutation. It then writes the
Linear tracker and the binding of the workspace to the repository, configures
polling and deploys `dark-factory` bound to `linear=<binding>`. If it fails,
fix the reported cause and repeat this command with the same variables. A
refused or expired key exits 2, a Linear rate limit exits 3 and can be retried
later, and an incomplete answer from Linear exits 1; `--json` prints the
refusal as `{"error", "fix"}`.

Pin the reviewer before labelling any issue:

```bash
curie cluster overrides dark-factory --context "$CURIE_CONTEXT" \
  --namespace "$CURIE_NAMESPACE" --release "$CURIE_RELEASE" \
  --model "$CURIE_MODEL" --reviewer-model "$CURIE_REVIEWER_MODEL"
curie cluster status --context "$CURIE_CONTEXT" \
  --namespace "$CURIE_NAMESPACE" --release "$CURIE_RELEASE"
```

The status lists the Linear tracker credential; it should read
`authentication accepted`. Ready pods prove setup, not a completed task.

## Delegate a bounded Linear issue

Create a `curie-factory` label in Linear if none exists.
For the Python repository above, create a Linear issue in a team the key can
read, with this description:

> Normalize greeting names. Trim leading and trailing whitespace in `greet`.
> An empty or whitespace-only name should return `Hello, world!`. Preserve
> `Hello, Ada!` for Ada. Add unittest coverage for padded, empty and
> whitespace-only names. Run `python3 -m unittest discover -s tests -v`.
> Do not add dependencies or change the CI configuration.

As the human whose user id you allowed, add `curie-factory` to the issue. An
issue created with the label starts work when its creator is allowed. Another
person's label, an app's or the factory user's own does not start a run.
Polling runs every 45 seconds by default. Wait for the factory user's status
comment rather than repeatedly relabelling. The comment is edited in place as
work moves through planning, implementation, review, publication and CI, and
the factory adds its `curie-factory:` state labels to the issue. It attaches
the GitHub pull request to the issue, and the pull request body carries
`Linear: <KEY> <issue URL>`. It does not move your Linear workflow status.

Open the linked GitHub pull request. Inspect the diff, tests, verification
information and checks on the current head. An open pull request does not prove
that tests passed. Curie does not merge the pull request.

Inspect work outcomes separately from release health:

```bash
curie cluster work-items --agent dark-factory --context "$CURIE_CONTEXT" \
  --namespace "$CURIE_NAMESPACE" --release "$CURIE_RELEASE"
```

Remove the trigger label, or complete, cancel, archive or delete the issue, to
cancel. Running work remains cancellation requested until termination is
observed; an existing GitHub pull request remains open.

## Rotate, revoke and expire the key

Curie never mints or rotates the key. To rotate it, create a new personal API
key for the factory user with the same permissions, save it to a file, and
follow [Replace a static token](factory-quickstart-reference.md#replace-a-static-token).
The API picks the new key up without a restart. Then revoke the old key in
Linear. Give the new key's user access to every team the old one could read:
while a running issue is on a team the key cannot see, intake for this binding
defers rather than cancel the run.

Linear documents that a key can be revoked and does not document an expiry,
so `curie cluster status` shows the key's expiry as `unknown`. A revoked key
reads `authentication rejected` and stops intake for this tracker only; other
trackers keep working, and intake resumes once a valid key is in place.

## Clean up this local trial

Remove the trigger label or complete the Linear issue, and wait for active work
to stop. Delete only this walkthrough's generated kind cluster:

```bash
kind delete cluster --name "$CURIE_KIND_NAME"
rm -f -- "$CURIE_TRIAL_KUBECONFIG"
rmdir -- "$CURIE_TRIAL_DIR"
if [ "$CURIE_HAD_KUBECONFIG" = x ]; then
  export KUBECONFIG="$CURIE_PREVIOUS_KUBECONFIG"
else
  unset KUBECONFIG
fi
unset CURIE_CREDENTIALS
```

This removes the trial's installed credentials. It does not revoke the Linear
key, delete Linear issues or remove the GitHub App. Revoke a dedicated trial
key in Linear and remove its local file when done. Delete an App and
downloaded key only if you created them solely for this trial. Preserve shared
credentials, existing Apps, repositories and pre-existing clusters.
