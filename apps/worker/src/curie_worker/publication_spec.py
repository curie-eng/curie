"""Substrate-neutral publication push spec, scripts, and validation helpers.

Shared by ``KubernetesPublicationCluster`` (``publication_k8s.py``) and the
local single-user ``DockerPublicationCluster`` so both substrates run the exact
same push-only git script, redaction rules, marker contract, and deterministic
resource naming.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from dataclasses import dataclass
from typing import Literal, get_args
from urllib.parse import urlsplit

from aci_protocol import BootEnv

MAX_PATCH_BYTES = 900_000
_AUTHORIZATION_LOG = re.compile(
    r"(?:Authorization|PRIVATE-TOKEN):\s*(?:(?:Basic|Bearer|token)\s+)?[^\s]+", re.IGNORECASE
)
_URL_USERINFO = re.compile(r"(https?://)[^/\s@]+@", re.IGNORECASE)
_MARKER_LOG_LINE = re.compile(r"^CURIE_[A-Z_]+=")
# Failed Job text leaves the cluster into thread history; keep it bounded.
_MAX_JOB_ERROR = 1500
_REPOSITORY_SEGMENT = re.compile(r"[A-Za-z0-9._-]+")

# How git sends the push credential, as the API names it (ADR 0197). GitHub
# is ``authorization_basic`` with ``x-access-token``; GitLab refuses a Bearer
# header, so the form travels with the credential instead of being assumed.
HeaderForm = Literal["authorization_basic", "authorization_bearer", "private_token"]
HEADER_FORMS: frozenset[str] = frozenset(get_args(HeaderForm))
# The Job's env names for the transport facts, read back on adoption.
_ORIGIN_ENV = "CODE_HOST_ORIGIN"
_HEADER_FORM_ENV = "CODE_HOST_HEADER_FORM"
# The same boot contract key the sandbox reads, named from its one declaration.
_CA_BUNDLE_ENV = BootEnv.env_key("repo_ca_bundle")


def _redact(text: str) -> str:
    text = _AUTHORIZATION_LOG.sub("Authorization: [REDACTED]", text)
    return _URL_USERINFO.sub(r"\1[REDACTED]@", text)


class PublicationResourceError(RuntimeError):
    """A publication cannot be represented by the hardened Job contract."""


class PublicationScriptMismatch(PublicationResourceError):
    """An immutable ConfigMap matches except for a different publish.sh script."""


@dataclass(frozen=True)
class PublicationTransport:
    """Where and how the Job pushes, as the API's credential named it.

    None of these is secret. ``origin`` is the code host's scheme, host and
    optional base path; the clone URL is the origin plus the repository path.
    ``ca_bundle_ref`` is the path of a PEM bundle mounted in the Job, or None
    for the public trust store.
    """

    origin: str
    header_form: HeaderForm
    ca_bundle_ref: str | None = None


def clean_origin(origin: str) -> bool:
    """Whether ``origin`` is a credential-free HTTPS origin with no trailing slash."""

    try:
        parsed = urlsplit(origin)
        _ = parsed.port
    except ValueError:
        return False
    return (
        parsed.scheme == "https"
        and bool(parsed.hostname)
        and parsed.username is None
        and parsed.password is None
        and not parsed.query
        and not parsed.fragment
        and not origin.endswith("/")
    )


def valid_repository_path(path: str) -> bool:
    """A repository path of two or more plain segments (``owner/name`` or deeper)."""

    segments = path.split("/")
    return len(segments) >= 2 and all(
        _REPOSITORY_SEGMENT.fullmatch(segment) and segment not in {".", ".."}
        for segment in segments
    )


def valid_base_branch(branch: str) -> bool:
    """Whether a required short branch name can name an exact heads ref."""

    return (
        isinstance(branch, str)
        and 0 < len(branch) <= 1024
        and branch not in {"@", "HEAD"}
        and not branch.startswith(("-", "/"))
        and not branch.endswith(("/", "."))
        and not any(char.isspace() for char in branch)
        and re.search(r"[\x00-\x20\x7f~^:?*\[\\]", branch) is None
        and not any(part in branch for part in ("..", "@{", "//"))
        and all(
            not part.startswith(".") and not part.endswith(".lock") for part in branch.split("/")
        )
    )


@dataclass(frozen=True)
class PublicationPayload:
    publication_id: uuid.UUID
    revision_id: uuid.UUID
    revision_number: int
    repo_full_name: str
    clean_clone_url: str
    base_branch: str
    base_sha: str
    expected_prior_head: str
    expected_remote_head: str | None
    patch: bytes
    branch: str
    title: str
    transport: PublicationTransport
    # Earlier failed revisions whose pushed commit the Job may adopt with
    # proof instead of pushing (#5429); empty for an ordinary publication.
    adoptable_revision_ids: tuple[uuid.UUID, ...]
    branch_prefix: str | None = None
    publication_mode: Literal["base_conflict_merge"] | None = None
    lineage_base_sha: str | None = None
    expected_merge_sha: str | None = None


@dataclass(frozen=True)
class PublicationResourceNames:
    config_map: str
    secret: str
    job: str


_ADOPTED_REVISION_MARKER = re.compile(
    r"^CURIE_ADOPTED_REVISION=([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$",
    re.MULTILINE,
)


def marker_adopted_revision(logs: str) -> uuid.UUID | None:
    """The earlier revision whose pushed commit the Job adopted, from its marker."""

    match = _ADOPTED_REVISION_MARKER.search(logs)
    return uuid.UUID(match.group(1)) if match else None


def deterministic_publication_branch(publication_id: uuid.UUID) -> str:
    return f"curie/publication-{publication_id.hex}"


def publication_resource_names(
    publication_id: uuid.UUID, *, prepare_merge: bool = False
) -> PublicationResourceNames:
    suffix = publication_id.hex[:20] + ("-verify" if prepare_merge else "")
    return PublicationResourceNames(
        config_map=f"curie-publication-{suffix}",
        secret=f"curie-publication-{suffix}",
        job=f"curie-publication-{suffix}",
    )


def publication_branch_is_valid(branch: str, branch_prefix: str | None) -> bool:
    """Accept a stored lineage branch without renaming it.

    Historical branches stay under ``curie/``. A platform-named automatic
    branch (``<prefix>publication-<hex>``) stays valid after the operator
    clears that prefix. An optional prefix, when still recorded, must match.
    Components that git itself rejects (``.lock``, a trailing dot, ``..``)
    never pass.
    """

    if ".." in branch or branch.startswith(("/", ".")) or "//" in branch or branch.endswith("/"):
        return False
    parts = branch.split("/")
    if any(not part or part.endswith(".lock") or part.endswith(".") for part in parts):
        return False
    if branch_prefix:
        rest = branch.removeprefix(branch_prefix)
        if not (
            branch.startswith(branch_prefix)
            and rest != ""
            and re.fullmatch(r"[A-Za-z0-9._/-]+", rest) is not None
        ):
            return False
    historical = re.fullmatch(r"curie/[A-Za-z0-9._/-]+", branch) is not None
    named = (
        re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}/publication-[0-9a-f]+", branch) is not None
    )
    return historical or named


def _valid_publication_branch(payload: PublicationPayload) -> bool:
    return publication_branch_is_valid(payload.branch, payload.branch_prefix)


_PUBLISH_SETUP = r"""#!/bin/bash
set -euo pipefail
umask 077
if [[ -n "${PUBLICATION_BRANCH_PREFIX:-}" && "$BRANCH" != "${PUBLICATION_BRANCH_PREFIX}"* ]]; then
  echo "publication branch does not carry the required prefix" >&2
  exit 1
fi

redact() {
  # Credentials are never deliberately logged. This filter is defence in depth
  # for diagnostics git returns: it drops userinfo from any URL, including the
  # configured origin's, and any credential header.
  auth_scheme='([Bb][Aa][Ss][Ii][Cc]|[Bb][Ee][Aa][Rr][Ee][Rr]|'
  auth_scheme+='[Tt][Oo][Kk][Ee][Nn])'
  sed -E -e 's#(https?://)[^/@[:space:]]*@#\1#g' \
      -e "s#(Authorization|PRIVATE-TOKEN):[[:space:]]*(${auth_scheme}[[:space:]]+)?"\
"[^[:space:]]+#Authorization: [REDACTED]#gI"
}

git_with_timeout() {
  # Git must not forward an operator credential to a redirected origin. Keep
  # this invocation-scoped so no credential or transport setting is persisted
  # in the checkout configuration. Only a confirmed pre-connection failure of
  # a network command is retried; a timeout or a failure after connecting may
  # already have reached the server.
  local max_attempts=1 attempt=1 network=0 status=0
  local err_file=/tmp/curie-connect-error trace_file=/tmp/curie-git-curl-trace
  if git_command_uses_network "$@"; then
    network=1
    max_attempts=3
  fi
  while true; do
    if (( network )); then
      : >"$trace_file"
      export GIT_TRACE_CURL="$trace_file" GIT_TRACE_CURL_NO_DATA=1
    else
      unset GIT_TRACE_CURL GIT_TRACE_CURL_NO_DATA
    fi
    status=0
    timeout --signal=TERM "${GIT_TIMEOUT_SECONDS}s" git -c http.followRedirects=false \
    -c include.path=/tmp/curie-git-auth.config "$@" 2>"$err_file" || status=$?
    redact <"$err_file" >&2
    if (( status == 0 )); then
      return 0
    fi
    if (( ! network )); then
      return "$status"
    fi
    if ! is_preconnect_failure "$status" "$err_file" "$trace_file"; then
      return "$status"
    fi
    log_connection_attempt "$attempt" "$max_attempts" "$trace_file"
    if (( attempt >= max_attempts )); then
      return "$status"
    fi
    attempt=$((attempt + 1))
    sleep 1
  done
}

git_command_uses_network() {
  local arg skip_next=0 subcommand=
  for arg in "$@"; do
    if (( skip_next )); then
      skip_next=0
      continue
    fi
    case "$arg" in
      -c|-C|--git-dir|--work-tree|--namespace|--exec-path|--config-env)
        skip_next=1
        ;;
      -*)
        ;;
      *)
        subcommand=$arg
        break
        ;;
    esac
  done
  case "$subcommand" in
    clone|fetch|ls-remote|push) return 0 ;;
    *) return 1 ;;
  esac
}

trace_connected() {
  grep -Eqi -- 'connected to |=> send header|<= recv ' "$1" 2>/dev/null
}

is_preconnect_failure() {
  local status=$1 err_file=$2 trace_file=$3
  if (( status == 124 || status == 137 )); then
    if [[ -n "$(attempted_addresses "$trace_file")" ]] && ! trace_connected "$trace_file"; then
      return 0
    fi
    return 1
  fi
  local failure_pattern='failed to connect to|connect to .+ failed'
  failure_pattern+='|couldn.t connect to server|could not resolve host'
  failure_pattern+='|temporary failure in name resolution|network is unreachable'
  failure_pattern+='|no route to host'
  if ! grep -Eqi -- "$failure_pattern" "$err_file"; then
    return 1
  fi
  if trace_connected "$trace_file"; then
    return 1
  fi
  return 0
}

validated_origin_host() {
  local host=${CODE_HOST_ORIGIN:-}
  host=${host#*://}
  host=${host%%/*}
  if [[ "$host" == \[* ]]; then
    host=${host%%]*}]
  else
    host=${host%%:*}
  fi
  if [[ "$host" =~ ^[A-Za-z0-9.-]+$ || "$host" =~ ^\[[0-9A-Fa-f:]+\]$ ]]; then
    printf '%s' "$host"
  else
    printf 'unknown'
  fi
}

attempted_addresses() {
  local trace_file=$1
  sed -nE \
    's/.*Trying (\[[0-9A-Fa-f:]+\]|[0-9A-Fa-f:.]+):[0-9]+.*/\1/p' \
    "$trace_file" 2>/dev/null | awk '!seen[$0]++'
}

log_connection_attempt() {
  local attempt=$1 max_attempts=$2 trace_file=$3 host address addresses
  host=$(validated_origin_host)
  addresses=$(attempted_addresses "$trace_file")
  if [[ -z "$addresses" ]]; then
    printf 'publication connection attempt %s/%s failed: host=%s address=unknown\n' \
      "$attempt" "$max_attempts" "$host" >&2
    return 0
  fi
  while IFS= read -r address; do
    printf 'publication connection attempt %s/%s failed: host=%s address=%s\n' \
      "$attempt" "$max_attempts" "$host" "$address" >&2
  done <<<"$addresses"
}

cleanup_auth() {
  rm -f /tmp/curie-git-user /tmp/curie-git-pass /tmp/curie-askpass \
    /tmp/curie-git-auth.config /tmp/curie-connect-error /tmp/curie-git-curl-trace
}
trap cleanup_auth EXIT

credential_path="${CURIE_CREDENTIAL_PATH:-/credentials/credential}"
patch_path="${CURIE_PATCH_PATH:-/publication/changes.patch}"
work_dir="${CURIE_WORK_DIR:-/work}"
export CURIE_CREDENTIAL_PATH="$credential_path"

if [[ "$CLEAN_CLONE_URL" != "$CODE_HOST_ORIGIN/"* ]]; then
  echo "publication clone URL is not under the code host origin" >&2
  exit 1
fi

# The header form decides how git presents the credential (ADR 0197). Basic is
# a username and password through askpass; any other form is one extra header
# scoped to the origin, written to an include file so it never enters argv or
# the environment.
python - <<'PY'
import base64
import os
from pathlib import Path

value = Path(os.environ["CURIE_CREDENTIAL_PATH"]).read_text().strip()
form = os.environ["CODE_HOST_HEADER_FORM"]
origin = os.environ["CODE_HOST_ORIGIN"]
user, password, header = "", "", ""
if form == "authorization_basic":
    scheme, _, encoded = value.partition(" ")
    if scheme.lower() != "basic":
        raise SystemExit("publication credential is not Basic authorization")
    try:
        user, password = base64.b64decode(encoded, validate=True).decode().split(":", 1)
    except (ValueError, UnicodeError):
        raise SystemExit("publication credential is not valid Basic authorization")
elif form == "authorization_bearer":
    if not value.lower().startswith("bearer "):
        raise SystemExit("publication credential is not Bearer authorization")
    header = f"Authorization: {value}"
elif form == "private_token":
    header = f"PRIVATE-TOKEN: {value}"
else:
    raise SystemExit("publication credential header form is unknown")
if any(char in value for char in "\r\n\0\"\\"):
    raise SystemExit("publication credential contains a forbidden character")
Path("/tmp/curie-git-user").write_text(user)
Path("/tmp/curie-git-pass").write_text(password)
config = f'[http "{origin}/"]\n\textraHeader = "{header}"\n' if header else ""
Path("/tmp/curie-git-auth.config").write_text(config)
PY

cat >/tmp/curie-askpass <<'ASKPASS'
#!/bin/sh
case "$1" in
  *sername*) cat /tmp/curie-git-user ;;
  *) cat /tmp/curie-git-pass ;;
esac
ASKPASS
chmod 0700 /tmp/curie-askpass
export GIT_ASKPASS=/tmp/curie-askpass
export GIT_TERMINAL_PROMPT=0

"""

_REQUIRE_PATCH = r"""if [[ ! -s "$patch_path" ]]; then
  echo "publication Job requires a non-empty patch" >&2
  exit 1
fi

"""

_CLONE = r"""mkdir -p "$work_dir"
cd "$work_dir"
git_with_timeout clone "$CLEAN_CLONE_URL" repo 2> >(redact >&2)
cd repo
git_with_timeout remote set-url origin "$CLEAN_CLONE_URL"
git_with_timeout config --get remote.origin.url | grep -Fx "$CLEAN_CLONE_URL" >/dev/null
"""

# Every `git apply` here and below is silent about whitespace. By default git
# prints each line it warns about, which would put private source in the logs.
_PUSH_PATCH = r"""if ! git_with_timeout cat-file -e "${BASE_SHA}^{commit}" 2>/dev/null; then
  git_with_timeout fetch --depth=1 origin "$BASE_SHA" 2> >(redact >&2)
fi
git_with_timeout checkout --detach "$BASE_SHA" 2> >(redact >&2)
git_with_timeout switch -c "$BRANCH" 2> >(redact >&2)
# A publication recovery (#5429) may find the branch already holding the commit
# an earlier failed revision of this lineage pushed. It adopts that head only
# with proof: the commit is the branch tip it fetched, has one parent on the
# expected history, carries exactly one revision marker naming an adoptable
# revision, and its tree is exactly this patch on that parent, replayed as
# this script replays it. It prints the adopted revision and pushes nothing.
adoptable_head_revision() {
  local head=$1 fetched markers revision parent proof_commit
  local -a fields
  [[ -n "${ADOPTABLE_REVISION_IDS:-}" && -n "$head" ]] || return 1
  git_with_timeout fetch --no-tags origin "refs/heads/$BRANCH" >&2 2> >(redact >&2) || return 1
  fetched=$(git_with_timeout rev-parse --verify 'FETCH_HEAD^{commit}') || return 1
  [[ "$fetched" == "$head" ]] || return 1
  read -r -a fields <<<"$(git_with_timeout rev-list --parents -n 1 "$head")" || return 1
  [[ "${#fields[@]}" -eq 2 && "${fields[0]}" == "$head" ]] || return 1
  parent=${fields[1]}
  if [[ "$parent" != "$BASE_SHA" ]]; then
    # Only a first publication replays onto a moved base tip.
    [[ -z "$EXPECTED_REMOTE_HEAD" ]] || return 1
    git_with_timeout merge-base --is-ancestor "$BASE_SHA" "$parent" || return 1
  fi
  markers=$(git_with_timeout log -1 --format=%B "$head" | grep -E '^Curie-Revision: ') || return 1
  [[ "$markers" != *$'\n'* ]] || return 1
  revision=${markers#Curie-Revision: }
  [[ "$revision" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] || return 1
  [[ " $ADOPTABLE_REVISION_IDS " == *" $revision "* ]] || return 1
  git_with_timeout apply --check --whitespace=nowarn --binary "$patch_path" >&2 || return 1
  git_with_timeout apply --whitespace=nowarn --binary "$patch_path" >&2 || return 1
  git_with_timeout add --all >&2 || return 1
  ! git_with_timeout diff --cached --quiet || return 1
  git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" commit \
    -m "adoption proof" >&2 || return 1
  proof_commit=$(git_with_timeout rev-parse HEAD) || return 1
  if [[ "$parent" != "$BASE_SHA" ]]; then
    git_with_timeout checkout --detach "$parent" >&2 2> >(redact >&2) || return 1
    git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" \
      cherry-pick "$proof_commit" >&2 2> >(redact >&2) || return 1
  fi
  [[ "$(git_with_timeout rev-parse --verify 'HEAD^{tree}')" == \
    "$(git_with_timeout rev-parse --verify "$head^{tree}")" ]] || return 1
  printf '%s\n' "$revision"
}

remote_head=$(git_with_timeout ls-remote origin "refs/heads/$BRANCH" \
  2> >(redact >&2) | awk '{print $1}')
if [[ "$remote_head" != "$EXPECTED_REMOTE_HEAD" ]]; then
  if adopted_revision=$(adoptable_head_revision "$remote_head"); then
    echo "CURIE_ADOPTED_REVISION=$adopted_revision"
    echo "CURIE_COMMIT_SHA=$remote_head"
    exit 0
  fi
  echo "publication branch head conflict" >&2
  exit 1
fi
git_with_timeout apply --check --whitespace=nowarn --binary "$patch_path"
git_with_timeout apply --whitespace=nowarn --binary "$patch_path"
git_with_timeout add --all
if git_with_timeout diff --cached --quiet; then
  echo "publication patch produced no changes" >&2
  exit 1
fi
git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" commit \
  -m "$COMMIT_TITLE" -m "Curie-Revision: $REVISION_ID"
if [[ -z "$EXPECTED_REMOTE_HEAD" ]]; then
  if [[ -z "$BASE_BRANCH" || "$BASE_BRANCH" == -* ]] || \
      ! git_with_timeout check-ref-format "refs/heads/$BASE_BRANCH"; then
    echo "publication base branch is invalid" >&2
    exit 1
  fi
  approved_commit=$(git_with_timeout rev-parse HEAD)
  git_with_timeout fetch --no-tags origin "refs/heads/$BASE_BRANCH" 2> >(redact >&2)
  base_tip=$(git_with_timeout rev-parse --verify 'FETCH_HEAD^{commit}')
  if [[ "$base_tip" != "$BASE_SHA" ]]; then
    replay_reason=publication_base_moved_replay_failed
    if git_with_timeout merge-base --is-ancestor "$BASE_SHA" "$base_tip"; then
      if git_with_timeout checkout --detach "$base_tip" 2> >(redact >&2); then
        if git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" \
            cherry-pick "$approved_commit" 2> >(redact >&2); then
          replay_reason=
        else
          replay_status=$?
          if [[ "$replay_status" -eq 1 ]]; then
            if conflicts=$(git_with_timeout diff --name-only --diff-filter=U); then
              if [[ -n "$conflicts" ]]; then
                replay_reason=publication_base_moved_conflict
              elif git_with_timeout rev-parse --verify CHERRY_PICK_HEAD >/dev/null 2>&1 && \
                  git_with_timeout diff --cached --quiet; then
                replay_reason=publication_base_moved_empty
              fi
            fi
          fi
        fi
      fi
    else
      ancestry_status=$?
      if [[ "$ancestry_status" -eq 1 ]]; then
        replay_reason=publication_base_moved_unrelated
      fi
    fi
    if [[ -n "$replay_reason" ]]; then
      case "$replay_reason" in
        publication_base_moved_conflict) detail='approved patch does not apply to the new tip' ;;
        publication_base_moved_empty) detail='approved patch replay produced no changes' ;;
        publication_base_moved_unrelated)
          detail='new tip does not descend from the approved base' ;;
        *) detail='approved patch replay failed' ;;
      esac
      echo "$replay_reason: base branch $BASE_BRANCH moved from $BASE_SHA to $base_tip; $detail" >&2
      exit 1
    fi
  fi
fi
commit_sha=$(git_with_timeout rev-parse HEAD)
# The lease is the branch guard: the push lands only if the remote branch still
# holds the head this revision was approved against.
git_with_timeout push \
  --force-with-lease=refs/heads/$BRANCH:$EXPECTED_REMOTE_HEAD \
  origin "HEAD:refs/heads/$BRANCH" 2> >(redact >&2)
echo "CURIE_COMMIT_SHA=$commit_sha"
"""


_PUBLISH_SCRIPT = _PUBLISH_SETUP + _REQUIRE_PATCH + _CLONE + _PUSH_PATCH

# The commit must be reproducible after the Job, its logs, or the push response
# is lost. The immutable first parent's committer date fixes both Git dates.
# Only the publisher writes markers. Prefix Git diagnostics, including remote
# text, before they enter the same pod log stream as the publisher's stdout.
_CONFLICT_LOGS = """exec 3>&1
exec > >(sed -u 's/^/git: /' >&2) 2>&1
"""
_CONFLICT_CANDIDATE = (
    _PUBLISH_SETUP
    + _CONFLICT_LOGS
    + _REQUIRE_PATCH
    + _CLONE
    + r"""
[[ "$PUBLICATION_MODE" == "base_conflict_merge" ]]
[[ "$EXPECTED_REMOTE_HEAD" == "$EXPECTED_PRIOR_HEAD" ]]
git_with_timeout read-tree "$BASE_SHA"
git_with_timeout apply --cached --whitespace=nowarn --binary "$patch_path"
tree=$(git_with_timeout write-tree)
if [[ "$tree" == "$(git_with_timeout rev-parse --verify "${BASE_SHA}^{tree}")" ]]; then
  echo "conflict publication patch produced no changes" >&2
  exit 1
fi
date=$(git_with_timeout show --no-patch --format=%cI "$EXPECTED_PRIOR_HEAD")
export GIT_AUTHOR_DATE="$date" GIT_COMMITTER_DATE="$date"

remote_branch_head() {
  git_with_timeout ls-remote --exit-code origin "refs/heads/$BRANCH" 2> >(redact >&2) |
    awk '{print $1}'
}

commit_sha=$(git_with_timeout -c user.name="$GIT_USER_NAME" -c user.email="$GIT_USER_EMAIL" \
  commit-tree "$tree" -p "$EXPECTED_PRIOR_HEAD" -p "$BASE_SHA" \
  -m "$COMMIT_TITLE" -m "Curie-Revision: $REVISION_ID")
markers=$(git_with_timeout show --no-patch --format=%B "$commit_sha" | grep '^Curie-Revision:')
if [[ "$markers" != "Curie-Revision: $REVISION_ID" ]]; then
  echo "conflict publication requires exactly one revision marker" >&2
  exit 1
fi
git_with_timeout fetch --no-tags origin "refs/heads/$BASE_BRANCH" 2> >(redact >&2)
base_tip=$(git_with_timeout rev-parse --verify 'FETCH_HEAD^{commit}')
if ! git_with_timeout merge-base --is-ancestor "$LINEAGE_BASE_SHA" "$BASE_SHA" || \
   ! git_with_timeout merge-base --is-ancestor "$BASE_SHA" "$base_tip"; then
  echo "admitted publication base is no longer on the stored base branch history" >&2
  exit 1
fi
if git_with_timeout merge-base --is-ancestor "$BASE_SHA" "$EXPECTED_PRIOR_HEAD"; then
  echo "publication head already contains the admitted base" >&2
  exit 1
elif [[ "$?" != 1 ]]; then
  echo "publication head ancestry could not be verified" >&2
  exit 1
fi
remote_head=$(remote_branch_head)
"""
)
_CONFLICT_PREPARE_SCRIPT = (
    _CONFLICT_CANDIDATE
    + r"""if [[ "$remote_head" != "$EXPECTED_PRIOR_HEAD" ]]; then
  echo "publication branch head conflict" >&2
  exit 1
fi
echo "CURIE_PREPARED_MERGE_SHA=$commit_sha" >&3
"""
)
_CONFLICT_PUBLISH_SCRIPT = (
    _CONFLICT_CANDIDATE
    + r"""if [[ "$commit_sha" != "$EXPECTED_MERGE_SHA" ]]; then
  echo "prepared merge SHA does not match the reconstructed commit" >&2
  exit 1
fi
if [[ "$remote_head" == "$EXPECTED_MERGE_SHA" ]]; then
  echo "CURIE_COMMIT_SHA=$commit_sha" >&3
  exit 0
fi
if [[ "$remote_head" != "$EXPECTED_REMOTE_HEAD" ]]; then
  echo "publication branch head conflict" >&2
  exit 1
fi
if ! git_with_timeout push --force-with-lease="refs/heads/$BRANCH:$EXPECTED_REMOTE_HEAD" \
    origin "$commit_sha:refs/heads/$BRANCH" 2> >(redact >&2); then
  [[ "$(remote_branch_head)" == "$commit_sha" ]] || exit 1
fi
echo "CURIE_COMMIT_SHA=$commit_sha" >&3
"""
)

# Exact predecessor scripts a worker may meet in an immutable ConfigMap created
# by an earlier release: first the one before the connect-retry change (#6436),
# then the one before `git apply` became silent about whitespace (0.18.6 to
# 0.18.9). The expected script's digest selects its predecessors; any other
# script is refused.
_PUBLICATION_SCRIPT_PREDECESSORS: dict[str, frozenset[str]] = {
    hashlib.sha256(_PUBLISH_SCRIPT.encode()).hexdigest(): frozenset({
        "85fe5bd4116075bbb5b1f389f2e75d7ff26acbdc5f8f6a46f3f3575b3af54c37",
        "95df53edda13805b9b8f4c5a55bdad965288441b695b1d06f808de2dab6a81f8",
    }),
    hashlib.sha256(_CONFLICT_PREPARE_SCRIPT.encode()).hexdigest(): frozenset({
        "6e6c581082f09be767818e5c5c8b038e6a7dddf696a2474eeb17a59d65bbaf83",
        "26fa42aeeefca355e6c617fb0fabaf40725e8c241b573f1e97320d69517e62c0",
    }),
    hashlib.sha256(_CONFLICT_PUBLISH_SCRIPT.encode()).hexdigest(): frozenset({
        "3c3f2bb76fe8307db127ffd0eda50da513a0c5edb5d08c042e8343bbd0905846",
        "b210ad99f62742b64402d1da0b8144b9067314e398a6aff84a15a0965ac9558a",
    }),
}
