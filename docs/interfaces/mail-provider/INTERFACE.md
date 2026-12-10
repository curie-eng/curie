---
seam: Mail provider
kind: CLEAN
impls: 1 in-tree (AgentMail) + out-of-tree providers loaded from the `curie.mail_provider` entry-point group
grade: not separately graded
epics:
  - ADR-0228
order: 30
---

# INTERFACE: Mail provider

> Part of the Curie swappable-seam catalog — see the [seam index](../../interfaces.md).

<!-- BEGIN GENERATED: header (curie dev docs-lint) -->
> **Kind:** CLEAN &nbsp;·&nbsp; **Implementations today:** 1 in-tree (AgentMail) + out-of-tree providers loaded from the `curie.mail_provider` entry-point group &nbsp;·&nbsp; **Swap-readiness grade:** not separately graded
<!-- END GENERATED: header -->

**Kind legend:** CLEAN = a real `Protocol`/typed port class · SOFT = swap via env/URL/prefix/wire, no code interface · NONE = not built yet.

## The black line

[ADR 0228](../../adr/0228-mail-services-plug-into-one-email-adapter-which-owns-approvals-by-email.md)
splits the email adapter in two. The neutral adapter in `apps/mail-adapter` keeps the
channel protocol with the platform, delivery state and idempotency, the inbound gate,
the intake path and approvals by email. A mail provider talks to one mail service:
it lists and reads messages, replies in a thread, looks for the reply marker in a
thread, and reports what the receiving mail system knows about who sent a message.
The line is the `MailProvider` protocol
(`packages/channel-gateway/src/curie_channel_gateway/mail/provider.py::MailProvider`). Nothing changes
on the wire between the adapter and the platform.

## Current contract

- **Declarations**, made once when the provider is built: the interface version
  (`packages/channel-gateway/src/curie_channel_gateway/mail/provider.py::INTERFACE_VERSION`), the one
  bare inbox address, whether it verifies senders, and how soon a sent reply is visible
  (zero for read-after-write, else a bound in seconds).
- **Operations**: `list_messages`, `get_message`, `send_reply`, `thread_contains` and
  `config_problems`. None raises for a service or network failure; each returns a
  result or a neutral `Failure`
  (`packages/channel-gateway/src/curie_channel_gateway/mail/provider.py::Failure`) of kind
  `unreachable`, `egress_refused`, `rate_limited`, `refused`, `server_error` or
  `too_large`, with a bounded cause that holds no credential and no mail content.
- **Sender verdict**: `verified` with the From domain DMARC evaluated, `failed`, or
  `unverifiable`
  (`packages/channel-gateway/src/curie_channel_gateway/mail/provider.py::SenderVerdict`). A provider may
  build `verified` only from results the receiving mail system attaches and the
  service guarantees a sender cannot supply.
- **The gate** (`packages/channel-gateway/src/curie_channel_gateway/mail/adapter.py::MailAdapter._listing_rejection`
  before any fetch, `packages/channel-gateway/src/curie_channel_gateway/mail/adapter.py::MailAdapter._message_rejection`
  after it): a provider that does not verify senders refuses everything from the
  listing alone; otherwise exactly one From mailbox, on the sender filter, with a
  `verified` verdict whose domain equals the From domain.
- **Selection**: `CURIE_MAIL_PROVIDER`, default `agentmail`, resolved by direct import;
  any other name through the `curie.mail_provider` entry-point group with its guards
  (`packages/channel-gateway/src/curie_channel_gateway/mail/provider.py::resolve_factory`). The state
  file records its provider and refuses a different one
  (`packages/channel-gateway/src/curie_channel_gateway/mail/state.py::MailState.bind_provider`).
- **Versioning**: `major.minor`; the adapter boots the same major with an equal or
  older minor (`packages/channel-gateway/src/curie_channel_gateway/mail/provider.py::check_interface_version`).
  The interface is internal to the adapter, not a frozen contract.
- **Conformance**: `packages/channel-gateway/src/curie_channel_gateway/mail/provider_conformance.py::CHECKS`,
  plain functions an out-of-tree author runs from their own tests.

## Attachments in interface 1.1

A provider declaring `(1, 1)` implements both operations on
`packages/channel-gateway/src/curie_channel_gateway/mail/provider.py::AttachmentProvider`.
Providers declaring `(1, 0)` keep their text-only turns.

1. `list_attachments(message_id)` returns an ordered tuple of `MailAttachment(id, name, mime_type=None, size_bytes=None)` or a neutral `Failure`. Return an empty tuple when the message has no files. List metadata without downloading bytes. Keep the ID stable across reads and restarts, and unique within the message. The same ID may identify a different file in another message or inbox.
2. `fetch_attachment(message_id, attachment_id, max_bytes)` returns the named file as bytes or a neutral `Failure`. Enforce the byte limit as the service response is read, including when the service omits a length or reports an inaccurate length. At the first excess byte, stop and return `Failure("too_large")`.
3. Run the base conformance `CHECKS` and seed a nonempty file with known content and metadata. Call `check_attachments(provider, message_id, expected_metadata, content)` from the conformance module. It checks repeatable metadata, exact bytes at the limit and refusal one byte below it.

The adapter lists files after sender admission and approval handling. It carries up to ten references with an adapter-issued ID, a filename of up to 1,024 characters and optional MIME type of up to 255 characters and size of up to 32 MiB. Provider IDs may contain up to 512 characters. A listing failure or an unrepresentable file adds an omission notice to the text. Other eligible references remain in the turn.

The worker presents the binding's `X-Curie-Adapter-Secret` on `GET /attachments/{id}`. The adapter returns 401 for an invalid credential and 404 for an unissued or foreign handle. The journal associates each handle with its inbox, binding, admitted message and provider file ID. Redemption is the first operation that reads file bytes.

## Implementations today

One in tree: AgentMail
(`packages/channel-gateway/src/curie_channel_gateway/mail/agentmail.py::AgentMailProvider`). It declares
that it cannot verify senders, because AgentMail supplies no aligned verdict a sender
cannot write, so an AgentMail install refuses every inbound message before any body
fetch. Out of tree, a provider ships as a Python package installed into an image built
`FROM` the published mail adapter image of the same release; the adapter's own tests
also drive a verifying test provider end to end.

## Known leakage

- **The provider is inside the approval trust boundary.** It runs in the process that
  holds the adapter principal. A provider that returns `verified` wrongly can approve
  anything on a route with email approvers, and the conformance kit run by its own
  author cannot rule that out. Installing one is a trust decision.
- **The chart is still AgentMail shaped.** `mailAdapter.agentmail.*` carries the
  provider's settings, secret and egress rules; the neutral `mailAdapter.provider`
  block from the ADR's sketch step 6 is not built yet, so a chart install can select
  only AgentMail.
- **The neutral adapter still knows AgentMail.**
  `packages/channel-gateway/src/curie_channel_gateway/mail/adapter.py` imports `AgentMailClient`,
  `AgentMailProvider` and the bounded HTTP helper `request` (which it also uses for
  its platform API calls) from `packages/channel-gateway/src/curie_channel_gateway/mail/agentmail.py`,
  builds `AgentMailProvider` when no provider is passed, and redacts
  `agentmail_api_key` in `MailAdapter._bounded_cause`. The AgentMail settings
  (`AGENTMAIL_*` and `CURIE_MAIL_AGENTMAIL_EGRESS_CIDRS`) live in the neutral
  `packages/channel-gateway/src/curie_channel_gateway/mail/config.py::MailAdapterConfig`.
