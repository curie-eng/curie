# 322. Service installations link accounts through GitHub sign-in

Date: 2026-12-29

Status: Accepted

Accepted on 2026-12-29 with explicit maintainer approval from
yichenzhang-curietech in
[PR #6524](https://github.com/curie-eng/curie/pull/6524#issuecomment-8212403997),
including the risk of a forwarded link. The realizing code paths are
`curie_api.factory_account_link`, `curie_api.identity.account_linking`,
`curie_api.routers.identity_connect` and
`curie_worker.factory_steering.FactorySteeringClient`.

This ADR partially amends
[ADR 0281](0281-personal-mode-refusals-offer-self-service-account-linking.md):
decision 1's sentence "Service mode is unchanged: it issues no token and offers
no link under this ADR", and alternative 7's reason, "service mode has no
per-person billing at stake". It builds on
[ADR 0166](0166-tenant-boundary-and-principal-identity-land-together.md),
[ADR 0198](0198-identity-links-live-in-provider-identity-namespaces.md),
[ADR 0220](0220-one-identity-provider-decides-who-may-invoke-and-approve-on-every-channel.md),
[ADR 0291](0291-a-public-slack-thread-for-each-factory-run.md) and
[ADR 0304](0304-a-factory-ask-is-addressed-to-a-person.md).

## Context

ADR 0281 left service mode out on purpose. Its reason was billing: a service run
costs the installation, not a person. Since then, recognizing a person in Slack
decides more than billing. ADR 0291 decision 3 accepts guidance only from a
sender with a linked code-host account, and ADR 0304 mentions a person in Slack
only through an active link.

A service-mode installation cannot create those links:

1. No route or command creates a Slack link. An operator can map a GitHub account
   (`admin_mapped`), but only to a principal that already exists.
2. A principal is created by a directory or by a Console organization sign-in.
   An installation that has neither holds no principal, so there is nobody to
   link.
3. ADR 0281's flow starts from a personal-mode refusal and signs in through the
   Console's OIDC provider.

So every Slack answer is refused there, and nobody can change that. The factory
already has one sign-in that works for each of its users: they have accounts on
the code host, and the factory's GitHub App can ask them to prove which one.

## Decision

**On a service-mode installation without a directory, a person whose Slack
message is refused for a missing account link receives a private link, signs in
with the factory's GitHub App and confirms. Curie links that Slack account and
that GitHub account to one principal. Linking grants nothing by itself.**

1. **Offer.** A mention in a factory run's thread that is refused
   `sender_unverified` for reason `no_link`, or `code_host_identity_missing` for
   a person without a GitHub link, issues an ADR 0220 section 3 connect token.
   The token keeps its properties: single use, 10 minutes, stored hashed, bound
   to the sender ADR 0198 decision 6 derives from the verified event, spaced and
   capped per account. The link is sent only in an ephemeral message to that
   sender. The thread says that the message was not used and why. The original
   message is not replayed.
2. **GitHub sign-in is the sign-in.** The page opens GitHub's user authorization
   for the factory App with a state and a PKCE challenge, both bound to that
   browser and to the token, and used once. Curie reads the numeric account id
   and login, revokes the user token and stores no GitHub credential. The
   principal is keyed by the issuer `github-app:<host>` and the numeric id. That
   issuer is not a URL, so no OIDC sign-in can produce it, and this sign-in
   creates no Console session.
3. **Confirmation.** Nothing is linked before an explicit, CSRF-bound
   confirmation by the browser that signed in. The page names both accounts and
   says that anyone who uses the Slack account will be able to act in the factory
   with the GitHub account's permissions.
4. **One person, one pair.** Both links are written in one transaction with
   source `provider_event_verified` and an audit row each. The confirmation is
   refused, with nothing written, when either account belongs to someone else,
   or when the person already has another Slack account in that workspace or
   another GitHub account on that host. A link is never moved. It ends only when
   an operator removes it, and then the account can be linked again.
5. **No new permission.** A link says who someone is. What they may do is still
   read from the code host each time they act, as ADR 0291 decision 3 requires.
6. **Operator control.** Linking is offered only when the App client id, its
   client secret and an `https` public address are configured; until then the
   private message names the settings that are missing. One setting turns it off:
   no new link is issued and open links stop working, while existing links stay.
   An operator can list the links and remove one.
7. **Scope.** Personal mode keeps ADR 0281. A tenant with a configured identity
   provider keeps ADR 0220: this flow is not offered there. Only GitHub
   repositories on the configured host qualify.

## Accepted risk: a forwarded link

As in ADR 0281 decision 7, the Slack side is proven by the event that requested
the link, not in the browser. A member of the workspace can request a link for
their own Slack account and talk a colleague into opening it, signing in and
confirming. Their Slack account would then act with the colleague's repository
permission in the factory until an operator removes the link.

Four things limit this. The page names the Slack account that will be linked,
beside the warning. The confirmation is explicit. A colleague who has already
linked their own Slack account is refused by decision 4. The audit and the
operator's list show the pair. The reverse is not possible: a link for a Slack
account is only ever shown to that account, so nobody can take over another
person's Slack account, and a GitHub account is linked only after signing in to
it.

Alternative 1 removes this risk at the cost of more setup.

## Consequences

1. A person becomes recognizable in Slack without an operator, and the same pair
   lets the factory mention the person who applied a label.
2. The factory's GitHub App needs a callback URL and a client secret. Without the
   client settings or the public address the refusals stay as they are, plus a
   message that says what is missing. Curie cannot see whether the callback URL
   is registered: without it GitHub shows the person an error after they open the
   sign-in, and nothing is linked.
3. The people of such an installation are keyed by GitHub accounts. If it later
   adds an organization sign-in, that sign-in creates separate principals; an
   operator removes the old links before the accounts can be linked to them.
4. A GitHub account an operator already mapped to a principal cannot be linked
   this way until the operator removes that mapping.
5. A person cannot remove their own link in service mode; the operator does.

## Alternatives considered

1. **Also sign in with Slack in the browser.** It would prove both accounts in
   one browser and remove the forwarding risk. Not chosen for now: every operator
   would have to add a redirect URL, a client secret and user scopes to the Slack
   app, and every person would sign in twice. It can be added later in front of
   the confirmation without changing any link.
2. **Type a code from the page into Slack.** It would narrow the same risk.
   ADR 0220 alternative 5 rejected typed codes for their friction, and a person
   who can be talked into confirming can be talked into passing on a code.
3. **Require organization sign-in (OIDC) first.** Rejected: it leaves every
   installation without one where it is today, and it does not prove the GitHub
   account.
4. **Let an operator map Slack accounts.** Rejected as the only way: the operator
   would have to assert both accounts for every person. It remains possible as a
   later addition under `admin_mapped`.
5. **Match Slack and GitHub accounts by email or name.** Rejected: ADR 0166
   forbids it, and people can edit both.
