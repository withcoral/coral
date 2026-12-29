---
status: accepted
---

# Coral can sign people in without an identity provider

A shared Coral server needed an OIDC identity provider before the first person could sign in. That is a large first step
for a small team, and some teams have no identity provider at all. A deployment can now use **Built-in Sign-in**
instead, in which a User signs in with a **Sign-in Credential** that Coral checks itself. Built-in Sign-in is a sign-in
mode that every build has, in every Edition, and a team can run with it for good.

A User in such a deployment is an ordinary User. Only the proof differs: the person types a password that Coral checks
itself, where another deployment asks its identity provider.

The decisions behind this record are in [#3457](https://github.com/withcoral/coral/issues/3457).

## A single way to sign in at a time

A deployment has one sign-in mode at a time. With an identity provider, no Sign-in Credential signs anyone in, the
sign-in page offers no choice, and no Organization Owner keeps a separate way in.

A separate way in would serve two cases, and neither needs it. When the identity provider's settings are wrong, the
operator corrects the config file and restarts Coral, which takes no sign-in. When the identity provider is down, a
person who is signed in stays signed in until their session ends, because Coral does not ask the identity provider again
in that time. Only a person who signs in anew must wait for it.

## Coral sends no email

Coral has no mail server, and Built-in Sign-in does not add one. Three rules follow.

- **The first Organization Owner claims the deployment.** While the Organization has no Owner, Coral prints a claim link
  when it starts. The person who opens it sets their email, their name and a password, and is the first User and an
  Organization Owner. When [SCIM Provisioning](0049-a-directory-manages-people-through-stable-coral-user-ids.md) is
  configured and enabled, claiming an email held by an enabled Directory-managed Member who holds no Sign-in Credential
  and no upstream sign-in identifier promotes that existing User to Owner and sets their password, keeping their stable
  User ID and Directory-controlled profile untouched (the name field is optional). A suspended Directory Member cannot
  be claimed. Coral stores nothing for the claim: the link lives in the memory of the Coral Instance that printed it.
  So a restart replaces the link. Each Coral Instance prints its own link and accepts only its own, so the operator
  runs one Coral Instance for the claim. The claim never opens again once an Owner exists.
- **Admission and setting a password are separate.** An Organization Owner can invite a person by email, creating a
  Member with no Sign-in Credential. With [SCIM Provisioning](0049-a-directory-manages-people-through-stable-coral-user-ids.md),
  the Directory can create the Member instead, and new invitations by an Organization Owner require explicit
  permission. In either case the Owner can give the person a **Credential Link** to set a password once. The
  Directory cannot set a password.
- **A person does not recover by themselves.** A person who lost their password asks an Organization Owner, who makes a
  new Credential Link. When no Organization Owner can sign in, the operator runs a command on the host that prints a
  Credential Link for one Owner. Access to the host and the database is already authority over the deployment.

## A person signs in with their email

The person types their email and their password, and Coral compares emails without regard to case. So, with Built-in
Sign-in, an email belongs to at most one current member: a User whose Organization Membership is not removed, whether it
is enabled or disabled. Coral refuses an invite or a change of email that would give two current members the same one.

The first Organization Owner writes their own email at the claim, or claims an enabled Member that the Directory
already provisioned. An Organization Owner sets and changes the email of a person they invite. Coral does not check
that the person holds it. While provisioning is configured, the Directory alone sets the name and email of each User
it manages. A change of email then changes what the person types to sign in. With an identity provider, the provider's
identifier names the User.

## A password, and nothing else

A Sign-in Credential is a password, and a User holds none or one. Coral keeps a one-way hash of the password, never the
password. There is no passkey, because a passkey needs `https` and a domain name that does not change, and never works
with an IP address. There is no second factor. After failed attempts the next attempt waits. A Sign-in Credential never
locks, because a locked person could not recover by themselves. The rules for a password are fixed and have no setting.
A team that needs more uses an identity provider.

## The authorization server takes the password

Every sign-in already begins at the authorization server. It renders each page that takes a password: the sign-in, the
page behind a Credential Link, the claim, the change of a password, and the join after a move to an identity provider.
Reef never receives a password, and an MCP client's sign-in never passes through Reef. The authorization server keeps no
session, so each sign-in of each client asks for the password. The claim and the page behind a Credential Link set a
password and sign nobody in: the person signs in next.

## The move to an identity provider keeps each User, and has no way back

A deployment that starts with Built-in Sign-in can set an identity provider later. Each person then signs in through it.
When the incoming Subject or NameID finds no User, Coral considers these proofs in order. A refusal stops the attempt.

- **A Directory match** joins a provisioned User under the configured mapping when SCIM Provisioning is enabled.
  The person can join without typing a password, even if they have one.
- **A verified email** can join a current invitation with neither a User Identifier nor a Sign-in Credential. A
  retained Directory identifier rules this out even before first sign-in. Under OIDC the identity provider must
  state that the email is verified, unless the operator trusts its emails. A SAML email counts as verified.
- **A password** can join a current User with a Sign-in Credential and no Subject or NameID. Directory identifiers
  alone still allow this proof. While such Users remain, the authorization server offers a page where the person
  types their Coral email and password. A person with no User to join can continue to the usual admission check.

Joining retires the Sign-in Credential and any unused Credential Link together. The User ID does not change, so the
person keeps their Workspace Memberships, Provider Accounts and records.

The page asks for the email because a person's address at the identity provider can differ from their email in Coral.
The first Organization Owner often claims with another address. Nothing merges two Users, so a person who continues as a
new user does not get their old User back. A person who forgot the password asks an Organization Owner for a Credential
Link, sets a new password, and joins. So after the move a Sign-in Credential only joins a User and never signs one in,
and an Organization Owner can still make a Credential Link for a User who holds one and has not joined.

Once every such User has joined or was removed, the page no longer appears.

The move ends no session. A client that is signed in stays signed in until its Refresh Grant ends.

Coral does not start with Built-in Sign-in while any User holds a Subject or NameID. A Directory identifier alone
cannot establish that anyone has signed in through an identity provider, so it leaves Built-in Sign-in available.

## Considered options

- **Built-in Sign-in beside an identity provider**, or a separate way in for one Organization Owner. Rejected: see "A
  single way to sign in at a time".
- **A passkey, or a passkey and a password.** Rejected for now: a first deployment often has no domain name, and a
  change of host name loses every passkey. Nothing rules one out later.
- **Recovery by the person**, with recovery codes or with email. Rejected: Coral cannot reach the person, and a code is
  a second credential to keep.
- **At the move, an equal email alone joins every User.** Coral does not check that a person holds the email that
  an Organization Owner wrote. A User with a password can already have Provider Accounts and records. Joining that
  User requires a Directory match or proof of the password ([#3459](https://github.com/withcoral/coral/issues/3459)).
- **A page that asks for the password only, with no way past it**, shown when the two emails are equal. Rejected: a
  person whose address at the identity provider differs could never join, and a deployment does not go back.
- **An invite with the email of a removed User brings that User back.** Rejected: Coral does not check who holds an
  address, so it cannot know that the person is the same one.
- **A way back to Built-in Sign-in.** Rejected: it would need a new password for every User and a second rule for
  joining them. Moving to a different identity provider needs a migration of its own.
- **Reef renders the pages that take a password.** Rejected: a password would be typed at two origins, and an MCP
  client's sign-in would pass through Reef.
- **Sign-in through GitHub** with an app that Coral registers. Out of this design: Built-in Sign-in already removes the
  first step, and GitHub would be one more identity provider with its own rules.

## Consequences

- An Organization Membership can begin with an invitation or provisioning before the first sign-in.
- With Built-in Sign-in, the first Organization Owner is the person who claimed the deployment. An Organization Owner
  gives the role to another Member before they leave, so this design needs the change of a role. When no Organization
  Owner can sign in, the operator issues a Credential Link for an existing Organization Owner from the host. The claim
  does not open again.
- With Built-in Sign-in, an Organization Owner is the authority for every Sign-in Credential: a Credential Link that
  they make sets or replaces a User's password. With an identity provider, only the identity provider signs a person in.
- A new password ends the User's Refresh Grants, so each client that the person connected signs in again. The Web
  Session in which the person changed it stays.
- A person who uses Reef and an MCP client types the password once for each, and again when each Refresh Grant ends.
- After a move, join existing Users before provisioning them. The Directory cannot adopt them by email.
- An invite always creates a new User. A matching email alone cannot bring back a removed User.
