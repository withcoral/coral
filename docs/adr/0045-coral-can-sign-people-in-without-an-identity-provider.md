---
status: accepted
---

# Coral can sign people in without an identity provider

A shared Coral server needed an OIDC identity provider before the first person could sign in. That is a large first step
for a small team, and some teams have no identity provider at all. A deployment can now use **Built-in Sign-in**
instead, in which a User signs in with a **Sign-in Credential** that Coral holds and checks itself. Built-in Sign-in is
a sign-in mode that every build has, in every Edition, and a team can run with it for good.

A User in such a deployment is an ordinary User. Only the proof differs: the person types a password that Coral holds,
where another deployment asks its identity provider (#3463).

## A single way to sign in at a time

A deployment has one sign-in mode at a time. With an identity provider, Coral checks no Sign-in Credential, the sign-in
page offers no choice, and no Organization Owner keeps a separate way in (#3464).

A separate way in would serve two cases, and neither needs it. When the identity provider's settings are wrong, the
operator corrects the config file and restarts Coral, which takes no sign-in. When the identity provider is down, a
person who is signed in stays signed in until their session ends, because Coral does not ask the identity provider again
in that time. Only a person who signs in anew must wait for it.

## Coral sends no email

Coral has no mail server, and Built-in Sign-in does not add one. Three rules follow.

- **The first Organization Owner claims the deployment.** While the Organization has no Owner, Coral prints a claim link
  when it starts. The person who opens it sets their email, their name and a password, and is the first User and an
  Organization Owner. Coral stores nothing for the claim, and it never opens again once an Owner exists (#3462).
- **An Organization Owner admits every other person.** The Owner writes the person's email, and Coral creates the User
  at once, as a Member with no Sign-in Credential. Coral gives the Owner a **Credential Link**, which lets that one User
  set a password, once. The Owner hands it to the person (#3465).
- **A person does not recover by themselves.** A person who lost their password asks an Organization Owner, who makes a
  new Credential Link. When no Organization Owner can sign in, the operator runs a command on the host that prints a
  Credential Link for one Owner. Access to the host and the database is already authority over the deployment (#3467).

## A person signs in with their email

The person types their email and their password. So, with Built-in Sign-in, an email belongs to at most one current
member: a User whose Organization Membership is not removed, whether it is enabled or disabled. Coral refuses an invite
or a change of email that would give two current members the same one. An Organization Owner writes the email and is the
only one who changes it, and Coral treats it as verified. This departs from the User Profile as it was, in which an
email was never unique and never found a User.

## A password, and nothing else

A Sign-in Credential is a password, and a User holds none or one. Coral keeps a one-way hash of the password, never the
password. There is no passkey, because a passkey needs `https` and a domain name that does not change, and there is no
second factor. After failed attempts the next attempt waits, and a Sign-in Credential never locks. The rules for a
password are fixed and have no setting. A team that needs more uses an identity provider (#3466).

## The authorization server takes the password

Every sign-in already begins at the authorization server. It renders each page that takes a password: the sign-in, the
page behind a Credential Link, the claim, and the change of a password. Reef never receives a password, and an MCP
client's sign-in never passes through Reef. The authorization server keeps no session, so each sign-in of each client
asks for the password (#3469).

## The move to an identity provider keeps each User, and has no way back

A deployment that starts with Built-in Sign-in can set an identity provider later. Each person then signs in through it.
When that sign-in finds no User, Coral joins it to the one current member who has the same verified email and still
holds a Sign-in Credential, and deletes the credential. The User ID does not change, so the person keeps their Workspace
Memberships, their Provider Accounts and their records. The join happens once for a User, and from then on only the
identity provider's own identifier finds that User (#3468).

This is the one moment at which an email from an identity provider finds a User, and only a person who has set a
password joins by it.

A person the email does not find becomes a new User, as at any first sign-in, and nothing merges two Users. That
includes a person who was invited and never accepted: an Organization Owner removes the User that the invite made. After
the move, Coral checks no Sign-in Credential: one that remains only marks a User who has not joined yet.

A deployment does not go back. Coral does not start with Built-in Sign-in while a User holds an identifier from an
identity provider.

## Considered options

- **Built-in Sign-in beside an identity provider**, or a separate way in for one Organization Owner. Rejected: see "A
  single way to sign in at a time".
- **A passkey, or a passkey and a password.** Rejected for now: a first deployment often has no domain name, and a
  change of host name loses every passkey. Nothing rules one out later.
- **Recovery by the person**, with recovery codes or with email. Rejected: Coral cannot reach the person, and a code is
  a second credential to keep.
- **At the move, the person types their old password once**, so that the person proves both identities in one browser.
  It is the most common approach among the products surveyed (#3459). Rejected: it asks a step of every person, and the
  Organization Owner already wrote each email. The join by email is limited instead.
- **A way back to Built-in Sign-in.** Rejected: it would need a new password for every User and a second rule for
  joining them. When an identity provider is gone for good, the operator sets up another, and each person is a new User.
- **Reef renders the pages that take a password.** Rejected: a password would be typed at two origins, and an MCP
  client's sign-in would pass through Reef.
- **Sign-in through GitHub** with an app that Coral registers. Out of this design: Built-in Sign-in already removes the
  first step, and GitHub would be one more identity provider with its own rules (#3471).

## Consequences

- An Organization Membership can begin with an invite, not only with a first sign-in.
- With Built-in Sign-in, the Organization Owner is the person who claimed the deployment. This design adds no way to
  change a role. An Owner who leaves hands their User over. Signed in as that User, they change its email and its name
  to the next person's, and make a new Credential Link for that person. When the only Owner has already left, the
  operator does the same, after the command on the host lets them in (#3467, #3473).
- A new password ends the User's Refresh Grants, so each client that the person connected signs in again. The Web
  Session in which the person changed it stays (#3467).
- A person who uses Reef and an MCP client types the password once for each, and again when each Refresh Grant ends.
- An invite with the email of a removed User brings that User back, with the same User ID.
