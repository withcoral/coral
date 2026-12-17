---
status: accepted
---

# An AWS Marketplace Agreement sets the Edition as a License does

This extends ADR 0038. A buyer who buys the Enterprise Edition on AWS Marketplace holds a Marketplace Agreement, not
a License. Coral learns of it from AWS License Manager, so a self-hosted deployment has a second source of its Edition.
The check runs only when the operator turns it on in `config.toml`, as a deployment from the Enterprise listing is
meant to; without it, Coral never calls AWS. Every AWS Marketplace license has the same issuer, so a released build trusts only the Enterprise
listing, and only License Manager itself: another listing, or a server that is not AWS, must not set the Edition. Coral
calls as whatever AWS identity it runs as, in any account, since AWS decides by the caller's account. A check gives
the license's one unit straight back, so that every Coral Instance can check; a check-in that fails leaves it held for
a while, and Coral warns. Coral trusts License Manager's answer, which comes unsigned. The calls are in
[#3267](https://github.com/withcoral/coral/issues/3267).

The rule is a Commercial License's: the agreement covers a build whose Release Date is on or before the agreement's
end, whatever the clock says. Coral saves the end in its database (ADR 0033), for every Coral Instance to read. When
the check fails, a Coral Instance starts on the saved end if it covers the build, with a warning. With no covering end,
Coral refuses to start, for the reason ADR 0038 gives: a rolling deploy must not retire a covered build for one whose
Enterprise Features fail. The refusal names the fix for each failure Coral knows, and points a buyer who will not let Coral call
AWS to a direct contract and a License.

A deployment may configure a License and an agreement together. Coral runs as Enterprise when either covers the build,
and logs the other's refusal as a warning. An agreement outlasts an Evaluation License, which would stop Coral. A
configuration error in either source, such as a License variable that is not set, no region to call AWS in, or an
agreement setting that a released build refuses, still refuses the start: it is the operator's mistake, which the other source must not hide until it lapses. The agreement
cannot be set beside `[cloud]`, as a License cannot.

The rule, the saved end and the refusal belong to no one marketplace. Only the check is AWS's, so a later marketplace
adds its own check and settings, and keeps the rest.

## Considered options

- **Hold the unit between checks.** Rejected: the license has one unit, so a Coral Instance that held it would stop
  every other one from checking.
- **Start as Community when the check fails.** Rejected for the reason ADR 0038 rejects it for an expired License.
- **Compare the end with the clock.** Rejected: the Coral Enterprise Terms grant the same post-term right as a
  Commercial License, so the agreement must cover the builds released before its end.
- **Name the buyer's AWS account in config, and check the credentials against it.** Rejected: AWS ties the entitlement
  to the caller's account already, and a buyer would have one more setting to get wrong.
- **Keep the end in each Coral Instance's memory alone.** Rejected: a replica that starts while AWS is down, or while
  another holds the unit, would refuse to start.
- **Let one source cover for a configuration error in the other.** Rejected: the error would stay hidden until the
  covering source lapsed, and then refuse a start for a reason long past.

## Consequences

- A deployment from the Enterprise listing needs an IAM role that may consume License Manager licenses, License
  Manager's service-linked role, and a network route to License Manager. Its docs and its refusals say so.
- Replicas that start at once race for the one unit. Until one Coral Instance checks at a time, a first install with
  several replicas may see some of them refuse once and start on their restart.
- A running Coral never stops or drops to Community because a check fails.
- AWS is the record of each agreement. Coral keeps only its end.
