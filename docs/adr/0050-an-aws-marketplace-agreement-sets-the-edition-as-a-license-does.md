---
status: accepted
---

# An AWS Marketplace Agreement sets the Edition as a License does

This extends ADR 0038. A buyer who buys the Enterprise Edition on AWS Marketplace holds a Marketplace Agreement, not
a License. Coral learns of it from AWS License Manager, so a self-hosted deployment has a second source of its Edition.
`[license.aws_marketplace]` turns the check on with the listing's product ID, and only the Enterprise listing sets it.
A Community or direct install never sets it, so it never calls AWS. Every AWS Marketplace license has the same
issuer, so a released build accepts the Enterprise listing's product ID alone, and refuses the `endpoint` setting,
which is for tests: either would let another listing, or a server that is not AWS, set the Edition.

At startup, Coral checks out the listing's one unit with `CheckoutLicense` (`PROVISIONAL`, the AWS Marketplace issuer,
the `enterprise` entitlement), reads the license's `Validity.End` with `GetLicense`, and checks the unit straight back
in with `CheckInLicense`. It calls License Manager in the region it runs in, as the AWS identity of its pod, from any
account: AWS decides by the caller's account. It never keeps the unit, so `ExtendLicenseConsumption` is not used, and
a provisional checkout returns no signed token, so Coral trusts the API's answer.

`Validity.End` equals the agreement's end. Coral saves it in its database, in a general table of Marketplace Agreement
ends (ADR 0033), for every Coral Instance to read. The rule is a Commercial License's: the agreement covers a build
whose Release Date is on or before the end's UTC date, whatever the clock says. When the check fails, a Coral Instance
starts on the saved end if it covers the build, with a warning. With no covering end, Coral refuses to start, for the
reason ADR 0038 gives: a rolling deploy must not retire a covered build for one whose Enterprise Features fail. The
refusal names the fix for its failure: License Manager's service-linked role, IAM, a network route to License Manager,
or an entitlement. It also points a buyer who will not let Coral call AWS to a direct contract and a License.

A deployment may configure a License and an agreement together. Coral runs as Enterprise when either covers the build,
and logs the other's refusal as a warning. An agreement outlasts an Evaluation License, which would stop Coral. The
agreement cannot be set beside `[cloud]`, as a License cannot.

The rule, the saved end and the refusal belong to no one marketplace. Only the check is AWS's, so a later marketplace
adds its own check and settings, and keeps the rest.

## Considered options

- **Hold the unit and extend it with `ExtendLicenseConsumption`.** Rejected: the license has one unit, so a Coral
  Instance that held it would stop every other one from checking.
- **Start as Community when the check fails.** Rejected for the reason ADR 0038 rejects it for an expired License.
- **Compare the end with the clock.** Rejected: the Coral Enterprise Terms grant the same post-term right as a
  Commercial License, so the agreement must cover the builds released before its end.
- **Name the buyer's AWS account in config, and check the credentials against it.** Rejected: AWS ties the entitlement
  to the caller's account already, and a buyer would have one more setting to get wrong.
- **Keep the end in each Coral Instance's memory alone.** Rejected: a replica that starts while AWS is down, or while
  another holds the unit, would refuse to start.

## Consequences

- A deployment from the Enterprise listing needs an IAM role with `AWSLicenseManagerConsumptionPolicy`, License
  Manager's service-linked role, and a network route to License Manager. Its docs and its refusals say so.
- Replicas that start at once race for the one unit. The loser retries a few times, then starts on the saved end.
  Until a database lock lets one Coral Instance check at a time, a first install with several replicas may see some of
  them refuse once and start on their restart.
- A running Coral never stops or drops to Community because a check fails. The hourly recheck is its own change.
- AWS is the record of each agreement. Coral keeps only its end.
