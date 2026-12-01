---
status: accepted
---

# Each protobuf API works with the previous release, in both directions

The Helm chart ([ADR 0042](0042-the-enterprise-install-ships-as-one-helm-chart-versioned-with-coral.md)) upgrades
Coral Instances, Reef and Run Executors with a rolling update. Helm rolls them together, in no order, so for a while a
new Reef talks to an old Coral Instance and an old Reef to a new one. So every protobuf API that Coral serves, the
private management interface that Reef calls and the Run Executor link, works with a peer one release back, in both directions.

**The wire.** A change never deletes a method or a service, never changes the wire type of a field, and reserves the
number of a field or an enum value it removes. CI compares each module with the newest release and fails on any of
these ([#3433](https://github.com/withcoral/coral/issues/3433)). A field or an enum value may change its name, since
Reef speaks binary gRPC and that name is not on the wire. A method or a service may not change its name or its
package, since both are in its gRPC path.

**The meaning.** Buf cannot see what a peer relies on, so each change also follows these rules:

- **A new method or field takes two steps**: one release serves it, and the next relies on it. It takes one step when
  the side that relies on it also works without it: Reef treats `UNIMPLEMENTED` or an unset field as the older
  behavior, and a Coral Instance treats an unset request field as an older Reef meant it.
- **A removal goes in reverse**: one release stops relying on it, and the next removes it. Removing a method or a
  service needs an exception in the check for that one release, which the next release deletes.
- The Run Executor link keeps the protocol level of [ADR 0027](0027-run-executors-compile-and-execute-programs.md), and
  its own steps for a message, a field and a global. The wire rules apply to it too.

## Considered Options

- **Buf's `PACKAGE` rules**: they also reject a rename and the removal of a field whose number is reserved, though
  neither changes the wire, so they would block the second step of a removal.
- **Roll one side first**, so that Reef never meets an older Coral Instance: Helm gives no order between Deployments,
  and a customer's GitOps tool may not either.
- **Lint alone**, as before: nothing would catch a break before an upgrade failed.
