# kube-hardware-autoscaler

[![ci](https://github.com/safewords/kube-hardware-autoscaler/actions/workflows/ci.yml/badge.svg)](https://github.com/safewords/kube-hardware-autoscaler/actions/workflows/ci.yml)
[![license](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

**A Kubernetes operator that powers bare-metal nodes on and off based on demand.**

Describe how each machine can be powered (IPMI, Redfish, PiKVM, NanoKVM, JetKVM or
Wake-on-LAN, with fallback between them) and which class of machines may be scaled.
kube-hardware-autoscaler powers machines on when pods can't be scheduled, and drains
and powers them off when they sit idle. It's the cluster-autoscaler idea for hardware
you own.

```yaml
# The machine: how to power it. Named exactly like its Node.
apiVersion: hardware-autoscaler.safewords.com/v1alpha1
kind: NodePowerManagementConfig
metadata:
  name: worker-1
spec:
  nodeName: worker-1
  powerInterfaces:              # tried in order; first success wins
    - driver: ipmi
      credentialsSecretRef: { name: bmc-worker-1 }
      config: { address: 192.168.10.11 }
    - driver: wakeOnLan         # fallback for powering on
      actions: [powerOn]
      config: { macAddress: "aa:bb:cc:dd:ee:01" }
---
# The policy: which class of machines, and when to scale it.
apiVersion: hardware-autoscaler.safewords.com/v1alpha1
kind: NodeScalingPool
metadata:
  name: workers
spec:
  nodeSelector:
    matchLabels: { hardware-autoscaler.safewords.com/pool: workers }
  minOnline: 1
  maxOnline: 4
```

## Features

- **Driver catalog:** `ipmi` (native IPMI v2.0/RMCP+, no `ipmitool`), `redfish`, `pikvm`,
  `nanokvm`, `jetkvm` (via its MQTT integration), `wakeOnLan` (with an in-band shutdown pod, and
  relays on neighbouring nodes for machines on other network segments or sites
  such as VPN-linked locations) and `ping` (status only, via TCP or ICMP). Adding a driver takes one file and one
  catalog line, and the CRD doesn't change.
- **Several interfaces per machine:** tried in priority order, with per-interface timeouts
  and per-operation `actions`. Degraded interfaces show up in status.
- **Explicit membership:** pools select machines by Node label, and deleting a pool drops
  its decisions.
- **Overlapping pools:** a machine selected by several pools is a member of each. Any of
  them can power it on for its own pending pods. It's powered off only when every pool
  selecting it considers it unneeded and is past its own hold.
- **Safety gates before every power action:**
  - The Node must exist.
  - BMCs must report the same system UUID as the Node, or that interface is disabled.
  - An interface reporting Off for a live Node blocks all actions.
  - One config per Node, enforced by the API server.
- **Shutdown or standby:** idle machines are shut down, or with `powerOffMode: Standby`
  suspended to RAM and woken in seconds. `powerOffMode: Auto` uses S3 sleep on machines
  whose kernel offers it and shuts the others down. Either mode falls back to shutdown
  when sleeping fails.
- **Logged-in users:** with `keepOnWhileLoggedIn`, a machine is never scaled down while
  someone has a console or SSH session open on it, as systemd-logind reports.
- **Active hours:** `activeHours` limits when the pools may run a machine (say, a loud
  server only in the daytime, in its own time zone). Outside them it is never woken, and
  once idle it is powered off at once; running work is not interrupted.
- **Power requests:** another application can ask for a machine to be on for a while by
  creating a `PowerRequest` (`nodeName`, `duration: 2h` or `until`). The pools wake it and
  keep it on until the request expires or is deleted. RBAC decides who may ask, and who may
  override a machine's active hours.
- **Demand-driven scaling:** unschedulable pods are bin-packed onto powered-off machines,
  checking resources, node selectors, node affinity and taints. Idle machines are drained
  through the eviction API, which respects PDBs. `safe-to-evict` annotations are honoured.
- **Preferred machines:** `scaleUp.preferredNodes` gives named machines a weight (0-100).
  Machines are powered on in a fixed order: weight (highest first), S3 capability (with
  `preferS3Capable`), size (largest first), then Node name. They're powered off in exactly
  the reverse order.
- **Wake strategies:** instead of that order, a pool can combine strategies by weight to pick the machine to wake:
  `Reachable` (its BMC answers, and how fast), `FastestBoot` and `Reliable` (learned from
  each machine's recent boots), `Standby`, `Largest`, `Smallest`, `Random`, `Priority` and `ActiveHoursRemaining` (not
  a machine whose active hours end before it would be Ready).
  With `hedge`, a boot that is taking too long no longer holds the pending pods: the next
  machine is woken.
- **Knowing when a machine cannot come up:** each machine's time to a first sign of life
  is learned, and a power-on with none after twice that is given up and the next machine
  woken: an unplugged Wake-on-LAN machine costs about a minute, not the full power-on
  timeout. Failures in a row back off longer each time.
- **Boot failures and manual power changes:** a machine that doesn't boot within its
  timeout releases its pools and, unless a human started it, is powered off and backed
  off. A machine powered on by hand is left alone (`LeaveOn`), adopted, or powered back
  off, as configured. Stale decisions never fight a manual power change.
- **Explained decisions:** every power-on, power-off, and reason for doing nothing is recorded
  with its rank and deciding rule. It appears in Events, in the logs, and in the pool's
  `status.recentDecisions`.
- **Admission webhook:** refuses pools that prefer a Node that doesn't exist. The operator
  issues its own certificate, so no cert-manager is needed.
- **Operations:** dry-run mode, Kubernetes events, Prometheus metrics, and a `power` CLI to
  test each interface.

## Install

The chart and the image are published to GHCR:

```sh
helm install kube-hardware-autoscaler oci://ghcr.io/safewords/charts/kube-hardware-autoscaler \
  --namespace kube-hardware-autoscaler --create-namespace \
  --set operator.dryRun=true
```

The image is `ghcr.io/safewords/kube-hardware-autoscaler`. Start in dry-run mode, where power
actions are only logged, and switch it off once the decisions look right.

The image is `ghcr.io/safewords/kube-hardware-autoscaler`, tagged `sha-<commit>` (immutable)
and `main`:

- **Base:** a static musl binary on `alpine:3.24`, with only `ca-certificates` and
  `util-linux-misc` (`nsenter`) added.
- **Platform:** linux/amd64 only.
- **Size:** about 16 MB compressed. The earlier distroless/Debian image was about 20 MB.
- **Uses:** the same image runs the operator, the Wake-on-LAN relay pods, and, by default,
  the in-band shutdown, suspend, sleep-probe and login-check pods.
- **Building locally:** `sh hack/build-image.sh`.

**[How it works](docs/how-it-works.md)** walks a pod from unschedulable to a machine powering on, and an idle machine back to off, with the decisions and events at each step.

The **[setup guide](docs/setup-guide.md)** covers:
- prerequisites and credentials;
- describing machines and verifying their interfaces;
- creating pools;
- the driver and scaling reference;
- troubleshooting.

## CLI

```
kube-hardware-autoscaler run                               # the operator
kube-hardware-autoscaler crds                              # print the CRDs
kube-hardware-autoscaler drivers [--schemas]               # list drivers and their config schemas
kube-hardware-autoscaler power <node> status|on|off|force-off [--via <interface>]
```

## Development

```sh
cargo test                  # unit tests + example manifests validated against the CRDs
cargo clippy --all-targets
sh hack/gen-crds.sh         # regenerate chart CRDs after changing src/crd.rs
helm lint charts/kube-hardware-autoscaler
sh hack/e2e/run.sh          # optional, manual: end-to-end on a local 2-node minikube
```

The optional end-to-end test isn't part of CI. Run it locally when changing the CRDs, RBAC,
the chart or the controllers. It runs the real image and chart against a real API server,
with a fake JetKVM speaking JetKVM's MQTT protocol in place of real hardware. It covers:
- scale-down and scale-up through the fallback chain;
- the CEL admission rules;
- label-based membership and overlapping pools;
- the safety gates: a wrong-machine interface and a missing Node are never acted on.

## License

[Apache-2.0](LICENSE)
