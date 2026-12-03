# How kube-hardware-autoscaler works

This is the walkthrough: what happens, in order, from a pod that can't be
scheduled to a machine powering on, and from an idle machine to a machine that
is off again, with the objects, events and messages you will see at each step.
The [setup guide](setup-guide.md) is the reference for every field; this page
links to it rather than repeating it.

- [The pieces](#the-pieces)
- [The example cluster](#the-example-cluster)
- [Scaling up, step by step](#scaling-up-step-by-step)
- [How many machines, and which](#how-many-machines-and-which)
- [Scaling down, step by step](#scaling-down-step-by-step)
- [What stops a scale-down](#what-stops-a-scale-down)
- [Two pools over the same machines](#two-pools-over-the-same-machines)
- [Picking a machine by strategy](#picking-a-machine-by-strategy)
- [A machine that doesn't come up](#a-machine-that-doesnt-come-up)
- [An application asks for a machine](#an-application-asks-for-a-machine)
- [Reading what it decided](#reading-what-it-decided)

Timestamps and numbers in the examples are illustrative; the message formats
are the operator's own.

## The pieces

Three custom resources, all in `hardware-autoscaler.safewords.com/v1alpha1`:

| Resource | Scope | What it is |
|---|---|---|
| `NodePowerManagementConfig` (`npmc`) | cluster | One machine: how to power it (an ordered list of interfaces) and its lifecycle settings. Named exactly like its Node. |
| `NodeScalingPool` | cluster | A policy: which machines (by Node label), how many may or must be on, and when to scale. |
| `PowerRequest` (`pwr`) | namespaced | An application asking for one machine to be on for a while. |

Two controllers do the work, and they never talk to each other directly. They
communicate through one field, the machine's `status.scalingDecision`:

```mermaid
flowchart TD
    subgraph inputs[" "]
        pods["Unschedulable pods"]
        nodes["Nodes: labels, taints,<br/>allocatable, Ready"]
        reqs["PowerRequests"]
    end
    planner["<b>NodeScalingPool controller</b> (the planner)<br/>every 15 s, per pool<br/>which pods wait and where they fit;<br/>which machines are idle and where their pods could go"]
    decision[("npmc.status.scalingDecision<br/>{pool, target: On | Off, reason}")]
    executor["<b>NodePowerManagementConfig controller</b> (the executor)<br/>every 10-60 s, per machine<br/>safety gates, then power on,<br/>or cordon, drain and power off"]
    hw["Power interfaces<br/>ipmi, redfish, KVMs, Wake-on-LAN"]
    pods --> planner
    nodes --> planner
    reqs --> planner
    planner -- writes --> decision
    decision -- reads --> executor
    executor -- "PowerOn / PowerOff / ForceOff" --> hw
    executor -. "status: phase, power,<br/>boot history, probes" .-> planner
```

The planner never touches hardware and the executor never decides demand. That
split is what lets the executor refuse a decision: if a safety gate fails (no
Node, an interface pointing at the wrong machine, a power reading that
contradicts a live kubelet), the decision stays recorded and nothing happens.
See [Safety gates](setup-guide.md#safety-gates).

The machine itself moves through these phases (`kubectl get npmc` shows them):

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Off
    Off --> PoweringOn: PowerOn
    Standby --> PoweringOn: wake
    PoweringOn --> On: Node Ready
    PoweringOn --> Off: no sign of life,<br/>power-on released
    PoweringOn --> BootFailed: not Ready within<br/>bootTimeoutSeconds
    BootFailed --> On: Node Ready after all
    BootFailed --> Off: powered off, backed off
    On --> Draining: scale-down decided,<br/>login check, cordon
    Draining --> On: drain failed or someone<br/>logged in, uncordon
    Draining --> PoweringOff: pods gone
    PoweringOff --> Off: shutdown<br/>(forced after timeout)
    PoweringOff --> Standby: suspended to RAM
```

`Unknown` (no interface can read the power yet) and `Error` (a power action
failed; retried) are left out of the diagram.

## The example cluster

Three identical GPU servers, `worker-1` to `worker-3`, 16 CPU and 64 GiB each.
`worker-1` has a BMC; the others only have Wake-on-LAN. Each one is described
once:

```yaml
apiVersion: hardware-autoscaler.safewords.com/v1alpha1
kind: NodePowerManagementConfig
metadata:
  name: worker-1            # must equal spec.nodeName
spec:
  nodeName: worker-1
  powerPolicy: Auto         # the pools may switch it; AlwaysOn / AlwaysOff override them
  powerInterfaces:
    - driver: ipmi
      credentialsSecretRef: { name: bmc-worker-1 }
      config: { address: 10.0.10.11 }
  lifecycle:
    powerOffMode: Auto      # suspend to RAM where S3 works, otherwise shut down
    bootTimeoutSeconds: 900
---
apiVersion: hardware-autoscaler.safewords.com/v1alpha1
kind: NodePowerManagementConfig
metadata:
  name: worker-2
spec:
  nodeName: worker-2
  powerInterfaces:
    - driver: wakeOnLan
      config: { macAddress: "aa:bb:cc:dd:ee:02" }
    - driver: ping           # status only: lets the operator see it come up
      actions: [status]
      config: { address: 10.0.10.12, method: icmp }
```

(`worker-3` is the same as `worker-2` with its own MAC and address.)

They join a pool by Node label:

```sh
kubectl label node worker-1 worker-2 worker-3 hardware-autoscaler.safewords.com/pool=gpu
```

```yaml
apiVersion: hardware-autoscaler.safewords.com/v1alpha1
kind: NodeScalingPool
metadata:
  name: gpu
spec:
  nodeSelector:
    matchLabels: { hardware-autoscaler.safewords.com/pool: gpu }
  minOnline: 0
  maxOnline: 3
  scaleUp:
    pendingPodGraceSeconds: 30
    maxNodesPerStep: 3
    preferredNodes:
      - { name: worker-1, weight: 100 }   # wake first, power off last
      - { name: worker-2, weight: 50 }
  scaleDown:
    utilizationThresholdPercent: 50
    unneededSeconds: 600
    holdAfterPowerOnSeconds: 600
```

All three are off:

```
$ kubectl get npmc
NAME       POOL   POLICY   VIA         PHASE   POWER
worker-1   gpu    Auto     ipmi        Off     Off
worker-2   gpu    Auto     wakeOnLan   Off     Off
worker-3   gpu    Auto     wakeOnLan   Off     Off
```

## Scaling up, step by step

A Job is created that asks for a GPU and 10 CPU:

```yaml
spec:
  template:
    spec:
      nodeSelector: { hardware-autoscaler.safewords.com/pool: gpu }
      containers:
        - name: encode
          resources:
            requests: { cpu: "10", memory: 24Gi }
```

```mermaid
sequenceDiagram
    autonumber
    participant S as Scheduler
    participant P as Pool gpu (planner)
    participant M as npmc worker-1 (executor)
    participant B as worker-1 BMC
    participant N as Node worker-1
    S->>S: 12:00:00 no node fits: PodScheduled=False, Unschedulable
    P->>P: 12:00:15 pod seen, inside pendingPodGraceSeconds (30): wait
    P->>P: 12:00:30 fits worker-1 (rank 1), nothing booting
    P->>M: scalingDecision {pool: gpu, target: On, reason}
    M->>M: safety gates
    M->>B: PowerOn via ipmi
    Note over M: phase PoweringOn
    B-->>N: machine boots
    N-->>M: 12:03:05 Node Ready
    Note over M: phase On, own cordon removed, boot of 154 s recorded
    S->>N: pod bound to worker-1
```

**12:00:00, the scheduler gives up.** No Ready node fits, so the pod gets
`PodScheduled=False, reason=Unschedulable`. This condition is the only signal
the operator listens to. It doesn't predict load, and it ignores pods that are
merely `Pending` for other reasons (bound, gated by `schedulingGates`, or being
deleted).

**12:00:00 to 12:00:30, the grace period.** The planner sees the pod but leaves
it for `pendingPodGraceSeconds` (30). A pod that a node coming free would have
scheduled anyway doesn't wake a machine.

**12:00:30, the planner decides.** On its next pass it:

1. Keeps only the pending pods that fit at least one member that is off and
   `Auto`, or already booting. A pod that fits none of this pool's machines
   (wrong `nodeSelector`, an untolerated taint, too big) is somebody else's
   problem and is not counted.
2. Places those pods, largest first, into capacity that's **already booting**.
3. Places what's left on machines that are off, in the pool's wake order, and
   marks each one it opens.

Here, `worker-1` ranks first (weight 100), and the pod fits it. The planner
writes the decision on `worker-1`'s NodePowerManagementConfig:

```yaml
status:
  scalingDecision:
    pool: gpu
    target: On
    reason: "unschedulable pod media/encode-7k2xq; #1 of 3 to power on, over worker-2 by weight (100 vs 50)"
```

and emits a `ScaleUpSelected` Event on both the pool and the machine. The
reason always names the runner-up and the rule that separated them, so "why
this machine and not that one" is answered in the record.

**12:00:31, the executor powers it on.** It runs the gates, then calls
`PowerOn` on the first interface that supports it, `ipmi`, and records
`status.lastPowerAction` with `via: ipmi`. The phase becomes `PoweringOn`.

**12:03:05, the Node is Ready.** The kubelet registers, the phase becomes `On`,
and if the operator cordoned this Node when it last powered it off, it removes
that cordon and its `powered-off` marker (`OperatorMarksCleared`). The
scheduler places the pod; the autoscaler isn't involved in that.

The boot took 154 s. That goes into `status.bootHistory`, which later teaches
the [`FastestBoot`/`Reliable` strategies](#picking-a-machine-by-strategy) and
the [learned power-on timeout](setup-guide.md#finding-out-fast-that-a-machine-cannot-come-up).

**While it was booting**, the pool counted `worker-1` as capacity on its way.
Another pod that went pending at 12:01 and fits in the remaining 6 CPU did not
wake `worker-2`; the decision for that pass reads
`1 pending pod(s) fit capacity already powering on`.

## How many machines, and which

The planner bin-packs. It doesn't wake one machine per pod. Say three pods go
unschedulable together, asking for 10, 6 and 6 CPU, on 16-CPU machines that
are all off:

| Pod (largest first) | Booting capacity | Decision |
|---|---|---|
| 10 CPU | none | open `worker-1` (rank 1); 6 CPU left on it |
| 6 CPU | `worker-1`: 6 free | fits; 0 left |
| 6 CPU | `worker-1`: 0 free | open `worker-2` (rank 2); 10 left |

Two machines are woken, not three. A pod fits a machine only when its CPU,
memory and extended resources (GPUs, for instance) fit the machine's
allocatable, and its `nodeSelector`, required node affinity and tolerations
match the Node's labels and taints. Those are remembered in the machine's
status, so they're known while it's off.

Three limits cap a pass. A pod they leave waiting is named in the decision:

| Limit | Decision when it bites |
|---|---|
| `maxOnline` | `pod media/encode-x waits: maxOnline (3) reached` |
| `scaleUp.maxNodesPerStep` | `pod media/encode-x waits: maxNodesPerStep (3) reached this cycle`, and the next pass picks it up |
| nothing fits | `pod media/encode-x waits: fits no machine that is off and Auto` |

Two things wake machines regardless of pods: `minOnline` (decision
`pool below minOnline (1); #1 of 3 to power on, ...`) and an active
[PowerRequest](#an-application-asks-for-a-machine).

**Wake order** without strategies is fixed: `preferredNodes` weight, highest
first; then, with `preferS3Capable`, machines that can suspend to RAM; then size,
largest first; then Node name. Scale-down uses exactly the reverse, so the
machine you most want on is the last to go. With `scaleUp.strategies` the
order is a score instead; see [below](#picking-a-machine-by-strategy).

## Scaling down, step by step

The job finishes at 12:40. `worker-1` keeps two small pods, 3 CPU and 10 GiB
in all.

**Is it needed?** On every pass the planner computes each online member's
utilization: the larger of its CPU and memory **requests** as a share of
allocatable. Requests, not live usage. Here that's max(3/16, 10/64) = 19 %,
under `utilizationThresholdPercent` (50), so `worker-1` is *unneeded since
12:40:15*. Its line in the pool's details:

```
worker-1: #3 to power off (...); unneeded since 12:40:15, eligible at 12:50:15
```

Going back above 50 % at any point resets the timer.

**12:50:15, the timer runs out** (`unneededSeconds`: 600, or the machine's own
`lifecycle.unneededSeconds`). The planner checks, in order:

1. Nothing holds the whole pool: no power-on this pass, no pending pod for it,
   no member booting, and the last power-on was more than
   `holdAfterPowerOnSeconds` ago.
2. No other pool selecting this machine still needs it
   ([overlapping pools](#two-pools-over-the-same-machines)).
3. `scaleDown.maxNodesPerStep` isn't already used up by machines draining.
4. `minOnline` still holds without it.
5. **Its pods would fit elsewhere.** It simulates evicting each movable pod
   onto the other online members and onto always-on Nodes outside any pool,
   checking resources, selectors and taints. If one pod has nowhere to go, the
   machine stays: `kept: its pods would not fit elsewhere`.

```mermaid
flowchart TD
    u{"utilization below<br/>threshold?"} -- no --> busy["busy; timer reset"]
    u -- yes --> t{"unneeded for<br/>unneededSeconds?<br/>(at once outside activeHours)"}
    t -- no --> wait["unneeded since …, eligible at …"]
    t -- yes --> h{"pool held?<br/>pending pods, booting,<br/>holdAfterPowerOn"}
    h -- yes --> held["scale-down held (…)"]
    h -- no --> o{"every other pool<br/>lists it releasable?"}
    o -- no --> kept1["kept: needed by pool …"]
    o -- yes --> st{"maxNodesPerStep<br/>left, minOnline met?"}
    st -- no --> kept2["kept: maxNodesPerStep / minOnline"]
    st -- yes --> fit{"its pods fit on the<br/>other online nodes?"}
    fit -- no --> kept3["kept: its pods would not fit elsewhere"]
    fit -- yes --> off["scalingDecision target: Off"]
```

All pass, so:

```yaml
scalingDecision:
  pool: gpu
  target: Off
  reason: "utilization 19% below 50% for 600s; #1 of 1 to power off, the only machine eligible"
```

plus a `ScaleDownSelected` Event.

**12:50:16, the executor drains it:**

1. **Login check.** With `lifecycle.keepOnWhileLoggedIn`, a short-lived pod
   reads the machine's logind sessions. If someone is on the console or SSH'd
   in, the scale-down is called off (`LoggedIn` Event) and the machine is
   rechecked in 5 minutes.
2. **Cordon** the Node, annotated as cordoned by the operator, so it alone
   will lift that cordon later. Phase `Draining`, Event
   `cordoned node worker-1; evicting pods`.
3. **Evict** through the Eviction API, so PodDisruptionBudgets are honoured.
   A 429 from a PDB is simply retried on the next pass. DaemonSet and mirror
   pods are left alone. A pod annotated `safe-to-evict: "false"` (either
   `hardware-autoscaler.safewords.com/` or `cluster-autoscaler.kubernetes.io/`),
   or one with no controller, **blocks** the drain. If pods are still there
   after `lifecycle.drainTimeoutSeconds` (300), the drain is abandoned: the
   Node is uncordoned, a `DrainFailed` Event is emitted, and the pool doesn't
   try that machine again for `drainFailureBackoffSeconds`. With
   `lifecycle.forceAfterDrainTimeout: true` it is powered off anyway
   (`DrainTimeout`).
4. With `powerOffMode: Auto`, the first time, **probe S3**: does this kernel
   offer suspend to RAM?
5. **Login check again**, right before the power goes.
6. **Power off.** Phase `PoweringOff`, then either:
   - **shutdown**: a graceful request (ACPI via the BMC, or an in-band
     shutdown pod for Wake-on-LAN machines), forced off if it's still up after
     `shutdownTimeoutSeconds` (300). Phase `Off`.
   - **standby** (S3): an in-band suspend pod. Phase `Standby` once the Node
     goes quiet. Waking takes seconds, not minutes. A machine that won't stay
     asleep falls back to shutdown.

```mermaid
flowchart LR
    d["target: Off"] --> l1{"anyone<br/>logged in?"}
    l1 -- yes --> keep["call off, LoggedIn,<br/>recheck in 5 min"]
    l1 -- no --> c["cordon<br/>(phase Draining)"] --> e["evict via<br/>Eviction API"]
    e --> g{"pods gone?"}
    g -- "blocked past<br/>drainTimeoutSeconds" --> f["uncordon, DrainFailed,<br/>backoff"]
    g -- yes --> s3{"S3 available<br/>and wanted?"}
    s3 -- yes --> sb["suspend pod<br/>→ Standby"]
    s3 -- no --> l2{"logged in<br/>now?"}
    l2 -- yes --> keep
    l2 -- no --> sd["graceful off,<br/>forced after timeout<br/>→ Off"]
```

The Node object stays, cordoned, with its labels and allocatable intact. That
is how the planner knows what would fit there next time.

## What stops a scale-down

When an idle machine stays on, the pool says why. In the pool's
`status.recentDecisions` and its `ScaleDownBlocked` Events, the message names
the hold and every unneeded machine it's holding:

| Message | Meaning |
|---|---|
| `scale-down held (2 pending pod(s)): ...` | pods this pool would wake a machine for are waiting; nothing goes while they do |
| `scale-down held (nodes booting): ...` | a member is still booting |
| `scale-down held (holding after power-on until 13:12:56Z): ...` | `holdAfterPowerOnSeconds` after the pool's last power-on |
| `worker-2 busy: utilization 62% >= 50%` | not idle |
| `worker-2 busy: blocked by media/x (annotated safe-to-evict=false)` | a pod that mustn't be evicted |
| `worker-2 busy: logged in: root on pts/0 from 10.0.3.2; recheck after 13:05:00` | someone is on it |
| `worker-2 drain failed; retry after 13:40:00` | a drain backoff |
| `worker-2 unneeded since 12:40:15; kept: needed by pool ci: busy: ...` | another pool needs it |
| `worker-2 unneeded since 12:40:15; kept: minOnline (1)` | the floor |
| `worker-2 unneeded since 12:40:15; kept: its pods would not fit elsewhere` | the move simulation failed |

## Two pools over the same machines

Pools may select overlapping machines. A typical case is a GPU pool and a CI
pool that both use the same big servers:

```yaml
kind: NodeScalingPool
metadata: { name: gpu }
spec:
  nodeSelector: { matchLabels: { example.com/gpu: "true" } }
  scaleUp: { requireExplicitSelection: true }       # only pods that select gpu=true count
  scaleDown: { ignoreNonSelectingPodUtilization: true }
---
kind: NodeScalingPool
metadata: { name: ci }
spec:
  nodeSelector: { matchLabels: { example.com/ci: "true" } }
  scaleUp: { requireExplicitSelection: true }
  scaleDown: { ignoreNonSelectingPodUtilization: true }
```

`worker-3` carries both labels. The rules:

- **Either pool may wake it**, for its own pods. A CI runner wakes it through
  `ci`, and the machine's `scalingDecision.pool` says `ci`. `gpu` shows it as
  `powering on (woken by pool ci)`.
- **Both must agree to power it off.** Each pool publishes what it would let go
  (`status.releasable`) and why it keeps the rest (`status.needed`). A pool
  acts only if every other pool selecting the machine lists it as releasable.

```mermaid
flowchart LR
    gpu["pool gpu<br/>own rules: idle"] -- "releasable: worker-3" --> w3(("worker-3"))
    ci["pool ci<br/>own rules: CI job running"] -- "needed: worker-3<br/>busy: utilization 40% >= 10%" --> w3
    w3 --> r{"every pool<br/>releases it?"}
    r -- "no: stays on" --> on["on"]
    r -- "yes, later" --> off["powered off"]
```

While a CI job runs on `worker-3`, `gpu` ignores the job, so by its own rules
the machine is idle. But `ci` says:

```yaml
# kubectl get nodescalingpool ci -o yaml
status:
  needed:
    worker-3: "busy: utilization 40% >= 10%"
```

and `gpu`'s decision reads
`worker-3 unneeded since 14:02:10; kept: needed by pool ci: busy: utilization 40% >= 10%`.
When the job finishes and `ci`'s own timer runs out, `worker-3` moves to `ci`'s
`releasable`, and the next pool to pass powers it off.

## Picking a machine by strategy

A fixed preference order suits a few machines you know well. With
`scaleUp.strategies`, the pool rates each candidate instead and wakes the best
score:

```yaml
scaleUp:
  strategies:
    - { name: Reachable,   weight: 3 }   # its BMC answers, and fast
    - { name: FastestBoot, weight: 2 }   # learned from status.bootHistory
    - { name: Reliable,    weight: 2 }   # share of recent boots that reached Ready
```

Each strategy rates a machine 0 to 1. The score is the weighted mean × 1000.
Two machines that both fit a pending pod:

| | worker-2 | worker-3 |
|---|---|---|
| Management probe | all answered, 20 ms → `Reachable` 0.98 | all answered, 200 ms → 0.80 |
| Average boot | 95 s → `FastestBoot` 120/(120+95) = 0.56 | 410 s → 120/(120+410) = 0.23 |
| Last 10 boots | 9 reached Ready → `Reliable` (9+1)/(10+2) = 0.83 | 10 of 10 → 11/12 = 0.92 |
| Score | (3×0.98 + 2×0.56 + 2×0.83) / 7 × 1000 ≈ **818** | (3×0.80 + 2×0.23 + 2×0.92) / 7 × 1000 ≈ **669** |

`worker-2` is woken, and the decision says why, naming the strategy that made
the biggest difference:

```
unschedulable pod media/encode-7k2xq; #1 of 2 to power on, over worker-3 by score (818 vs 669, mostly FastestBoot: boot 95s vs 410s)
```

`Reachable` and `ActiveHoursRemaining` are also rules: a machine whose BMC
didn't answer its last probe, or whose active hours would end before it's
Ready, goes after every other candidate whatever its score. The full list of
strategies is in the [setup guide](setup-guide.md#wake-strategies).

## A machine that doesn't come up

Waking `worker-2` at 09:00. Its boot stick has died, so it powers on and sits
at "no bootable device".

| Time | What happens |
|---|---|
| 09:00:00 | Wake-on-LAN sent; phase `PoweringOn`. The pool counts it as capacity on its way, so the pending pod doesn't wake anything else. |
| 09:00:40 | `ping` answers: a **sign of life**, so this isn't a power-on failure. |
| 09:15:00 | `bootTimeoutSeconds` (900) passes without a Ready Node: phase `BootFailed`, a `BootFailed` Event, and the pool's log reads `worker-2 boot failed at 09:15:00Z: on 15m+ without Ready; released hold; powering off`. It stops counting as capacity, so the pool's next pass wakes the next machine for the pending pod. |
| 09:15:01 | The operator powered it on, so it powers it off: graceful first, forced after `min(shutdownTimeoutSeconds, 240)` s. |
| until 09:45 | No pool wakes it again (`bootFailureBackoffSeconds`: 1800). With `bootFailureBackoffMaxSeconds`, each failure in a row doubles that. |

Two settings shorten the wait:

- **`scaleUp.hedge`**: a boot that's overdue against the machine's own average
  stops counting as capacity well before the boot timeout, and the next
  machine is woken alongside it.
- **`scaleUp.learnedPowerOnTimeout`**: when there's *no* sign of life (it's
  unplugged, or the magic packet went nowhere), the power-on is given up after
  about twice the machine's usual time to first sign of life, not the full
  `powerOnTimeoutSeconds`.

Had someone switched it on by hand instead, the operator would leave it on
(they may be at the console), but it still wouldn't hold the pool. See
[Manual power changes](setup-guide.md#manual-power-changes).

## An application asks for a machine

Sometimes the demand isn't a pending pod: a batch window, a benchmark, a
warm-up before traffic. An application with the
`kube-hardware-autoscaler-power-requester` role in its namespace creates:

```yaml
apiVersion: hardware-autoscaler.safewords.com/v1alpha1
kind: PowerRequest
metadata: { name: nightly-batch, namespace: analytics }
spec:
  nodeName: worker-3
  duration: 2h          # counted from when its Node is Ready; or `until: <RFC 3339>`
  reason: nightly batch
```

```
$ kubectl get pwr -n analytics
NAME            NODE       PHASE        EXPIRES   AGE
nightly-batch   worker-3   PoweringOn             4s
```

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Pending
    Pending --> Refused: outside activeHours<br/>without override
    Pending --> PoweringOn: accepted
    PoweringOn --> Active: Node Ready
    PoweringOn --> Failed: not Ready in 30 min
    Active --> Expired: duration over,<br/>or activeHours end
    Refused --> [*]
    Failed --> [*]: deleted after 1 h
    Expired --> [*]: deleted after 1 h
```

The pools wake `worker-3` regardless of pending pods, `maxOnline` or
`maxNodesPerStep`, even with scale-up disabled, because the request names the
machine. The phase goes `Pending` → `PoweringOn` → `Active`. While it's
`Active`, every pool lists the machine as `busy: ...` and none powers it off.
When it expires, or the request is deleted, the machine is an ordinary member
again and goes after its normal `unneededSeconds`. A machine outside its
`activeHours` is `Refused` unless the request sets `overrideActiveHours` and
the requester may. Details and limits:
[Power requests](setup-guide.md#power-requests-an-application-asks-for-a-machine).

## Reading what it decided

```sh
kubectl get nodescalingpool                         # min / max / online / total / pending per pool
kubectl get npmc                                    # each machine's phase and power reading
kubectl get npmc worker-1 -o jsonpath='{.status.scalingDecision}'
kubectl get nodescalingpool gpu -o jsonpath='{range .status.recentDecisions[*]}{.time} {.action} {.node} {.reason}{"\n"}{end}'
kubectl get events --field-selector involvedObject.kind=NodeScalingPool
kubectl -n kube-hardware-autoscaler logs deploy/kube-hardware-autoscaler | grep 'scaling decision'
```

`status.recentDecisions` keeps each power-on, power-off and reason for doing
nothing, with the ranked candidates
(`worker-1(w100 16c/64Gi) > worker-2(w50 16c/64Gi) > ...`). A no-action
decision is recorded only when its reason changes, so a quiet pool doesn't
flood it. Before trusting the operator with real power, run it with
`operator.dryRun=true`: every decision above is made and logged, and no power
action is taken.
