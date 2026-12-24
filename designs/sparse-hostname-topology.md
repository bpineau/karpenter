# Sparse Hostname Domains in Scheduling Topology

Eliminate O(existing nodes x hostname topology groups) memory, allocation, and domain-registration overhead during scheduling by sharing a single ephemeral hostname set across sparse `kubernetes.io/hostname` `TopologyGroup`s and indexing non-sparse groups by topology key.

## Motivation

On large multi-tenant clusters (500-2,000+ nodes running hundreds of distinct workloads with `kubernetes.io/hostname` pod anti-affinity, pod affinity, or topology spread constraints), constructing `scheduling.Topology` and registering existing nodes scales quadratically with `existing nodes x distinct topology groups` (see [#3751](https://github.com/kubernetes-sigs/karpenter/issues/3751)).

Profiling `NewTopology` and `Topology.Register` with `#3784` (`BenchmarkNewTopologyExistingNodes` / `BenchmarkTopologyRegisterExistingNodes`) shows two orthogonal root causes:

1. **Cause 1 (per-group `NewLabelRequirements` in `countDomains`)**: `countDomains` rebuilds `scheduling.NewLabelRequirements(n.Node.Labels)` for every `(topology group, stateNode)` pair. Computing each `StateNode`'s label requirements lazily once per `Topology` (`+16/-5` LOC) removes ~90-95% of `NewTopology` time across all topology keys (hostname and non-hostname alike).
2. **Cause 2 (dense per-group hostname maps and `O(groups)` `Register`)**: Even after Cause 1, every distinct `kubernetes.io/hostname` `TopologyGroup` (forward and inverse `PodAntiAffinity`, `PodAffinity`, and hostname `TopologyTypeSpread`):
   - walks every `stateNode` in `countDomains` to insert `domains[host] = 0` and `emptyDomains.Insert(host)`, allocating two N-entry maps per group (`200 groups x 2,000 nodes` -> `>100 MiB` of zero entries in `NewTopology` alone);
   - scans every group in `topologyGroups` and `inverseTopologyGroups` on every `Topology.Register(LabelHostname, host)` call (once per existing node in `NewExistingNode` and once per new `NodeClaim`), allocating another `83 MiB` for inverse anti-affinity groups and burning `>100 ms` per scheduling pass.

Because `disruption.SimulateScheduling` builds a fresh `Scheduler` (and `Topology`) for every candidate node in `SingleNodeConsolidation`, `MultiNodeConsolidation`, `Drift`, `Repair`, and `Validation`, this overhead repeats many times per disruption cycle.

### Use Cases

- **Multi-tenant clusters with per-app hostname anti-affinity or spread**: 200+ distinct Deployments/StatefulSets using `topologyKey: kubernetes.io/hostname` across 500-2,000+ nodes.
- **Scale-up on already-populated clusters**: Provisioning a new wave of workloads onto an existing cluster where `stateNodes` is large and existing pods already carry required hostname anti-affinity (creating inverse groups).
- **Consolidation and drift simulation**: Repeated `NewTopology` + `Register` passes during candidate evaluation.

### Non-Goals

- **No cross-reconcile caching**: Nothing is persisted across `NewTopology` calls. All data structures introduced by this proposal live strictly on the ephemeral `*Topology` instance for a single scheduling pass, avoiding cache invalidation and drift complexity.
- **No change to non-hostname topologies** (`topology.kubernetes.io/zone`, `topology.kubernetes.io/region`, custom keys): Non-hostname keys have low domain cardinality and continue using dense per-group maps and `TopologyDomainGroup.ForEachDomain` (as updated in `#3181`).
- **No change to Karpenter scheduling semantics or APIs**: This is a purely internal data-structure optimization with no CRD, flag, or behavioral changes.

## Proposal

Represent `kubernetes.io/hostname` `TopologyGroup`s sparsely whenever `domainGroups[corev1.LabelHostname]` is empty (always true for standard clusters, since `NodePool` validation rejects `kubernetes.io/hostname` requirements; only instance type requirements or synthetic tests can populate it), and index non-sparse groups by topology key for `Register`/`Unregister`.

### How It Works

#### 1. Shared ephemeral `knownHostnames` map on `Topology`

Add two ephemeral fields to `Topology`:

```go
// knownHostnames holds every hostname domain visible to this ephemeral Topology
// (seeded lazily from stateNodes with value false, and updated to true on Register).
// Shared across sparse hostname TopologyGroups so each group stores only occupied hostnames.
knownHostnames map[string]bool

// nonSparseByKey indexes non-sparse TopologyGroups (forward and inverse) by Key so
// Register and Unregister skip sparse hostname groups in O(1).
nonSparseByKey map[string][]*TopologyGroup
```

When a new `TopologyGroup` misses the hash cache in `Update` or `updateInverseAntiAffinity`:

- If `tg.Key == corev1.LabelHostname && len(t.domainGroups[corev1.LabelHostname]) == 0`:
  - Lazily seed `t.knownHostnames` once from `t.stateNodes` (`t.knownHostnames[host] = false` for each `n.Node != nil`).
  - Mark `tg` sparse: attach `t.knownHostnames`, set `tg.emptyDomains = nil`, and keep `tg.domains` empty so it stores **only occupied (`count > 0`) hostnames**.
  - Do **not** add `tg` to `t.nonSparseByKey`.
  - In `countDomains`, skip the per-`stateNode` zero-seeding loop (the existing-pod counting loop still runs unchanged, calling `tg.Record(domain)` for matching pods on nodes passing `tg.nodeFilter`).
- Otherwise (all non-hostname groups, or any hostname group when `domainGroups[corev1.LabelHostname]` is populated via instance type requirements):
  - Keep existing dense behavior (`tg.addDomains(p, t.domainGroups[tg.Key])`) and append `tg` to `t.nonSparseByKey[tg.Key]` once `countDomains` succeeds.

#### 2. `O(1)` `Register` and exact `Unregister`

- `Topology.Register(topologyKey, domain)`:
  - If `topologyKey == corev1.LabelHostname && t.knownHostnames != nil`, execute `t.knownHostnames[domain] = true` in `O(1)` (0 allocations for existing `stateNodes` already present in the map).
  - Iterate only `t.nonSparseByKey[topologyKey]` (empty for `LabelHostname` in standard clusters), avoiding scanning all groups.
- `Topology.Unregister(topologyKey, domain)`:
  - If `topologyKey == corev1.LabelHostname && t.knownHostnames != nil`, delete `domain` from `t.knownHostnames` and delete `domain` from `tg.domains` across sparse hostname groups (`O(groups)`). `Topology.Unregister` currently has no callers in the codebase, so keeping it simple and exact has zero runtime cost.
  - Iterate `t.nonSparseByKey[topologyKey]`.

#### 3. Query semantics on sparse `TopologyGroup`s

- **Single-hostname fast path (`len(nodeDomains.Values()) == 1`, 100% of `ExistingNode` and `NodeClaim` scheduling)**:
  - `ExistingNode` (`existingnode.go`) and `NodeClaim` (`nodeclaim.go`) always carry a single-value `kubernetes.io/hostname In [host]` requirement.
  - `nextDomainAntiAffinity`: checks `t.domains[hostName] == 0`. Identical under sparse representation.
  - `nextDomainTopologySpread`: checks `t.domains[hostName]` against `t.maxSkew` (global min is always 0 for hostname). Identical under sparse representation.
  - `nextDomainAffinity`: checks `t.domains[hostName] > 0` and replaces `len(t.domains) == len(t.emptyDomains)` with `hasNoOccupiedDomains()` (`len(t.domains) == 0` when sparse). Identical under sparse representation.
- **Rare multi-hostname query path (`nodeDomains` is `Exists` or multi-`In`, e.g. direct unit tests)**:
  - `nextDomainAntiAffinity`: iterates `nodeDomains.Values()` or `t.knownHostnames`, selecting entries with `t.domains[d] == 0` that match `podDomains` and `nodeDomains`.
  - `nextDomainAffinity`: occupied lookup scans `t.domains` (faster when sparse); self-selecting bootstrap iterates `t.knownHostnames`.
  - `nextDomainTopologySpread`: considers occupied entries from `t.domains` plus unoccupied entries from `t.knownHostnames` filtered by an optional read-only predicate `sparseHostnameAllowed(hostname)`.

#### 4. Staged rollout option (Phase A / Phase B)

If reviewers prefer smaller incremental PRs:

- **Phase A (anti-affinity + affinity only)**: Zero-value `nodeFilter` means `sparseHostnameAllowed` is always `nil` (~45 LOC, trivially exact for every query shape).
- **Phase B (hostname spread + `nonSparseByKey`)**: Extends sparse representation to `TopologyTypeSpread` on `LabelHostname` with the multi-hostname `nodeFilter` predicate and `nonSparseByKey` index.

### Interaction with Existing Features

- **In-place reboot (`#3665`)**: `updateInverseAntiAffinity` skips `LabelHostname` for `departing` pods before creating/initializing the group, so sparse mode composes unchanged.
- **NodePool domain filtering (`#3181`)**: Non-hostname groups are untouched. If `domainGroups[corev1.LabelHostname]` is non-empty (e.g. via instance type requirements), hostname groups stay dense and run `ForEachDomain` unchanged.
- **Concurrent `CanAdd`**: `knownHostnames` and `nonSparseByKey` are only written during sequential `NewTopology`, `Update`, `Register`, and `Unregister`. During concurrent `CanAdd` -> `AddRequirements` -> `Get` calls, `knownHostnames`, `domains`, and `sparseHostnameAllowed` are strictly read-only (verified under `go test -race`).

### Edge Cases

1. **Multi-hostname `TopologyTypeSpread` query with `NodeAffinityPolicy: Honor` or `NodeTaintsPolicy: Honor`**:
   - In dense mode, `countDomains` only inserts a `stateNode`'s hostname if `tg.nodeFilter.Matches(...)` is true, whereas `Topology.Register(LabelHostname, host)` inserts the hostname into every hostname group unconditionally.
   - Using `knownHostnames map[string]bool` distinguishes `stateNode`-only hostnames (`false`) from explicitly `Register`ed hostnames (`true`) with zero extra maps or allocations.
   - On the rare `len(nodeDomains.Values()) != 1` path, `sparseHostnameAllowed(hostname)` returns `true` immediately if `t.knownHostnames[hostname]` is `true` (explicitly registered), and otherwise checks `t.stateNodes` against `tg.nodeFilter` read-only. This preserves `nodeFilter` semantics for multi-hostname spread queries with zero cost on the single-hostname hot path and zero data races.
   - Two synthetic multi-hostname cases (neither reachable through Karpenter's scheduler, where `NewTopology` creates groups before `Register` and every `ExistingNode`/`NodeClaim` passes a single-value hostname) differ slightly from dense mode: a sparse group created *after* `Register` sees previously registered hostnames via the shared `knownHostnames` map, and an inverse anti-affinity group queried with multi-hostname `nodeDomains` *before* `Register` already sees `stateNodes` hostnames. Single-hostname queries (100% of scheduler calls) have zero divergence in all cases.
2. **Unregistering an occupied hostname**:
   - `Topology.Unregister(LabelHostname, h)` deletes `h` from `t.knownHostnames` AND deletes `h` from `tg.domains` across sparse groups so a subsequent single-hostname check sees count 0 rather than a stale count.
3. **Clusters with zero hostname topology groups**:
   - `t.knownHostnames` remains `nil` and `t.nonSparseByKey[LabelHostname]` is empty, so `Register(LabelHostname, host)` does zero work and zero allocations.
4. **Error message formatting (`topologyError.Error()`)**:
   - `pretty.Map(t.topology.domains, 25)` displays occupied domains (`count > 0`) rather than arbitrary zero-count hostnames.

### Measured Performance (`#3784`, `benchstat -count=5`, Apple M1 Max)

Measured on `origin/main` (`108290a0`, post-`#3181`) with `Benchmark(NewTopology|TopologyRegister)ExistingNodes`, `nodes=2000`, `groups=200` (3 pending pods/group):

| Benchmark (`nodes=2000/groups=200`) | `main` | Cause 1 only | Cause 1 + Cause 2 | Total delta (`main` -> `1+2`) |
|---|---|---|---|---|
| `NewTopology/antiAffinity` | `1.756 s` / `3.28 GiB` / `28.2M` | `85.7 ms` / `103 MiB` / `304k` | `7.44 ms` / `3.93 MiB` / `152k` | `-99.58%` time (`236x`), `-99.88%` B/op |
| `NewTopology/hostnameSpread` | `1.842 s` / `3.28 GiB` / `28.5M` | `178.3 ms` / `105 MiB` / `652k` | `5.88 ms` / `2.89 MiB` / `99.7k` | `-99.68%` time (`313x`), `-99.91%` B/op |
| `NewTopology/zoneSpread` | `1.912 s` / `3.20 GiB` / `28.5M` | `126.1 ms` / `21.9 MiB` / `640k` | `129.3 ms` / `21.9 MiB` / `640k` | `-93.24%` time (`14.8x`), `-99.32%` B/op |
| `Register/antiAffinity` | `107.7 ms` / `83.2 MiB` / `12k` | `107.6 ms` / `83.2 MiB` / `12k` | `328 us` / `0 B` / `0` | `-99.70%` time (`329x`), `-100%` B/op |
| `Register/hostnameSpread` | `24.0 ms` / `0 B` / `0` | `22.6 ms` / `0 B` / `0` | `274 us` / `0 B` / `0` | `-98.85%` time (`87x`), `0 B/op` |
| `Register/zoneSpread` | `3.07 ms` / `0 B` / `0` | `2.71 ms` / `0 B` / `0` | `187 us` / `0 B` / `0` | `-93.92%` time (`16.4x`), `0 B/op` |

At `groups=200`, scaling existing nodes 4x from `nodes=500` to `nodes=2000` leaves `NewTopology` flat for hostname topologies (`antiAffinity`: `7.48 ms -> 7.44 ms`, `3.86 MiB -> 3.93 MiB`; `hostnameSpread`: `5.63 ms -> 5.88 ms`, `2.84 MiB -> 2.89 MiB`), confirming `O(groups + occupied)` instead of `O(nodes x groups)`.

## Alternatives Considered

### Alternative 1: Cross-reconcile caching of `Topology` or `TopologyGroup`

Maintain a persistent topology cache on `state.Cluster` or `Provisioner` updated incrementally by pod/node informers.

- **Rejected**: Adds significant cache-invalidation and concurrency complexity across provisioning and disruption simulations (including `excludedPods`, `departing` reboot pods, and in-flight `NodeClaim`s). Making per-pass `Topology` construction `O(groups + occupied)` solves the scaling bottleneck in ~160 net LOC (excluding tests) with zero cross-reconcile state.

### Alternative 2: Sparse representation for anti-affinity only

Skip `TopologyTypeSpread` on `LabelHostname` to avoid the multi-hostname `nodeFilter` check.

- **Deferred as Phase A option**: `PodAntiAffinity` and `TopologyTypeSpread` on `kubernetes.io/hostname` both appear heavily in multi-tenant clusters (with identical `~105 MiB` dense map cost at `2000 x 200`). Handling the rare multi-hostname spread path takes ~25 lines of read-only code and eliminates the bottleneck for both. Still, shipping anti-affinity first as Phase A and spread as Phase B is straightforward if maintainers prefer smaller PRs.

### Alternative 3: Pre-building a `hostname -> *state.StateNode` index on `Topology`

Avoid the linear scan in `sparseHostnameAllowed` by maintaining an extra map.

- **Rejected**: `ExistingNode` and `NodeClaim` always pass a single-value `nodeDomains`, so `sparseHostnameAllowed` is never called during normal scheduling. Adding an extra map would increase memory and setup cost for a fallback path used only in synthetic multi-hostname queries.

## Backward Compatibility

Fully backward compatible. No API, CRD, CLI flag, or scheduling behavior changes. All existing `pkg/controllers/provisioning/scheduling` tests pass unchanged under `-race`.

## Graduation Criteria

No feature gate is needed: the change is strictly internal to `pkg/controllers/provisioning/scheduling`, preserves existing scheduling semantics, and is covered by unit tests and `perfv2` / Go scaling benchmarks (`#3784`).

## Open Questions

1. Should Cause 2 land as a single PR (anti-affinity + affinity + hostname spread + `nonSparseByKey`) or be split into Phase A (anti-affinity/affinity only) followed by Phase B (hostname spread + `nonSparseByKey`)?
2. Should a `topologyWide` scenario (existing nodes x distinct hostname groups) be added and calibrated in `test/suites/performancev2` ahead of Cause 2 to provide end-to-end CI regression coverage?
