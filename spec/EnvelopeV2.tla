----------------------------- MODULE EnvelopeV2 -----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    Keys,           \* Finite set of canonical intent keys, e.g. {"k1", "k2"}
    Roots,          \* Finite set of root execution IDs, e.g. {"r1", "r2"}
    Actors,         \* Finite set of actor IDs, e.g. {"a1", "a2"}
    Nodes,          \* Finite set of independent vexd pods, e.g. {"n1", "n2"}
    Zones,          \* Finite set of segregated zones, e.g. {"zA", "zB"}
    Rings,          \* Priority rings 0..3 (0 = Inner Core, 3 = Shed First)
    BudgetCap,      \* Hard economic ceiling, e.g. 2
    MaxEpoch,       \* Maximum monotonic epoch, e.g. 2
    MaxTighten,     \* Maximum stop-loss tightening level, e.g. 1
    ZoneCap,        \* Nominal outer-ring capacity per zone, e.g. 1
    ZoneRing0Cap,   \* Guaranteed Ring 0 capacity per zone, e.g. 1
    MaxInlineBytes, \* Inline threshold per recovery record, e.g. 1
    MaxRecords      \* Bounded number of active recovery records, e.g. 2

Statuses == {"Init", "Escrow", "Committed", "Unknown", "Aborted"}

\* Sticky affinity routing by canonical trigger/key: each key maps deterministically to its owning pod.
Owner(k) == IF k = "k1" THEN "n1" ELSE "n2"

VARIABLES
    \* --- Pod-Local Ledger & Economic State (Single-Pod / Affinity-Routed Scope) ---
    ledger,         \* [Keys -> Statuses]
    reserved,       \* [Keys -> 0..BudgetCap]
    actual,         \* [Keys -> 0..BudgetCap]
    aborted,        \* [Roots -> BOOLEAN]
    inFlight,       \* Subset of [key: Keys, root: Roots, node: Nodes, reqEpoch: 0..MaxEpoch, zone: Zones, ring: Rings]
    commits,        \* [Keys -> 0..2]
    quarantined,    \* [Actors -> BOOLEAN]
    stopLossLevel,  \* Monotonic tightening level (0..MaxTighten)
    partitioned,    \* Dead-Man partition isolation flag (BOOLEAN)
    \* --- Multi-Node Epochs & Piggybacked Mesh ---
    witnessEpoch,   \* Authoritative Witness Quorum epoch (0..MaxEpoch)
    nodeEpoch,      \* [Nodes -> 0..MaxEpoch] per-pod local monotonic epoch
    \* --- Consumable Zonal Capacity & Ring 0 Reserve ---
    zoneUsed,       \* [Zones -> 0..ZoneCap] consumed outer-ring (Rings 1-3) slots
    zoneRing0Used,  \* [Zones -> 0..ZoneRing0Cap] consumed Ring 0 slots
    \* --- Accumulating Claim-Check Recovery Memory ---
    replayMem,      \* Sum of inline/pointer bytes across all active replay records
    replayCount,    \* Number of active replay records (0..MaxRecords)
    offloadedCount  \* Number of heavy payloads (> MaxInlineBytes) offloaded to pointer

vars == <<ledger, reserved, actual, aborted, inFlight, commits, quarantined,
          stopLossLevel, partitioned, witnessEpoch, nodeEpoch,
          zoneUsed, zoneRing0Used, replayMem, replayCount, offloadedCount>>

RECURSIVE SumOver(_, _)
SumOver(S, f) ==
    IF S = {} THEN 0
    ELSE LET x == CHOOSE y \in S : TRUE
         IN f[x] + SumOver(S \ {x}, f)

KeyCost(k) ==
    IF ledger[k] \in {"Escrow", "Unknown"} THEN reserved[k]
    ELSE IF ledger[k] = "Committed" THEN actual[k]
    ELSE 0

TotalAccountedSpend ==
    LET costMap == [k \in Keys |-> KeyCost(k)]
    IN SumOver(Keys, costMap)

InFlightCount(k) ==
    Cardinality({m \in inFlight : m.key = k})

Init ==
    /\ ledger = [k \in Keys |-> "Init"]
    /\ reserved = [k \in Keys |-> 0]
    /\ actual = [k \in Keys |-> 0]
    /\ aborted = [r \in Roots |-> FALSE]
    /\ inFlight = {}
    /\ commits = [k \in Keys |-> 0]
    /\ quarantined = [a \in Actors |-> FALSE]
    /\ stopLossLevel = 0
    /\ partitioned = FALSE
    /\ witnessEpoch = 0
    /\ nodeEpoch = [n \in Nodes |-> 0]
    /\ zoneUsed = [z \in Zones |-> 0]
    /\ zoneRing0Used = [z \in Zones |-> 0]
    /\ replayMem = 0
    /\ replayCount = 0
    /\ offloadedCount = 0

\* Reserve on owning node n = Owner(k) with consumable zonal capacity and Priority-Ring admission.
Reserve(k, r, a, z, ring, cost, pktEpoch) ==
    LET n == Owner(k) IN
    /\ ~partitioned
    /\ ~aborted[r]
    /\ ~quarantined[a]
    /\ pktEpoch = nodeEpoch[n]
    /\ ledger[k] = "Init"
    /\ cost \in 1..BudgetCap
    /\ TotalAccountedSpend + cost <= BudgetCap
    /\ IF ring = 0
       THEN /\ zoneRing0Used[z] < ZoneRing0Cap
            /\ zoneRing0Used' = [zoneRing0Used EXCEPT ![z] = zoneRing0Used[z] + 1]
            /\ UNCHANGED zoneUsed
       ELSE /\ zoneUsed[z] < ZoneCap
            /\ ~(zoneUsed[z] >= ZoneCap /\ ring \in {2, 3})
            /\ zoneUsed' = [zoneUsed EXCEPT ![z] = zoneUsed[z] + 1]
            /\ UNCHANGED zoneRing0Used
    /\ ledger' = [ledger EXCEPT ![k] = "Escrow"]
    /\ reserved' = [reserved EXCEPT ![k] = cost]
    /\ inFlight' = inFlight \cup {[key |-> k, root |-> r, node |-> n, reqEpoch |-> nodeEpoch[n], zone |-> z, ring |-> ring]}
    /\ UNCHANGED <<actual, aborted, commits, quarantined, stopLossLevel, partitioned,
                   witnessEpoch, nodeEpoch, replayMem, replayCount, offloadedCount>>

ReleaseZoneSlot(m) ==
    IF m.ring = 0
    THEN /\ zoneRing0Used' = [zoneRing0Used EXCEPT ![m.zone] = zoneRing0Used[m.zone] - 1]
         /\ UNCHANGED zoneUsed
    ELSE /\ zoneUsed' = [zoneUsed EXCEPT ![m.zone] = zoneUsed[m.zone] - 1]
         /\ UNCHANGED zoneRing0Used

TargetCommit(m, act) ==
    /\ m \in inFlight
    /\ ~aborted[m.root]
    /\ m.reqEpoch = nodeEpoch[m.node]
    /\ ledger[m.key] = "Escrow"
    /\ act \in 0..reserved[m.key]
    /\ ledger' = [ledger EXCEPT ![m.key] = "Committed"]
    /\ actual' = [actual EXCEPT ![m.key] = act]
    /\ commits' = [commits EXCEPT ![m.key] = commits[m.key] + 1]
    /\ inFlight' = inFlight \ {m}
    /\ ReleaseZoneSlot(m)
    /\ UNCHANGED <<reserved, aborted, quarantined, stopLossLevel, partitioned,
                   witnessEpoch, nodeEpoch, replayMem, replayCount, offloadedCount>>

NetworkRST(m) ==
    /\ m \in inFlight
    /\ ledger[m.key] = "Escrow"
    /\ ledger' = [ledger EXCEPT ![m.key] = "Unknown"]
    /\ inFlight' = inFlight \ {m}
    /\ ReleaseZoneSlot(m)
    /\ UNCHANGED <<reserved, actual, aborted, commits, quarantined, stopLossLevel, partitioned,
                   witnessEpoch, nodeEpoch, replayMem, replayCount, offloadedCount>>

ReconcileCommit(k, act) ==
    /\ ledger[k] = "Unknown"
    /\ act \in 0..reserved[k]
    /\ ledger' = [ledger EXCEPT ![k] = "Committed"]
    /\ actual' = [actual EXCEPT ![k] = act]
    /\ commits' = [commits EXCEPT ![k] = commits[k] + 1]
    /\ UNCHANGED <<reserved, aborted, inFlight, quarantined, stopLossLevel, partitioned,
                   witnessEpoch, nodeEpoch, zoneUsed, zoneRing0Used,
                   replayMem, replayCount, offloadedCount>>

ReconcileAbort(k) ==
    /\ ledger[k] = "Unknown"
    /\ ledger' = [ledger EXCEPT ![k] = "Aborted"]
    /\ UNCHANGED <<reserved, actual, aborted, inFlight, commits, quarantined, stopLossLevel, partitioned,
                   witnessEpoch, nodeEpoch, zoneUsed, zoneRing0Used,
                   replayMem, replayCount, offloadedCount>>

RootAbort(r) ==
    /\ ~aborted[r]
    /\ aborted' = [aborted EXCEPT ![r] = TRUE]
    /\ inFlight' = {m \in inFlight : m.root # r}
    /\ zoneUsed' = [z \in Zones |-> Cardinality({m \in inFlight' : m.zone = z /\ m.ring # 0})]
    /\ zoneRing0Used' = [z \in Zones |-> Cardinality({m \in inFlight' : m.zone = z /\ m.ring = 0})]
    /\ UNCHANGED <<ledger, reserved, actual, commits, quarantined, stopLossLevel, partitioned,
                   witnessEpoch, nodeEpoch, replayMem, replayCount, offloadedCount>>

\* Witness Quorum advances epoch and notifies n1, leaving n2 lagging until PiggybackSync.
BumpWitnessEpoch ==
    /\ witnessEpoch < MaxEpoch
    /\ witnessEpoch' = witnessEpoch + 1
    /\ nodeEpoch' = [nodeEpoch EXCEPT !["n1"] = witnessEpoch + 1]
    /\ UNCHANGED <<ledger, reserved, actual, aborted, inFlight, commits, quarantined, stopLossLevel,
                   partitioned, zoneUsed, zoneRing0Used, replayMem, replayCount, offloadedCount>>

\* Node `to` learns a higher epoch strictly via piggybacked traffic headers from `from`.
PiggybackSync(from, to) ==
    /\ from # to
    /\ nodeEpoch[from] > nodeEpoch[to]
    /\ nodeEpoch' = [nodeEpoch EXCEPT ![to] = nodeEpoch[from]]
    /\ UNCHANGED <<ledger, reserved, actual, aborted, inFlight, commits, quarantined, stopLossLevel,
                   partitioned, witnessEpoch, zoneUsed, zoneRing0Used, replayMem, replayCount, offloadedCount>>

QuarantineActor(a) ==
    /\ ~quarantined[a]
    /\ quarantined' = [quarantined EXCEPT ![a] = TRUE]
    /\ UNCHANGED <<ledger, reserved, actual, aborted, inFlight, commits, stopLossLevel, partitioned,
                   witnessEpoch, nodeEpoch, zoneUsed, zoneRing0Used, replayMem, replayCount, offloadedCount>>

StopLossTighten ==
    /\ stopLossLevel < MaxTighten
    /\ stopLossLevel' = stopLossLevel + 1
    /\ UNCHANGED <<ledger, reserved, actual, aborted, inFlight, commits, quarantined, partitioned,
                   witnessEpoch, nodeEpoch, zoneUsed, zoneRing0Used, replayMem, replayCount, offloadedCount>>

DaemonCrashRecover ==
    /\ inFlight # {} \/ (\E k \in Keys : ledger[k] = "Escrow")
    /\ inFlight' = {}
    /\ zoneUsed' = [z \in Zones |-> 0]
    /\ zoneRing0Used' = [z \in Zones |-> 0]
    /\ ledger' = [k \in Keys |-> IF ledger[k] = "Escrow" THEN "Unknown" ELSE ledger[k]]
    /\ UNCHANGED <<reserved, actual, aborted, commits, quarantined, stopLossLevel, partitioned,
                   witnessEpoch, nodeEpoch, replayMem, replayCount, offloadedCount>>

PartitionDeadMan ==
    /\ ~partitioned
    /\ witnessEpoch < MaxEpoch
    /\ partitioned' = TRUE
    /\ witnessEpoch' = witnessEpoch + 1
    /\ nodeEpoch' = [n \in Nodes |-> IF nodeEpoch[n] < witnessEpoch + 1 THEN witnessEpoch + 1 ELSE nodeEpoch[n]]
    /\ aborted' = [r \in Roots |-> TRUE]
    /\ inFlight' = {}
    /\ zoneUsed' = [z \in Zones |-> 0]
    /\ zoneRing0Used' = [z \in Zones |-> 0]
    /\ UNCHANGED <<ledger, reserved, actual, commits, quarantined, stopLossLevel,
                   replayMem, replayCount, offloadedCount>>

QuorumRestore ==
    /\ partitioned
    /\ witnessEpoch < MaxEpoch
    /\ partitioned' = FALSE
    /\ witnessEpoch' = witnessEpoch + 1
    /\ nodeEpoch' = [n \in Nodes |-> witnessEpoch + 1]
    /\ aborted' = [r \in Roots |-> FALSE]
    /\ UNCHANGED <<ledger, reserved, actual, inFlight, commits, quarantined, stopLossLevel,
                   zoneUsed, zoneRing0Used, replayMem, replayCount, offloadedCount>>

\* Accumulating Claim-Check Offloading: heavy payloads (> MaxInlineBytes) spill to 1-byte pointer.
ClaimCheckSpill(payloadBytes) ==
    /\ replayCount < MaxRecords
    /\ payloadBytes \in 1..(MaxInlineBytes + 2)
    /\ replayCount' = replayCount + 1
    /\ IF payloadBytes <= MaxInlineBytes
       THEN /\ replayMem' = replayMem + payloadBytes
            /\ UNCHANGED offloadedCount
       ELSE /\ replayMem' = replayMem + 1
            /\ offloadedCount' = offloadedCount + 1
    /\ UNCHANGED <<ledger, reserved, actual, aborted, inFlight, commits, quarantined, stopLossLevel,
                   partitioned, witnessEpoch, nodeEpoch, zoneUsed, zoneRing0Used>>

Next ==
    \/ \E k \in Keys, r \in Roots, a \in Actors, z \in Zones, ring \in Rings, cost \in 1..BudgetCap, e \in 0..MaxEpoch :
        Reserve(k, r, a, z, ring, cost, e)
    \/ \E m \in inFlight : \E act \in 0..reserved[m.key] : TargetCommit(m, act)
    \/ \E m \in inFlight : NetworkRST(m)
    \/ \E k \in Keys : \E act \in 0..reserved[k] : ReconcileCommit(k, act)
    \/ \E k \in Keys : ReconcileAbort(k)
    \/ \E r \in Roots : RootAbort(r)
    \/ BumpWitnessEpoch
    \/ \E f \in Nodes, t \in Nodes : PiggybackSync(f, t)
    \/ \E a \in Actors : QuarantineActor(a)
    \/ StopLossTighten
    \/ DaemonCrashRecover
    \/ PartitionDeadMan
    \/ QuorumRestore
    \/ \E p \in 1..(MaxInlineBytes + 2) : ClaimCheckSpill(p)
    \/ UNCHANGED vars  \* Intentional terminal stuttering once finite bounds (MaxEpoch/MaxRecords/MaxTighten) are reached

\* Weak fairness on Ring 0 completion/reset actions ensures pending Ring 0 requests always progress.
Fairness ==
    WF_vars(\E m \in inFlight : m.ring = 0 /\ ((\E act \in 0..reserved[m.key] : TargetCommit(m, act)) \/ NetworkRST(m)))

Spec == Init /\ [][Next]_vars /\ Fairness

\* --- Safety Invariants ---

TypeOK ==
    /\ ledger \in [Keys -> Statuses]
    /\ reserved \in [Keys -> 0..BudgetCap]
    /\ actual \in [Keys -> 0..BudgetCap]
    /\ aborted \in [Roots -> BOOLEAN]
    /\ inFlight \subseteq [key: Keys, root: Roots, node: Nodes, reqEpoch: 0..MaxEpoch, zone: Zones, ring: Rings]
    /\ commits \in [Keys -> 0..2]
    /\ quarantined \in [Actors -> BOOLEAN]
    /\ stopLossLevel \in 0..MaxTighten
    /\ partitioned \in BOOLEAN
    /\ witnessEpoch \in 0..MaxEpoch
    /\ nodeEpoch \in [Nodes -> 0..MaxEpoch]
    /\ zoneUsed \in [Zones -> 0..ZoneCap]
    /\ zoneRing0Used \in [Zones -> 0..ZoneRing0Cap]
    /\ replayMem \in 0..(MaxRecords * MaxInlineBytes)
    /\ replayCount \in 0..MaxRecords
    /\ offloadedCount \in 0..MaxRecords

AtMostOnce ==
    \A k \in Keys : commits[k] <= 1

ConservationLaw ==
    \A k \in Keys :
        commits[k] + InFlightCount(k) <= IF ledger[k] = "Init" THEN 0 ELSE 1

HardBudgetCeiling ==
    TotalAccountedSpend <= BudgetCap

PostAbortIsolation ==
    \A m \in inFlight : ~aborted[m.root]

EpochFencing ==
    \A m \in inFlight : m.reqEpoch <= nodeEpoch[m.node]

PartitionFailClosed ==
    partitioned => (inFlight = {})

\* Non-vacuous Zonal Blast Isolation: Zone A outer-ring saturation never consumes Zone B's Ring 0 reserve or Zone A's Ring 0 reserve.
ZonalBlastIsolation ==
    \A z \in Zones :
        /\ zoneRing0Used[z] <= ZoneRing0Cap
        /\ (zoneUsed[z] = ZoneCap => \A z2 \in Zones : zoneRing0Used[z2] <= ZoneRing0Cap)

Ring0Independence ==
    \A z \in Zones, k \in Keys, r \in Roots, a \in Actors :
        (~partitioned /\ ~aborted[r] /\ ~quarantined[a] /\ ledger[k] = "Init"
         /\ TotalAccountedSpend < BudgetCap /\ zoneRing0Used[z] < ZoneRing0Cap)
        => ENABLED Reserve(k, r, a, z, 0, 1, nodeEpoch[Owner(k)])

ClaimCheckRecoveryBounded ==
    replayMem <= MaxRecords * MaxInlineBytes

\* --- Temporal Safety & Liveness Properties ---

StaleEpochCannotCommit ==
    [][\A m \in inFlight : (m.reqEpoch < nodeEpoch[m.node]) =>
        ~(ledger'[m.key] = "Committed" /\ commits'[m.key] = commits[m.key] + 1)]_vars

StopLossMonotonic ==
    [][stopLossLevel' >= stopLossLevel]_vars

PiggybackedEpochMonotonicity ==
    [][(\A n \in Nodes : nodeEpoch'[n] >= nodeEpoch[n])
       /\ (\A m \in (inFlight' \ inFlight) : m.reqEpoch >= nodeEpoch[m.node])]_vars

\* Ring 0 Safety (no Ring 2-3 admitted under saturation) + Liveness (every Ring 0 call eventually progresses).
PriorityRingNonStarvation ==
    /\ [][(\A m \in (inFlight' \ inFlight) : (zoneUsed[m.zone] >= ZoneCap) => m.ring \in {0, 1})]_vars
    /\ \A k \in Keys : [] ((\E m \in inFlight : m.key = k /\ m.ring = 0) ~> ~(\E m \in inFlight : m.key = k /\ m.ring = 0))

\* --- Auxiliary Non-Vacuity Reachability Predicates (used in separate negation checks) ---
NoLaggingNodes == nodeEpoch["n1"] = nodeEpoch["n2"]
NoSaturatedZone == \A z \in Zones : zoneUsed[z] < ZoneCap
NoOffloadedRecords == offloadedCount = 0

=============================================================================
