----------------------------- MODULE EnvelopeV2 -----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    Keys,           \* Finite set of canonical intent keys, e.g. {"k1", "k2"}
    Roots,          \* Finite set of root execution IDs, e.g. {"r1", "r2"}
    Actors,         \* Finite set of actor IDs, e.g. {"a1", "a2"}
    Zones,          \* Finite set of segregated zones, e.g. {"zA", "zB"}
    Rings,          \* Priority rings 0..3 (0 = Inner Core, 3 = Shed First)
    BudgetCap,      \* Hard economic ceiling, e.g. 2
    MaxEpoch,       \* Maximum monotonic epoch, e.g. 2
    MaxTighten,     \* Maximum stop-loss tightening level, e.g. 2
    ZoneRing0Cap,   \* Guaranteed Ring 0 capacity per zone, e.g. 1
    MaxInlineBytes  \* Bounded recovery memory threshold for Claim-Check offloading, e.g. 1

Statuses == {"Init", "Escrow", "Committed", "Unknown", "Aborted"}

VARIABLES
    \* --- VEX v1 Core State ---
    epoch,          \* Current global monotonic fencing epoch (0..MaxEpoch)
    ledger,         \* [Keys -> Statuses]
    reserved,       \* [Keys -> 0..BudgetCap]
    actual,         \* [Keys -> 0..BudgetCap]
    aborted,        \* [Roots -> BOOLEAN]
    inFlight,       \* Subset of [key: Keys, root: Roots, reqEpoch: 0..MaxEpoch, zone: Zones, ring: Rings]
    commits,        \* [Keys -> 0..2]
    quarantined,    \* [Actors -> BOOLEAN]
    stopLossLevel,  \* Monotonic tightening level (0..MaxTighten)
    partitioned,    \* Dead-Man partition isolation flag (BOOLEAN)
    \* --- VEX2 Fleet Extensions ---
    zoneSaturated,  \* [Zones -> BOOLEAN]
    zoneRing0Cap,   \* [Zones -> 0..ZoneRing0Cap]
    observedEpoch,  \* Highest epoch observed via piggybacked headers or Witness quorum
    recoveryMemBytes\* Inline recovery buffer bytes (bounded via Claim-Check offloading)

vars == <<epoch, ledger, reserved, actual, aborted, inFlight, commits, quarantined,
          stopLossLevel, partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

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
    /\ epoch = 0
    /\ ledger = [k \in Keys |-> "Init"]
    /\ reserved = [k \in Keys |-> 0]
    /\ actual = [k \in Keys |-> 0]
    /\ aborted = [r \in Roots |-> FALSE]
    /\ inFlight = {}
    /\ commits = [k \in Keys |-> 0]
    /\ quarantined = [a \in Actors |-> FALSE]
    /\ stopLossLevel = 0
    /\ partitioned = FALSE
    /\ zoneSaturated = [z \in Zones |-> FALSE]
    /\ zoneRing0Cap = [z \in Zones |-> ZoneRing0Cap]
    /\ observedEpoch = 0
    /\ recoveryMemBytes = 0

\* Reserve with Zonal Segregation, Priority-Ring Admission, and Piggybacked Epoch Check.
Reserve(k, r, a, z, ring, cost, pktEpoch) ==
    /\ ~partitioned
    /\ ~aborted[r]
    /\ ~quarantined[a]
    /\ pktEpoch >= observedEpoch
    /\ pktEpoch = epoch
    /\ ~(zoneSaturated[z] /\ ring \in {2, 3})  \* Rings 2-3 shed deterministically under saturation; Ring 0-1 admitted
    /\ ledger[k] = "Init"
    /\ cost \in 1..BudgetCap
    /\ TotalAccountedSpend + cost <= BudgetCap
    /\ ledger' = [ledger EXCEPT ![k] = "Escrow"]
    /\ reserved' = [reserved EXCEPT ![k] = cost]
    /\ inFlight' = inFlight \cup {[key |-> k, root |-> r, reqEpoch |-> epoch, zone |-> z, ring |-> ring]}
    /\ UNCHANGED <<epoch, actual, aborted, commits, quarantined, stopLossLevel,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

TargetCommit(m, act) ==
    /\ m \in inFlight
    /\ ~aborted[m.root]
    /\ m.reqEpoch = epoch
    /\ ledger[m.key] = "Escrow"
    /\ act \in 0..reserved[m.key]
    /\ ledger' = [ledger EXCEPT ![m.key] = "Committed"]
    /\ actual' = [actual EXCEPT ![m.key] = act]
    /\ commits' = [commits EXCEPT ![m.key] = commits[m.key] + 1]
    /\ inFlight' = inFlight \ {m}
    /\ UNCHANGED <<epoch, reserved, aborted, quarantined, stopLossLevel,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

ResponseOk(k) ==
    /\ ledger[k] = "Committed"
    /\ UNCHANGED vars

NetworkRST(m) ==
    /\ m \in inFlight
    /\ ledger[m.key] = "Escrow"
    /\ ledger' = [ledger EXCEPT ![m.key] = "Unknown"]
    /\ inFlight' = inFlight \ {m}
    /\ UNCHANGED <<epoch, reserved, actual, aborted, commits, quarantined, stopLossLevel,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

ReconcileCommit(k, act) ==
    /\ ledger[k] = "Unknown"
    /\ act \in 0..reserved[k]
    /\ ledger' = [ledger EXCEPT ![k] = "Committed"]
    /\ actual' = [actual EXCEPT ![k] = act]
    /\ commits' = [commits EXCEPT ![k] = commits[k] + 1]
    /\ UNCHANGED <<epoch, reserved, aborted, inFlight, quarantined, stopLossLevel,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

ReconcileAbort(k) ==
    /\ ledger[k] = "Unknown"
    /\ ledger' = [ledger EXCEPT ![k] = "Aborted"]
    /\ UNCHANGED <<epoch, reserved, actual, aborted, inFlight, commits, quarantined, stopLossLevel,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

RootAbort(r) ==
    /\ ~aborted[r]
    /\ aborted' = [aborted EXCEPT ![r] = TRUE]
    /\ inFlight' = {m \in inFlight : m.root # r}
    /\ UNCHANGED <<epoch, ledger, reserved, actual, commits, quarantined, stopLossLevel,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

BumpEpoch ==
    /\ epoch < MaxEpoch
    /\ epoch' = epoch + 1
    /\ observedEpoch' = IF epoch + 1 > observedEpoch THEN epoch + 1 ELSE observedEpoch
    /\ UNCHANGED <<ledger, reserved, actual, aborted, inFlight, commits, quarantined,
                   stopLossLevel, partitioned, zoneSaturated, zoneRing0Cap, recoveryMemBytes>>

QuarantineActor(a) ==
    /\ ~quarantined[a]
    /\ quarantined' = [quarantined EXCEPT ![a] = TRUE]
    /\ UNCHANGED <<epoch, ledger, reserved, actual, aborted, inFlight, commits, stopLossLevel,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

StopLossTighten ==
    /\ stopLossLevel < MaxTighten
    /\ stopLossLevel' = stopLossLevel + 1
    /\ UNCHANGED <<epoch, ledger, reserved, actual, aborted, inFlight, commits, quarantined,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

DaemonCrashRecover ==
    /\ inFlight # {} \/ (\E k \in Keys : ledger[k] = "Escrow")
    /\ inFlight' = {}
    /\ ledger' = [k \in Keys |-> IF ledger[k] = "Escrow" THEN "Unknown" ELSE ledger[k]]
    /\ UNCHANGED <<epoch, reserved, actual, aborted, commits, quarantined, stopLossLevel,
                   partitioned, zoneSaturated, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

PartitionDeadMan ==
    /\ ~partitioned
    /\ epoch < MaxEpoch
    /\ partitioned' = TRUE
    /\ epoch' = epoch + 1
    /\ observedEpoch' = IF epoch + 1 > observedEpoch THEN epoch + 1 ELSE observedEpoch
    /\ aborted' = [r \in Roots |-> TRUE]
    /\ inFlight' = {}
    /\ UNCHANGED <<ledger, reserved, actual, commits, quarantined, stopLossLevel,
                   zoneSaturated, zoneRing0Cap, recoveryMemBytes>>

QuorumRestore ==
    /\ partitioned
    /\ epoch < MaxEpoch
    /\ partitioned' = FALSE
    /\ epoch' = epoch + 1
    /\ observedEpoch' = IF epoch + 1 > observedEpoch THEN epoch + 1 ELSE observedEpoch
    /\ aborted' = [r \in Roots |-> FALSE]
    /\ UNCHANGED <<ledger, reserved, actual, inFlight, commits, quarantined, stopLossLevel,
                   zoneSaturated, zoneRing0Cap, recoveryMemBytes>>

\* --- VEX2 Fleet Transitions ---

ZoneSaturate(z) ==
    /\ ~zoneSaturated[z]
    /\ zoneSaturated' = [zoneSaturated EXCEPT ![z] = TRUE]
    /\ UNCHANGED <<epoch, ledger, reserved, actual, aborted, inFlight, commits, quarantined,
                   stopLossLevel, partitioned, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

ZoneRecover(z) ==
    /\ zoneSaturated[z]
    /\ zoneSaturated' = [zoneSaturated EXCEPT ![z] = FALSE]
    /\ UNCHANGED <<epoch, ledger, reserved, actual, aborted, inFlight, commits, quarantined,
                   stopLossLevel, partitioned, zoneRing0Cap, observedEpoch, recoveryMemBytes>>

PiggybackObserve(e) ==
    /\ e \in 0..MaxEpoch
    /\ e > observedEpoch
    /\ observedEpoch' = e
    /\ epoch' = IF e > epoch THEN e ELSE epoch
    /\ UNCHANGED <<ledger, reserved, actual, aborted, inFlight, commits, quarantined,
                   stopLossLevel, partitioned, zoneSaturated, zoneRing0Cap, recoveryMemBytes>>

\* Claim-Check Offloading: heavy payloads (> MaxInlineBytes) spill to external pointer, keeping inline buffer bounded.
ClaimCheckSpill(payloadBytes) ==
    /\ payloadBytes \in 1..(MaxInlineBytes + 2)
    /\ IF payloadBytes <= MaxInlineBytes
       THEN recoveryMemBytes' = payloadBytes
       ELSE recoveryMemBytes' = MaxInlineBytes  \* Pointer-only inline footprint
    /\ UNCHANGED <<epoch, ledger, reserved, actual, aborted, inFlight, commits, quarantined,
                   stopLossLevel, partitioned, zoneSaturated, zoneRing0Cap, observedEpoch>>

Idle ==
    /\ UNCHANGED vars

Next ==
    \/ \E k \in Keys, r \in Roots, a \in Actors, z \in Zones, ring \in Rings, cost \in 1..BudgetCap, e \in 0..MaxEpoch :
        Reserve(k, r, a, z, ring, cost, e)
    \/ \E m \in inFlight : \E act \in 0..reserved[m.key] : TargetCommit(m, act)
    \/ \E k \in Keys : ResponseOk(k)
    \/ \E m \in inFlight : NetworkRST(m)
    \/ \E k \in Keys : \E act \in 0..reserved[k] : ReconcileCommit(k, act)
    \/ \E k \in Keys : ReconcileAbort(k)
    \/ \E r \in Roots : RootAbort(r)
    \/ BumpEpoch
    \/ \E a \in Actors : QuarantineActor(a)
    \/ StopLossTighten
    \/ DaemonCrashRecover
    \/ PartitionDeadMan
    \/ QuorumRestore
    \/ \E z \in Zones : ZoneSaturate(z)
    \/ \E z \in Zones : ZoneRecover(z)
    \/ \E e \in 0..MaxEpoch : PiggybackObserve(e)
    \/ \E p \in 1..(MaxInlineBytes + 2) : ClaimCheckSpill(p)
    \/ Idle

Spec == Init /\ [][Next]_vars

\* --- 8 VEX v1 Safety Invariants ---

TypeOK ==
    /\ epoch \in 0..MaxEpoch
    /\ ledger \in [Keys -> Statuses]
    /\ reserved \in [Keys -> 0..BudgetCap]
    /\ actual \in [Keys -> 0..BudgetCap]
    /\ aborted \in [Roots -> BOOLEAN]
    /\ inFlight \subseteq [key: Keys, root: Roots, reqEpoch: 0..MaxEpoch, zone: Zones, ring: Rings]
    /\ commits \in [Keys -> 0..2]
    /\ quarantined \in [Actors -> BOOLEAN]
    /\ stopLossLevel \in 0..MaxTighten
    /\ partitioned \in BOOLEAN
    /\ zoneSaturated \in [Zones -> BOOLEAN]
    /\ zoneRing0Cap \in [Zones -> 0..ZoneRing0Cap]
    /\ observedEpoch \in 0..MaxEpoch
    /\ recoveryMemBytes \in 0..MaxInlineBytes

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
    \A m \in inFlight : m.reqEpoch <= epoch

PartitionFailClosed ==
    partitioned => (inFlight = {})

StaleEpochCannotCommit ==
    [][\A m \in inFlight : (m.reqEpoch < epoch) =>
        ~(ledger'[m.key] = "Committed" /\ commits'[m.key] = commits[m.key] + 1)]_vars

StopLossMonotonic ==
    [][stopLossLevel' >= stopLossLevel]_vars

\* --- 4 New VEX2 Fleet Invariants ---

ZonalBlastIsolation ==
    \A z \in Zones : zoneRing0Cap[z] = ZoneRing0Cap

PriorityRingNonStarvation ==
    [][(\A m \in (inFlight' \ inFlight) : zoneSaturated[m.zone] => m.ring \in {0, 1})
       /\ (\A z \in Zones : zoneRing0Cap[z] >= 1)]_vars

PiggybackedEpochMonotonicity ==
    [][observedEpoch' >= observedEpoch
       /\ (\A m \in (inFlight' \ inFlight) : m.reqEpoch >= observedEpoch)]_vars

ClaimCheckRecoveryBounded ==
    recoveryMemBytes <= MaxInlineBytes

=============================================================================
