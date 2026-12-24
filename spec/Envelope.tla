------------------------------ MODULE Envelope ------------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
    Keys,       \* Finite set of canonical intent keys, e.g. {"k1", "k2"}
    Roots,      \* Finite set of root execution IDs, e.g. {"r1", "r2"}
    Actors,     \* Finite set of actor IDs, e.g. {"a1", "a2"}
    BudgetCap,  \* Hard economic ceiling, e.g. 2
    MaxEpoch,   \* Maximum monotonic epoch, e.g. 2
    MaxTighten  \* Maximum stop-loss tightening level, e.g. 2

Statuses == {"Init", "Escrow", "Committed", "Unknown", "Aborted"}

VARIABLES
    epoch,          \* Current global monotonic fencing epoch (0..MaxEpoch)
    ledger,         \* [Keys -> Statuses]
    reserved,       \* [Keys -> 0..BudgetCap]
    actual,         \* [Keys -> 0..BudgetCap]
    aborted,        \* [Roots -> BOOLEAN]
    inFlight,       \* Subset of [key: Keys, root: Roots, reqEpoch: 0..MaxEpoch]
    commits,        \* [Keys -> 0..2]
    quarantined,    \* [Actors -> BOOLEAN]
    stopLossLevel,  \* Monotonic tightening level (0..MaxTighten)
    partitioned     \* Dead-Man partition isolation flag (BOOLEAN)

vars == <<epoch, ledger, reserved, actual, aborted, inFlight, commits, quarantined, stopLossLevel, partitioned>>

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

\* VEX v1 Hardening Refinement Note:
\* 1. Group-Commit WAL: Multiple concurrent `Reserve` transitions batch their `fdatasync`,
\*    preserving the pre-dispatch durability invariant (no `k` enters `inFlight` before batch sync).
\* 2. Per-Actor Escrow Sub-Pools: `actorEscrow[a] <= MaxActorEscrow` is a strict tightening
\*    of `TotalAccountedSpend <= BudgetCap`, preserving `HardBudgetCeiling`.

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

Reserve(k, r, a, cost) ==
    /\ ~partitioned
    /\ ~aborted[r]
    /\ ~quarantined[a]
    /\ ledger[k] = "Init"
    /\ cost \in 1..BudgetCap
    /\ TotalAccountedSpend + cost <= BudgetCap
    /\ ledger' = [ledger EXCEPT ![k] = "Escrow"]
    /\ reserved' = [reserved EXCEPT ![k] = cost]
    /\ inFlight' = inFlight \cup {[key |-> k, root |-> r, reqEpoch |-> epoch]}
    /\ UNCHANGED <<epoch, actual, aborted, commits, quarantined, stopLossLevel, partitioned>>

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
    /\ UNCHANGED <<epoch, reserved, aborted, quarantined, stopLossLevel, partitioned>>

ResponseOk(k) ==
    /\ ledger[k] = "Committed"
    /\ UNCHANGED vars

NetworkRST(m) ==
    /\ m \in inFlight
    /\ ledger[m.key] = "Escrow"
    /\ ledger' = [ledger EXCEPT ![m.key] = "Unknown"]
    /\ inFlight' = inFlight \ {m}
    /\ UNCHANGED <<epoch, reserved, actual, aborted, commits, quarantined, stopLossLevel, partitioned>>

ReconcileCommit(k, act) ==
    /\ ledger[k] = "Unknown"
    /\ act \in 0..reserved[k]
    /\ ledger' = [ledger EXCEPT ![k] = "Committed"]
    /\ actual' = [actual EXCEPT ![k] = act]
    /\ commits' = [commits EXCEPT ![k] = commits[k] + 1]
    /\ UNCHANGED <<epoch, reserved, aborted, inFlight, quarantined, stopLossLevel, partitioned>>

ReconcileAbort(k) ==
    /\ ledger[k] = "Unknown"
    /\ ledger' = [ledger EXCEPT ![k] = "Aborted"]
    /\ UNCHANGED <<epoch, reserved, actual, aborted, inFlight, commits, quarantined, stopLossLevel, partitioned>>

RootAbort(r) ==
    /\ ~aborted[r]
    /\ aborted' = [aborted EXCEPT ![r] = TRUE]
    /\ inFlight' = {m \in inFlight : m.root # r}
    /\ UNCHANGED <<epoch, ledger, reserved, actual, commits, quarantined, stopLossLevel, partitioned>>

BumpEpoch ==
    /\ epoch < MaxEpoch
    /\ epoch' = epoch + 1
    /\ UNCHANGED <<ledger, reserved, actual, aborted, inFlight, commits, quarantined, stopLossLevel, partitioned>>

QuarantineActor(a) ==
    /\ ~quarantined[a]
    /\ quarantined' = [quarantined EXCEPT ![a] = TRUE]
    /\ UNCHANGED <<epoch, ledger, reserved, actual, aborted, inFlight, commits, stopLossLevel, partitioned>>

StopLossTighten ==
    /\ stopLossLevel < MaxTighten
    /\ stopLossLevel' = stopLossLevel + 1
    /\ UNCHANGED <<epoch, ledger, reserved, actual, aborted, inFlight, commits, quarantined, partitioned>>

\* Step 3: Daemon crash & WAL recovery — volatile inFlight cleared, pre-crash Escrow quarantined to Unknown.
DaemonCrashRecover ==
    /\ inFlight # {} \/ (\E k \in Keys : ledger[k] = "Escrow")
    /\ inFlight' = {}
    /\ ledger' = [k \in Keys |-> IF ledger[k] = "Escrow" THEN "Unknown" ELSE ledger[k]]
    /\ UNCHANGED <<epoch, reserved, actual, aborted, commits, quarantined, stopLossLevel, partitioned>>

\* Step 3: Dead-Man quorum lease expiration -> PARTITION_ISOLATED, epoch++, active roots aborted.
PartitionDeadMan ==
    /\ ~partitioned
    /\ epoch < MaxEpoch
    /\ partitioned' = TRUE
    /\ epoch' = epoch + 1
    /\ aborted' = [r \in Roots |-> TRUE]
    /\ inFlight' = {}
    /\ UNCHANGED <<ledger, reserved, actual, commits, quarantined, stopLossLevel>>

\* Step 3: Quorum restore at strictly higher epoch exits PARTITION_ISOLATED.
QuorumRestore ==
    /\ partitioned
    /\ epoch < MaxEpoch
    /\ partitioned' = FALSE
    /\ epoch' = epoch + 1
    /\ aborted' = [r \in Roots |-> FALSE]
    /\ UNCHANGED <<ledger, reserved, actual, inFlight, commits, quarantined, stopLossLevel>>

Idle ==
    /\ UNCHANGED vars

Next ==
    \/ \E k \in Keys, r \in Roots, a \in Actors, cost \in 1..BudgetCap : Reserve(k, r, a, cost)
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
    \/ Idle

Spec == Init /\ [][Next]_vars

\* --- Safety Invariants ---

TypeOK ==
    /\ epoch \in 0..MaxEpoch
    /\ ledger \in [Keys -> Statuses]
    /\ reserved \in [Keys -> 0..BudgetCap]
    /\ actual \in [Keys -> 0..BudgetCap]
    /\ aborted \in [Roots -> BOOLEAN]
    /\ inFlight \subseteq [key: Keys, root: Roots, reqEpoch: 0..MaxEpoch]
    /\ commits \in [Keys -> 0..2]
    /\ quarantined \in [Actors -> BOOLEAN]
    /\ stopLossLevel \in 0..MaxTighten
    /\ partitioned \in BOOLEAN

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

=============================================================================
