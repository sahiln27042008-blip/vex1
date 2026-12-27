---- MODULE EnvelopeV2_TTrace_1798365440 ----
EXTENDS Sequences, TLCExt, EnvelopeV2, Toolbox, Naturals, TLC

_expression ==
    LET EnvelopeV2_TEExpression == INSTANCE EnvelopeV2_TEExpression
    IN EnvelopeV2_TEExpression!expression
----

_trace ==
    LET EnvelopeV2_TETrace == INSTANCE EnvelopeV2_TETrace
    IN EnvelopeV2_TETrace!trace
----

_inv ==
    ~(
        TLCGet("level") = Len(_TETrace)
        /\
        ledger = ([k1 |-> "Escrow", k2 |-> "Escrow"])
        /\
        actual = ([k1 |-> 0, k2 |-> 0])
        /\
        recoveryMemBytes = (0)
        /\
        aborted = ([r1 |-> FALSE, r2 |-> FALSE])
        /\
        observedEpoch = (0)
        /\
        partitioned = (FALSE)
        /\
        epoch = (0)
        /\
        inFlight = ({[key |-> "k1", ring |-> 2, root |-> "r2", reqEpoch |-> 0, zone |-> "zA"], [key |-> "k2", ring |-> 0, root |-> "r1", reqEpoch |-> 0, zone |-> "zA"]})
        /\
        quarantined = ([a1 |-> FALSE, a2 |-> FALSE])
        /\
        zoneSaturated = ([zA |-> TRUE, zB |-> FALSE])
        /\
        reserved = ([k1 |-> 1, k2 |-> 1])
        /\
        zoneRing0Cap = ([zA |-> 1, zB |-> 1])
        /\
        commits = ([k1 |-> 0, k2 |-> 0])
        /\
        stopLossLevel = (0)
    )
----

_init ==
    /\ epoch = _TETrace[1].epoch
    /\ quarantined = _TETrace[1].quarantined
    /\ aborted = _TETrace[1].aborted
    /\ partitioned = _TETrace[1].partitioned
    /\ stopLossLevel = _TETrace[1].stopLossLevel
    /\ zoneSaturated = _TETrace[1].zoneSaturated
    /\ observedEpoch = _TETrace[1].observedEpoch
    /\ zoneRing0Cap = _TETrace[1].zoneRing0Cap
    /\ recoveryMemBytes = _TETrace[1].recoveryMemBytes
    /\ actual = _TETrace[1].actual
    /\ reserved = _TETrace[1].reserved
    /\ inFlight = _TETrace[1].inFlight
    /\ ledger = _TETrace[1].ledger
    /\ commits = _TETrace[1].commits
----

_next ==
    /\ \E i,j \in DOMAIN _TETrace:
        /\ \/ /\ j = i + 1
              /\ i = TLCGet("level")
        /\ epoch  = _TETrace[i].epoch
        /\ epoch' = _TETrace[j].epoch
        /\ quarantined  = _TETrace[i].quarantined
        /\ quarantined' = _TETrace[j].quarantined
        /\ aborted  = _TETrace[i].aborted
        /\ aborted' = _TETrace[j].aborted
        /\ partitioned  = _TETrace[i].partitioned
        /\ partitioned' = _TETrace[j].partitioned
        /\ stopLossLevel  = _TETrace[i].stopLossLevel
        /\ stopLossLevel' = _TETrace[j].stopLossLevel
        /\ zoneSaturated  = _TETrace[i].zoneSaturated
        /\ zoneSaturated' = _TETrace[j].zoneSaturated
        /\ observedEpoch  = _TETrace[i].observedEpoch
        /\ observedEpoch' = _TETrace[j].observedEpoch
        /\ zoneRing0Cap  = _TETrace[i].zoneRing0Cap
        /\ zoneRing0Cap' = _TETrace[j].zoneRing0Cap
        /\ recoveryMemBytes  = _TETrace[i].recoveryMemBytes
        /\ recoveryMemBytes' = _TETrace[j].recoveryMemBytes
        /\ actual  = _TETrace[i].actual
        /\ actual' = _TETrace[j].actual
        /\ reserved  = _TETrace[i].reserved
        /\ reserved' = _TETrace[j].reserved
        /\ inFlight  = _TETrace[i].inFlight
        /\ inFlight' = _TETrace[j].inFlight
        /\ ledger  = _TETrace[i].ledger
        /\ ledger' = _TETrace[j].ledger
        /\ commits  = _TETrace[i].commits
        /\ commits' = _TETrace[j].commits

\* Uncomment the ASSUME below to write the states of the error trace
\* to the given file in Json format. Note that you can pass any tuple
\* to `JsonSerialize`. For example, a sub-sequence of _TETrace.
    \* ASSUME
    \*     LET J == INSTANCE Json
    \*         IN J!JsonSerialize("EnvelopeV2_TTrace_1798365440.json", _TETrace)

=============================================================================

 Note that you can extract this module `EnvelopeV2_TEExpression`
  to a dedicated file to reuse `expression` (the module in the 
  dedicated `EnvelopeV2_TEExpression.tla` file takes precedence 
  over the module `EnvelopeV2_TEExpression` below).

---- MODULE EnvelopeV2_TEExpression ----
EXTENDS Sequences, TLCExt, EnvelopeV2, Toolbox, Naturals, TLC

expression == 
    [
        \* To hide variables of the `EnvelopeV2` spec from the error trace,
        \* remove the variables below.  The trace will be written in the order
        \* of the fields of this record.
        epoch |-> epoch
        ,quarantined |-> quarantined
        ,aborted |-> aborted
        ,partitioned |-> partitioned
        ,stopLossLevel |-> stopLossLevel
        ,zoneSaturated |-> zoneSaturated
        ,observedEpoch |-> observedEpoch
        ,zoneRing0Cap |-> zoneRing0Cap
        ,recoveryMemBytes |-> recoveryMemBytes
        ,actual |-> actual
        ,reserved |-> reserved
        ,inFlight |-> inFlight
        ,ledger |-> ledger
        ,commits |-> commits
        
        \* Put additional constant-, state-, and action-level expressions here:
        \* ,_stateNumber |-> _TEPosition
        \* ,_epochUnchanged |-> epoch = epoch'
        
        \* Format the `epoch` variable as Json value.
        \* ,_epochJson |->
        \*     LET J == INSTANCE Json
        \*     IN J!ToJson(epoch)
        
        \* Lastly, you may build expressions over arbitrary sets of states by
        \* leveraging the _TETrace operator.  For example, this is how to
        \* count the number of times a spec variable changed up to the current
        \* state in the trace.
        \* ,_epochModCount |->
        \*     LET F[s \in DOMAIN _TETrace] ==
        \*         IF s = 1 THEN 0
        \*         ELSE IF _TETrace[s].epoch # _TETrace[s-1].epoch
        \*             THEN 1 + F[s-1] ELSE F[s-1]
        \*     IN F[_TEPosition - 1]
    ]

=============================================================================



Parsing and semantic processing can take forever if the trace below is long.
 In this case, it is advised to uncomment the module below to deserialize the
 trace from a generated binary file.

\*
\*---- MODULE EnvelopeV2_TETrace ----
\*EXTENDS IOUtils, EnvelopeV2, TLC
\*
\*trace == IODeserialize("EnvelopeV2_TTrace_1798365440.bin", TRUE)
\*
\*=============================================================================
\*

---- MODULE EnvelopeV2_TETrace ----
EXTENDS EnvelopeV2, TLC

trace == 
    <<
    ([ledger |-> [k1 |-> "Init", k2 |-> "Init"],actual |-> [k1 |-> 0, k2 |-> 0],recoveryMemBytes |-> 0,aborted |-> [r1 |-> FALSE, r2 |-> FALSE],observedEpoch |-> 0,partitioned |-> FALSE,epoch |-> 0,inFlight |-> {},quarantined |-> [a1 |-> FALSE, a2 |-> FALSE],zoneSaturated |-> [zA |-> FALSE, zB |-> FALSE],reserved |-> [k1 |-> 0, k2 |-> 0],zoneRing0Cap |-> [zA |-> 1, zB |-> 1],commits |-> [k1 |-> 0, k2 |-> 0],stopLossLevel |-> 0]),
    ([ledger |-> [k1 |-> "Init", k2 |-> "Escrow"],actual |-> [k1 |-> 0, k2 |-> 0],recoveryMemBytes |-> 0,aborted |-> [r1 |-> FALSE, r2 |-> FALSE],observedEpoch |-> 0,partitioned |-> FALSE,epoch |-> 0,inFlight |-> {[key |-> "k2", ring |-> 0, root |-> "r1", reqEpoch |-> 0, zone |-> "zA"]},quarantined |-> [a1 |-> FALSE, a2 |-> FALSE],zoneSaturated |-> [zA |-> FALSE, zB |-> FALSE],reserved |-> [k1 |-> 0, k2 |-> 1],zoneRing0Cap |-> [zA |-> 1, zB |-> 1],commits |-> [k1 |-> 0, k2 |-> 0],stopLossLevel |-> 0]),
    ([ledger |-> [k1 |-> "Escrow", k2 |-> "Escrow"],actual |-> [k1 |-> 0, k2 |-> 0],recoveryMemBytes |-> 0,aborted |-> [r1 |-> FALSE, r2 |-> FALSE],observedEpoch |-> 0,partitioned |-> FALSE,epoch |-> 0,inFlight |-> {[key |-> "k1", ring |-> 2, root |-> "r2", reqEpoch |-> 0, zone |-> "zA"], [key |-> "k2", ring |-> 0, root |-> "r1", reqEpoch |-> 0, zone |-> "zA"]},quarantined |-> [a1 |-> FALSE, a2 |-> FALSE],zoneSaturated |-> [zA |-> FALSE, zB |-> FALSE],reserved |-> [k1 |-> 1, k2 |-> 1],zoneRing0Cap |-> [zA |-> 1, zB |-> 1],commits |-> [k1 |-> 0, k2 |-> 0],stopLossLevel |-> 0]),
    ([ledger |-> [k1 |-> "Escrow", k2 |-> "Escrow"],actual |-> [k1 |-> 0, k2 |-> 0],recoveryMemBytes |-> 0,aborted |-> [r1 |-> FALSE, r2 |-> FALSE],observedEpoch |-> 0,partitioned |-> FALSE,epoch |-> 0,inFlight |-> {[key |-> "k1", ring |-> 2, root |-> "r2", reqEpoch |-> 0, zone |-> "zA"], [key |-> "k2", ring |-> 0, root |-> "r1", reqEpoch |-> 0, zone |-> "zA"]},quarantined |-> [a1 |-> FALSE, a2 |-> FALSE],zoneSaturated |-> [zA |-> TRUE, zB |-> FALSE],reserved |-> [k1 |-> 1, k2 |-> 1],zoneRing0Cap |-> [zA |-> 1, zB |-> 1],commits |-> [k1 |-> 0, k2 |-> 0],stopLossLevel |-> 0])
    >>
----


=============================================================================

---- CONFIG EnvelopeV2_TTrace_1798365440 ----
CONSTANTS
    Keys = { "k1" , "k2" }
    Roots = { "r1" , "r2" }
    Actors = { "a1" , "a2" }
    Zones = { "zA" , "zB" }
    Rings = { 0 , 1 , 2 , 3 }
    BudgetCap = 2
    MaxEpoch = 2
    MaxTighten = 2
    ZoneRing0Cap = 1
    MaxInlineBytes = 1

INVARIANT
    _inv

CHECK_DEADLOCK
    \* CHECK_DEADLOCK off because of PROPERTY or INVARIANT above.
    FALSE

INIT
    _init

NEXT
    _next

CONSTANT
    _TETrace <- _trace

ALIAS
    _expression
=============================================================================
\* Generated on Sun Dec 27 15:27:21 IST 2026