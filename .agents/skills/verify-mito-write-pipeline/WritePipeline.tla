---------------------------- MODULE WritePipeline ----------------------------
\* One Mito region, its region worker, and a WAL whose appends may complete after
\* the worker submitted them. SKILL.md maps every action to the code.
EXTENDS Integers, Sequences

CONSTANTS MaxId,                  \* WAL entry ids 1..MaxId, one write request each
          MaxInflight,            \* submitted writes the worker may hold at once
          MaxMem,                 \* memtable freezes allowed
          Serial,                 \* the worker awaits each WAL append in its own round
          SkipDrainOf,            \* one handler that does not drain ("none" for all drain)
          AckAfterApply,          \* waiters are answered only after the memtable install
          RefreshAtApply,         \* a write goes into the mutable memtable current at apply time
          WaitDurable,            \* a write is applied only after its WAL append completed
          PrefixApply,            \* writes are applied from the queue front, in submit order
          ObsoleteUpToSnapshot    \* a finished flush obsoletes the WAL up to its freeze snapshot

VARIABLES fifo, nextId, applied, acked, failed, durable, lastEntryId, applyMem,
          mem, flushMem, flushSnap, flushWritten, flushPublished, flushContent, sst, obsoleteUpTo,
          role, workerFenced, reportDue, reported, applyAfterWorkerLeave, applyAfterAnyLeave,
          undrainedChange

writeVars == <<fifo, nextId, applied, acked, failed, durable, lastEntryId, applyMem>>
flushVars == <<mem, flushMem, flushSnap, flushWritten, flushPublished, flushContent, sst,
               obsoleteUpTo>>
roleVars == <<role, workerFenced, reportDue, reported, applyAfterWorkerLeave, applyAfterAnyLeave,
              undrainedChange>>
vars == <<writeVars, flushVars, roleVars>>

Ids == 1..MaxId
Range(s) == {s[i] : i \in DOMAIN s}
Max(a, b) == IF a > b THEN a ELSE b
\* Roles of a region the worker removed.
Gone == {"Closed", "Dropped"}

Init ==
  /\ fifo = <<>> /\ nextId = 1 /\ applied = <<>>
  /\ acked = {} /\ failed = {} /\ durable = {}
  /\ lastEntryId = 0
  /\ applyMem = [i \in Ids |-> -1]
  /\ mem = 0 /\ flushMem = -1 /\ flushSnap = 0 /\ flushContent = {}
  /\ flushWritten = FALSE /\ flushPublished = FALSE
  /\ sst = {} /\ obsoleteUpTo = 0
  /\ role = "Writable" /\ workerFenced = FALSE /\ reportDue = "none" /\ reported = -1
  /\ applyAfterWorkerLeave = FALSE /\ applyAfterAnyLeave = FALSE /\ undrainedChange = FALSE

\* The worker can start another step. The serial loop cannot while an append is in flight.
WorkerFree == Serial => fifo = <<>>
Drained(handler) == handler # SkipDrainOf => fifo = <<>>
\* Worker-run state changes with no data effect in the model; SKILL.md maps each one.
OtherHandlers == {"Alter", "Truncate", "EditRequest"}
\* Records a worker-run state change taken while a write is in flight.
MarkChange == undrainedChange' = (undrainedChange \/ fifo # <<>>)

\* Worker: prepare checks the role, and of the states represented here process_write_requests
\* admits only a writable leader; then the WAL append is submitted and yields a ticket.
Submit ==
  /\ WorkerFree
  /\ role = "Writable"
  /\ nextId <= MaxId
  /\ Len(fifo) < MaxInflight
  /\ fifo' = Append(fifo, [id |-> nextId, st |-> "pending", mem |-> mem])
  /\ nextId' = nextId + 1
  /\ UNCHANGED <<applied, acked, failed, durable, lastEntryId, applyMem, flushVars, roleVars>>

Pending == {i \in 1..Len(fifo) : fifo[i].st = "pending"}

\* Environment: the WAL completes the oldest pending append.
StoreOk ==
  /\ Pending # {}
  /\ LET i == CHOOSE j \in Pending : \A k \in Pending : j <= k IN
       /\ fifo' = [fifo EXCEPT ![i].st = "ok"]
       /\ durable' = durable \cup {fifo[i].id}
  /\ UNCHANGED <<nextId, applied, acked, failed, lastEntryId, applyMem, flushVars, roleVars>>

\* Environment: the WAL fails the oldest pending appends; later ones may stay pending.
StoreFail ==
  \E n \in Pending :
    /\ fifo' = [j \in 1..Len(fifo) |->
                  IF fifo[j].st = "pending" /\ j <= n THEN [fifo[j] EXCEPT !.st = "fail"] ELSE fifo[j]]
    /\ UNCHANGED <<nextId, applied, acked, failed, durable, lastEntryId, applyMem, flushVars,
                   roleVars>>

Applicable(r) == ~WaitDurable \/ r.st # "pending"

\* Length of the longest queue prefix that can be applied.
ReadyLen ==
  CHOOSE k \in 0..Len(fifo) :
    /\ \A j \in 1..k : Applicable(fifo[j])
    /\ (k = Len(fifo) \/ ~Applicable(fifo[k + 1]))

\* Write the memtables of `batch`, publish the last entry id, answer the waiters.
ApplyBatch(batch, rest) ==
  LET ok == SelectSeq(batch, LAMBDA r : r.st # "fail")
      newIds == [i \in 1..Len(ok) |-> ok[i].id]
      target(r) == IF RefreshAtApply THEN mem ELSE r.mem
  IN
  /\ fifo' = rest
  /\ applied' = applied \o newIds
  /\ applyMem' = [i \in Ids |->
                    IF i \in Range(newIds) THEN target(CHOOSE r \in Range(ok) : r.id = i)
                    ELSE applyMem[i]]
  /\ acked' = acked \cup Range(newIds)
  /\ failed' = failed \cup {r.id : r \in {x \in Range(batch) : x.st = "fail"}}
  /\ lastEntryId' = IF newIds = <<>> THEN lastEntryId ELSE newIds[Len(newIds)]
  /\ applyAfterWorkerLeave' = (applyAfterWorkerLeave \/ (workerFenced /\ newIds # <<>>))
  /\ applyAfterAnyLeave' = (applyAfterAnyLeave \/ (role # "Writable" /\ newIds # <<>>))
  /\ UNCHANGED <<nextId, durable, flushVars, role, workerFenced, reportDue, reported,
                 undrainedChange>>

\* Worker: apply one or more completed writes from the queue front.
ApplyReady ==
  /\ PrefixApply
  /\ \E k \in 1..ReadyLen : ApplyBatch(SubSeq(fifo, 1, k), SubSeq(fifo, k + 1, Len(fifo)))

\* Broken variant: apply any completed write, ignoring the queue order.
ApplyAny ==
  /\ ~PrefixApply
  /\ \E i \in 1..Len(fifo) :
       /\ Applicable(fifo[i])
       /\ ApplyBatch(<<fifo[i]>>, SubSeq(fifo, 1, i - 1) \o SubSeq(fifo, i + 1, Len(fifo)))

\* Broken variant: answer a waiter whose append completed before installing its rows.
AckEarly ==
  /\ ~AckAfterApply
  /\ \E i \in 1..Len(fifo) : fifo[i].st = "ok" /\ acked' = acked \cup {fifo[i].id}
  /\ UNCHANGED <<fifo, nextId, applied, failed, durable, lastEntryId, applyMem, flushVars,
                 roleVars>>

\* Worker: a graceful change to DowngradingLeader or Follower fences writes (a writable leader
\* becomes downgrading); a spawned task sets the target role and reports last_entry_id later.
Downgrade ==
  \E target \in {"Downgrading", "Follower"} :
    /\ WorkerFree /\ Drained("Downgrade")
    /\ reportDue = "none" /\ reported = -1
    /\ role \in IF target = "Follower" THEN {"Writable", "Downgrading", "Follower"}
                                       ELSE {"Writable", "Downgrading"}
    /\ role' = IF role = "Writable" THEN "Downgrading" ELSE role
    /\ workerFenced' = TRUE /\ reportDue' = target /\ MarkChange
    /\ UNCHANGED <<writeVars, flushVars, reported, applyAfterWorkerLeave, applyAfterAnyLeave>>

\* Environment: the spawned task sets or confirms Follower for a Follower request, then reads
\* last_entry_id for the reply.
ReportLastEntryId ==
  /\ reportDue # "none"
  /\ role' = IF reportDue = "Follower" /\ role \notin Gone THEN "Follower" ELSE role
  /\ reported' = lastEntryId /\ reportDue' = "none"
  /\ UNCHANGED <<writeVars, flushVars, workerFenced, applyAfterWorkerLeave, applyAfterAnyLeave,
                 undrainedChange>>

\* A close or drop that succeeds removes the region and ends the epoch. A closed region's data
\* stays recoverable; a dropped region's data is deleted on purpose.
Remove(handler, gone) ==
  /\ WorkerFree /\ Drained(handler)
  /\ role' = gone /\ workerFenced' = TRUE /\ MarkChange
  /\ UNCHANGED <<writeVars, flushVars, reportDue, reported, applyAfterWorkerLeave,
                 applyAfterAnyLeave>>

\* Worker: close the region, in any role.
Close == role \notin Gone /\ Remove("Close", "Closed")

\* Worker: drop the region. Of the states represented here only a writable leader can be marked
\* dropping (writable_region, set_dropping); during a flush, try_cancel_and_add_ddl queues the
\* drop behind it instead.
Drop == role = "Writable" /\ flushMem = -1 /\ Remove("Drop", "Dropped")

\* The alter waits for empty memtables; AlterGuard.cfg sets this to FALSE as a broken variant.
AlterNeedsEmptyMemtables == TRUE

\* When a writable leader takes each handler; otherwise the code rejects or queues it. An edit
\* runs during a flush unless DDLs or compaction block edits (scheduler_blocks_region_edits); a
\* truncate waits for the flush (try_cancel_and_add_ddl); an alter with rows in any memtable,
\* the frozen one included, flushes and queues itself (execute_alter_request).
OtherReady(h) ==
  /\ role = "Writable"
  /\ h \in {"Alter", "Truncate"} => flushMem = -1
  /\ (h = "Alter" /\ AlterNeedsEmptyMemtables) => ~\E i \in Ids : applyMem[i] = mem

\* Worker: another state change that shares the drain.
OtherChangeBy(h) ==
  /\ WorkerFree /\ Drained(h) /\ OtherReady(h)
  /\ MarkChange
  /\ UNCHANGED <<writeVars, flushVars, role, workerFenced, reportDue, reported,
                 applyAfterWorkerLeave, applyAfterAnyLeave>>
OtherChange == \E h \in OtherHandlers : OtherChangeBy(h)

\* Environment: a role change made outside the worker, not bound to drain. It can leave the
\* region a (still flushable) downgrading leader or a Follower, and fences nothing for the worker.
ExternalDemote ==
  /\ role = "Writable"
  /\ role' \in {"Downgrading", "Follower"}
  /\ UNCHANGED <<writeVars, flushVars, workerFenced, reportDue, reported, applyAfterWorkerLeave,
                 applyAfterAnyLeave, undrainedChange>>

\* Worker: freeze the mutable memtable of a writable or downgrading leader that holds rows, and
\* snapshot last_entry_id (schedule_flush_task). A freeze never drains by itself. A downgrading
\* leader freezes through a Flush DDL, after the request drain (worker.rs), or undrained when a
\* demotion made outside the worker (MitoEngine::set_region_role) lands between a background
\* selector's is_writable check (handle_flush.rs flush_periodically and the other selectors) and
\* freeze_mutable, inside one synchronous call that no worker apply can interleave: neither
\* schedule_flush nor schedule_flush_task rechecks the role. The guard admits an undrained freeze
\* in any downgrading state, for example after a later apply, which the code cannot reach. This
\* sound over-approximation is kept on purpose: the narrow race is reachable, and excluding every
\* undrained downgrading freeze would hide it. A staging region with rows is refused;
\* schedule_flush returns on empty memtables and merges into an active flush.
Freeze ==
  /\ WorkerFree
  /\ role \in {"Writable", "Downgrading"}
  /\ flushMem = -1
  /\ \E i \in Ids : applyMem[i] = mem
  /\ mem < MaxMem
  /\ flushMem' = mem /\ flushSnap' = lastEntryId /\ mem' = mem + 1
  /\ flushWritten' = FALSE /\ flushPublished' = FALSE
  /\ UNCHANGED <<writeVars, flushContent, sst, obsoleteUpTo, roleVars>>

\* Environment: the flush job writes the frozen memtable's rows to an SST.
FlushWrite ==
  /\ flushMem # -1 /\ ~flushWritten
  /\ flushContent' = {i \in Ids : applyMem[i] = flushMem} /\ flushWritten' = TRUE
  /\ UNCHANGED <<writeVars, mem, flushMem, flushSnap, flushPublished, sst, obsoleteUpTo, roleVars>>

\* Environment: the flush job publishes the manifest edit for that SST, which only a leader can
\* do. A flush that cannot publish never finishes here.
FlushPublish ==
  /\ flushWritten /\ ~flushPublished
  /\ role \in {"Writable", "Downgrading"}
  /\ flushPublished' = TRUE
  /\ UNCHANGED <<writeVars, mem, flushMem, flushSnap, flushWritten, flushContent, sst,
                 obsoleteUpTo, roleVars>>

\* Worker: the published flush result makes the SST visible, drops the memtable, obsoletes the
\* WAL. It is delivered after a later demotion, but a removed region is gone.
FlushDone ==
  /\ WorkerFree /\ Drained("FlushResult")
  /\ role \notin Gone
  /\ flushMem # -1 /\ flushPublished
  /\ sst' = sst \cup flushContent
  /\ obsoleteUpTo' = Max(obsoleteUpTo, IF ObsoleteUpToSnapshot THEN flushSnap ELSE lastEntryId)
  /\ flushMem' = -1 /\ MarkChange
  /\ UNCHANGED <<writeVars, mem, flushSnap, flushWritten, flushPublished, flushContent, role,
                 workerFenced, reportDue, reported, applyAfterWorkerLeave, applyAfterAnyLeave>>

Worker == Submit \/ ApplyReady \/ ApplyAny \/ AckEarly \/ Downgrade \/ Close \/ Drop \/ OtherChange
          \/ Freeze \/ FlushDone
Env == StoreOk \/ StoreFail \/ ReportLastEntryId \/ ExternalDemote \/ FlushWrite \/ FlushPublish
Next == Worker \/ Env

Spec == Init /\ [][Next]_vars /\ WF_vars(StoreOk) /\ WF_vars(ApplyReady \/ ApplyAny)
\* Broken variant: the worker does not wake up when a ticket completes.
SpecNoWake == Init /\ [][Next]_vars /\ WF_vars(StoreOk)

-----------------------------------------------------------------------------
NoApplyAfterWorkerLeave == ~applyAfterWorkerLeave
NoApplyAfterAnyLeave == ~applyAfterAnyLeave
StateChangesDrained == ~undrainedChange
ReportCoversAcked == reported >= 0 => \A i \in acked : i <= reported
ApplyOrderIsWalOrder == \A i, j \in 1..Len(applied) : i < j => applied[i] < applied[j]
AckedIsDurableAndApplied == \A i \in acked : i \in durable /\ i \in Range(applied)
\* Readable while the region is served: close and drop unregister it, and a scan looks the
\* region up first (engine.rs). Live memtables: the mutable one and the frozen one
\* under flush; older ones are gone.
AckedVisible ==
  role \notin Gone =>
  \A i \in acked : i \in sst \/ applyMem[i] = mem \/ (flushMem # -1 /\ applyMem[i] = flushMem)
\* Recoverable unless the region was dropped on purpose; a closed region can be reopened.
AckedRecoverable ==
  role = "Dropped" \/ \A i \in acked : i \in sst \/ (i \in durable /\ i > obsoleteUpTo)
\* Checks the handler guards: during a flush no drop, truncate or alter is enabled, and an alter
\* also waits while the mutable memtable holds rows.
HandlersWaitForFlush ==
  /\ flushMem # -1 => ~ENABLED (Drop \/ OtherChangeBy("Truncate") \/ OtherChangeBy("Alter"))
  /\ (\E i \in Ids : applyMem[i] = mem) => ~ENABLED OtherChangeBy("Alter")
\* The serial loop holds at most one append in flight.
SerialOneInFlight == Serial => Len(fifo) <= 1
EveryWriteAnswered == \A i \in Ids : [](i < nextId => <>(i \in acked \cup failed))
=============================================================================
