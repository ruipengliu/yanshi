-------------------------- MODULE SlotReshardFence --------------------------
EXTENDS Naturals

(* 单批槽位，初始目标不服务该批数据。普通写者和租约分别建模。
   提交目标事务时同时发布数据、接管标记和世代。路由加载可滞后。
   崩溃只丢失未提交的暂存数据，重试在持久化阶段继续。 *)
CONSTANTS Keys, Leases, MaxVer
VARIABLES phase, src, dst, staged, writers, leases, latest, version, route, epoch, retry
vars == <<phase, src, dst, staged, writers, leases, latest, version, route, epoch, retry>>
Empty == [k \in Keys |-> 0]
Owned == phase \in {"owned","purged"}
Writable == phase \in {"open","draining"}

TypeOK ==
    /\ phase \in {"open","draining","sealed","owned","purged"}
    /\ src \in [Keys -> 0..MaxVer]
    /\ dst \in [Keys -> 0..MaxVer]
    /\ staged \subseteq Keys
    /\ writers \subseteq Keys
    /\ leases \subseteq Leases
    /\ latest \in [Keys -> 0..MaxVer]
    /\ version \in [Keys -> 0..MaxVer]
    /\ route \in {"src","dst"}
    /\ epoch \in 0..1
    /\ retry \in BOOLEAN

Init ==
    /\ phase = "open" /\ route = "src" /\ epoch = 0 /\ retry=FALSE
    /\ src = Empty /\ dst = Empty /\ latest = Empty /\ version = Empty
    /\ staged = {} /\ writers = {} /\ leases = {}

BeginWrite(k) ==
    /\ Writable /\ k \notin writers
    /\ writers' = writers \cup {k}
    /\ UNCHANGED <<phase,src,dst,staged,leases,latest,version,route,epoch,retry>>

\* 0 表示删除，版本单调增加。普通事务可在排空期间结束。
Commit(k,v) ==
    /\ v \in 0..MaxVer /\ (v=0 \/ v=version[k]+1)
    /\ \/ /\ k \in writers
          /\ src' = [src EXCEPT ![k]=v] /\ dst'=dst
          /\ writers'=writers \ {k}
       \/ /\ route="dst"
          /\ dst' = [dst EXCEPT ![k]=v] /\ src'=src
          /\ writers'=writers
    /\ latest'=[latest EXCEPT ![k]=v]
    /\ version'=[version EXCEPT ![k]=IF v=0 THEN @ ELSE v]
    /\ UNCHANGED <<phase,staged,leases,route,epoch,retry>>

Lease(l) ==
    /\ \/ /\ phase="open" /\ leases'=leases \cup {l}
       \/ /\ l \in leases /\ leases'=leases \ {l}
    /\ UNCHANGED <<phase,src,dst,staged,writers,latest,version,route,epoch,retry>>

Fence ==
    /\ phase="open" /\ writers={} /\ phase'="draining"
    /\ UNCHANGED <<src,dst,staged,writers,leases,latest,version,route,epoch,retry>>

Seal ==
    /\ phase="draining" /\ leases={} /\ writers={} /\ phase'="sealed"
    /\ UNCHANGED <<src,dst,staged,writers,leases,latest,version,route,epoch,retry>>

Stage(k) ==
    /\ phase="sealed" /\ staged'=staged \cup {k}
    /\ UNCHANGED <<phase,src,dst,writers,leases,latest,version,route,epoch,retry>>

Publish ==
    /\ phase="sealed" /\ staged=Keys
    /\ dst'=src /\ phase'="owned" /\ epoch'=epoch+1 /\ staged'={}
    /\ UNCHANGED <<src,writers,leases,latest,version,route,retry>>

CrashAndRetry ==
    /\ staged'={} /\ retry'=TRUE
    /\ UNCHANGED <<phase,src,dst,writers,leases,latest,version,route,epoch>>

Reload ==
    /\ Owned /\ route'="dst"
    /\ UNCHANGED <<phase,src,dst,staged,writers,leases,latest,version,epoch,retry>>

Purge ==
    /\ phase="owned" /\ phase'="purged" /\ src'=Empty
    /\ UNCHANGED <<dst,staged,writers,leases,latest,version,route,epoch,retry>>

Next ==
    \/ \E k \in Keys : BeginWrite(k) \/ Stage(k) \/ (\E v \in 0..MaxVer : Commit(k,v))
    \/ \E l \in Leases : Lease(l)
    \/ Fence \/ Seal \/ Publish \/ CrashAndRetry \/ Reload \/ Purge

Authority == IF Owned THEN dst ELSE src
NoLostCommittedWrites == Authority = latest
NoDeletedRowResurrection == \A k \in Keys : latest[k]=0 => Authority[k]=0
SingleOwnerAfterCutover == /\ (~Writable => (writers={} /\ leases={}))
                           /\ (route="dst" => Owned)
                           /\ (Owned <=> epoch=1)
NoPartialVisibility == ~Owned => dst=Empty

Spec == Init /\ [][Next]_vars
=============================================================================
