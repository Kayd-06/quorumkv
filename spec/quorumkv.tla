---------------------------- MODULE quorumkv ----------------------------
(***************************************************************************)
(* TLA+ specification of the Raft implementation in quorumkv (raft/*.go and *)
(* server/server.go), written to follow the implementation rather than      *)
(* textbook Raft.                                                          *)
(*                                                                         *)
(* Modeled:                                                                *)
(*  - PreVote: becomePreCandidate, handlePreVote, handlePreVoteResp,        *)
(*    including the rejection while a leader is considered alive.          *)
(*  - Elections: becomeCandidate, handleRequestVote, handleRequestVoteResp, *)
(*    and the leader no-op entry appended by becomeLeader.                 *)
(*  - Replication: handleAppendEntries with the log-matching check,        *)
(*    conflict truncation and the compacted-prefix case;                   *)
(*    handleAppendEntriesResp with fast conflict back-off; commit advance  *)
(*    restricted to the leader's current term (maybeAdvanceCommit).        *)
(*  - Snapshots: local compaction (server.maybeTakeSnapshot records        *)
(*    ConfStateAt), InstallSnapshot and its response.                      *)
(*  - Membership: single-server changes that take effect on append, with   *)
(*    learners, promotion and removal; one uncommitted change at a time;   *)
(*    a change only after the leader committed in its term; removal of     *)
(*    self; restart recomputing membership (recomputeConfState).           *)
(*  - Leadership transfer with TimeoutNow.                                 *)
(*  - Crash/restart from durable state; message loss and reordering.       *)
(*                                                                         *)
(* Abstracted:                                                             *)
(*  - Timers are nondeterministic. The "leader alive" PreVote check is a    *)
(*    nondeterministic choice at the receiver.                             *)
(*  - The server persists each Ready before sending its messages, so a     *)
(*    crash loses only volatile state. Loss of unsynced writes is omitted. *)
(*  - An AppendEntries carries the whole suffix; batching is irrelevant to *)
(*    safety. Messages are delivered at most once; retransmission is an    *)
(*    explicit leader action.                                              *)
(*  - ReadIndex, leases, sessions and the KV state machine are omitted.    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS Server, InitVoters, MaxTerm, MaxLogLen, MaxCrashes, PreVoteEnabled, StaleBootstrap, MaxMsgs, EnableCC, EnableSnap, EnableCrash, EnableTransfer, EnableSend, EnableDrop, NumValues

NoNode == 0
Values == IF NumValues = 1 THEN {"v1"} ELSE {"v1", "v2"}
Sym == Permutations(InitVoters)

VARIABLES
  currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex,
  voters, learners, pendingConfIndex, everMember, removed,
  state, leaderId, preVotes, votes, nextIndex, matchIndex, transferee,
  msgs, crashes, committed, leadersOfTerm

vars == <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex,
          voters, learners, pendingConfIndex, everMember, removed,
          state, leaderId, preVotes, votes, nextIndex, matchIndex, transferee,
          msgs, crashes, committed, leadersOfTerm>>

nodeVars == <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex,
              voters, learners, pendingConfIndex, everMember, removed,
              state, leaderId, preVotes, votes, nextIndex, matchIndex, transferee>>

\* ---------------------------------------------------------------- logs

LastIndex(i) == snapIndex[i] + Len(log[i])

TermAt(i, idx) ==
  IF idx = 0 THEN 0
  ELSE IF idx = snapIndex[i] THEN snapTerm[i]
  ELSE IF idx > snapIndex[i] /\ idx <= LastIndex(i) THEN log[i][idx - snapIndex[i]].term
  ELSE 0

EntryAt(i, idx) == log[i][idx - snapIndex[i]]
LastTerm(i) == TermAt(i, LastIndex(i))

UpToDate(i, lterm, lindex) == lterm > LastTerm(i) \/ (lterm = LastTerm(i) /\ lindex >= LastIndex(i))

Quorum(i) == Cardinality(voters[i]) \div 2 + 1
GrantedCount(i, s) == Cardinality(s \cap voters[i])

Slice(i, a, b) == [k \in 1..(b - a + 1) |-> log[i][a - snapIndex[i] + k - 1]]

\* Replace node i's log from absolute index "at" with entries.
AppendFrom(lg, si, at, ents) ==
  [k \in 1..(at - si - 1 + Len(ents)) |-> IF k <= at - si - 1 THEN lg[k] ELSE ents[k - (at - si - 1)]]

Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
MaxSet(s) == CHOOSE x \in s : \A y \in s : y <= x

\* ---------------------------------------------------------- membership

ApplyCC(c, e) == IF e.kind = "cc" THEN [voters |-> e.cv, learners |-> e.cl] ELSE c

Replay(base, entries) ==
  LET f[k \in 0..Len(entries)] == IF k = 0 THEN base ELSE ApplyCC(f[k - 1], entries[k])
  IN f[Len(entries)]

InitialConf(i) ==
  IF i \in InitVoters
  THEN [voters |-> InitVoters, learners |-> {}]
  ELSE [voters |-> {}, learners |-> {i}]

\* True snapshot-boundary configuration (raft.go: snapshotBaseConf after 9831bfc).
TrueBaseConf(i) ==
  IF snapIndex[i] = 0
  THEN InitialConf(i)
  ELSE [voters |-> snapVoters[i], learners |-> snapLearners[i]]

TrueConfAt(i, idx) ==
  IF idx <= snapIndex[i] THEN TrueBaseConf(i)
  ELSE Replay(TrueBaseConf(i), Slice(i, snapIndex[i] + 1, Min(idx, LastIndex(i))))

TrueRecomputed(i, lg) == Replay(TrueBaseConf(i), lg)

\* snapshotBaseConf. StaleBootstrap models the seed-1097 bug: recomputeConfState
\* used the bootstrap configuration cached at startup instead of reading the
\* snapshot's ConfState from storage after local compaction.
BaseConf(i) ==
  IF StaleBootstrap \/ snapIndex[i] = 0
  THEN InitialConf(i)
  ELSE [voters |-> snapVoters[i], learners |-> snapLearners[i]]

Recomputed(i, lg) == Replay(BaseConf(i), lg)

LastCC(lg, si) ==
  LET s == {si + k : k \in {j \in 1..Len(lg) : lg[j].kind = "cc"}}
  IN IF s = {} THEN 0 ELSE MaxSet(s)

ApplyChange(vs, ls, type, n) ==
  CASE type = "addLearner" -> [voters |-> vs, learners |-> IF n \in vs THEN ls ELSE ls \cup {n}]
    [] type = "promote"    -> [voters |-> vs \cup {n}, learners |-> ls \ {n}]
    [] type = "remove"     -> [voters |-> vs \ {n}, learners |-> ls \ {n}]

\* checkSelfRemovedOnCommit
RemovedAfter(i, vs, ls, ever, pend, cidx) ==
  \/ removed[i]
  \/ /\ i \notin vs \cup ls
     /\ vs \cup ls # {}
     /\ ever
     /\ (pend = 0 \/ cidx >= pend)

\* ------------------------------------------------------------- messages

AppendMsgFrom(i, p, ni, lg, t, c) ==
  IF ni <= snapIndex[i]
  THEN [type |-> "Snap", from |-> i, to |-> p, term |-> t,
        snapIndex |-> snapIndex[i], snapTerm |-> snapTerm[i],
        snapVoters |-> snapVoters[i], snapLearners |-> snapLearners[i]]
  ELSE [type |-> "App", from |-> i, to |-> p, term |-> t,
        prevIndex |-> ni - 1,
        prevTerm |-> IF ni - 1 = 0 THEN 0
                     ELSE IF ni - 1 = snapIndex[i] THEN snapTerm[i]
                     ELSE lg[ni - 1 - snapIndex[i]].term,
        entries |-> [k \in 1..(snapIndex[i] + Len(lg) - ni + 1) |-> lg[ni - snapIndex[i] + k - 1]],
        leaderCommit |-> c]

ReplMsg(i, p) == AppendMsgFrom(i, p, Max(nextIndex[i][p], 1), log[i], currentTerm[i], commitIndex[i])

Broadcast(i, lg, c) ==
  {AppendMsgFrom(i, p, Max(nextIndex[i][p], 1), lg, currentTerm[i], c) : p \in (voters[i] \cup learners[i]) \ {i}}

TimeoutNowMsg(i, p) == [type |-> "TimeoutNow", from |-> i, to |-> p, term |-> currentTerm[i]]

\* ------------------------------------------------------------- initial

Init ==
  /\ currentTerm = [i \in Server |-> 0]
  /\ votedFor = [i \in Server |-> NoNode]
  /\ log = [i \in Server |-> << >>]
  /\ snapIndex = [i \in Server |-> 0]
  /\ snapTerm = [i \in Server |-> 0]
  /\ snapVoters = [i \in Server |-> {}]
  /\ snapLearners = [i \in Server |-> {}]
  /\ commitIndex = [i \in Server |-> 0]
  /\ voters = [i \in Server |-> IF i \in InitVoters THEN InitVoters ELSE {}]
  /\ learners = [i \in Server |-> IF i \in InitVoters THEN {} ELSE {i}]
  /\ pendingConfIndex = [i \in Server |-> 0]
  /\ everMember = [i \in Server |-> i \in InitVoters]
  /\ removed = [i \in Server |-> FALSE]
  /\ state = [i \in Server |-> "follower"]
  /\ leaderId = [i \in Server |-> NoNode]
  /\ preVotes = [i \in Server |-> {}]
  /\ votes = [i \in Server |-> {}]
  /\ nextIndex = [i \in Server |-> [p \in Server |-> 0]]
  /\ matchIndex = [i \in Server |-> [p \in Server |-> 0]]
  /\ transferee = [i \in Server |-> NoNode]
  /\ msgs = {}
  /\ crashes = 0
  /\ committed = [k \in {} |-> [term |-> 0]]
  /\ leadersOfTerm = [t \in 0..(MaxTerm + 1) |-> {}]

RecordCommits(i, lg, si, from, to) ==
  committed' = committed @@ [k \in (from + 1)..to |-> lg[k - si]]

\* --------------------------------------------------- becoming candidate

\* becomeLeader for node i whose term is already t: append the no-op and broadcast.
\* Messages emitted by becomeCandidate / becomeLeader, computed by the caller.
CandMsgs(i, t0) ==
  LET t == t0 + 1 IN
  IF Quorum(i) <= 1
  THEN {AppendMsgFrom(i, p, LastIndex(i) + 1,
          Append(log[i], [term |-> t, kind |-> "noop", value |-> "noop", cv |-> {}, cl |-> {}]),
          t, commitIndex[i]) : p \in (voters[i] \cup learners[i]) \ {i}}
  ELSE {[type |-> "Vote", from |-> i, to |-> p, term |-> t,
         lastIndex |-> LastIndex(i), lastTerm |-> LastTerm(i)] : p \in voters[i] \ {i}}

LeaderWinMsgs(i) ==
  {AppendMsgFrom(i, p, LastIndex(i) + 1,
     Append(log[i], [term |-> currentTerm[i], kind |-> "noop", value |-> "noop", cv |-> {}, cl |-> {}]),
     currentTerm[i], commitIndex[i]) : p \in (voters[i] \cup learners[i]) \ {i}}

LeadNow(i, t, lg) ==
  LET noop == [term |-> t, kind |-> "noop", value |-> "noop", cv |-> {}, cl |-> {}]
      nl == Append(lg, noop)
      li == snapIndex[i] + Len(nl)
      members == (voters[i] \cup learners[i]) \ {i}
  IN /\ state' = [state EXCEPT ![i] = "leader"]
     /\ leaderId' = [leaderId EXCEPT ![i] = i]
     /\ log' = [log EXCEPT ![i] = nl]
     /\ nextIndex' = [nextIndex EXCEPT ![i] = [p \in Server |-> IF p \in members THEN li ELSE 0]]
     /\ matchIndex' = [matchIndex EXCEPT ![i] = [p \in Server |-> IF p = i /\ i \in voters[i] THEN li ELSE 0]]
     /\ TRUE
     /\ leadersOfTerm' = [leadersOfTerm EXCEPT ![t] = leadersOfTerm[t] \cup {i}]

\* becomeCandidate from term t0.
BecomeCandidate(i, t0) ==
  /\ i \in voters[i]
  /\ ~removed[i]
  /\ t0 < MaxTerm
  /\ LET t == t0 + 1 IN
     /\ currentTerm' = [currentTerm EXCEPT ![i] = t]
     /\ votedFor' = [votedFor EXCEPT ![i] = i]
     /\ votes' = [votes EXCEPT ![i] = {i}]
     /\ preVotes' = [preVotes EXCEPT ![i] = {}]
     /\ transferee' = [transferee EXCEPT ![i] = NoNode]
     /\ IF Quorum(i) <= 1
        THEN LeadNow(i, t, log[i])
        ELSE /\ state' = [state EXCEPT ![i] = "candidate"]
             /\ leaderId' = [leaderId EXCEPT ![i] = NoNode]
             /\ TRUE
             /\ UNCHANGED <<log, nextIndex, matchIndex, leadersOfTerm>>

BecomePreCandidate(i) ==
  /\ i \in voters[i]
  /\ ~removed[i]
  /\ currentTerm[i] < MaxTerm
  /\ state' = [state EXCEPT ![i] = "precandidate"]
  /\ leaderId' = [leaderId EXCEPT ![i] = NoNode]
  /\ preVotes' = [preVotes EXCEPT ![i] = {i}]
  /\ msgs' = msgs \cup {[type |-> "PreVote", from |-> i, to |-> p, term |-> currentTerm[i] + 1,
                         lastIndex |-> LastIndex(i), lastTerm |-> LastTerm(i)] : p \in voters[i] \ {i}}
  /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex,
                 voters, learners, pendingConfIndex, everMember, removed, votes, nextIndex, matchIndex,
                 transferee, crashes, committed, leadersOfTerm>>

Timeout(i) ==
  /\ state[i] \in {"follower", "precandidate", "candidate"}
  /\ i \in voters[i]
  /\ ~removed[i]
  /\ IF PreVoteEnabled /\ Quorum(i) > 1
     THEN BecomePreCandidate(i)
     ELSE /\ BecomeCandidate(i, currentTerm[i])
          /\ msgs' = msgs \cup CandMsgs(i, currentTerm[i])
          /\ UNCHANGED <<snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                         pendingConfIndex, everMember, removed, crashes, committed>>

\* ------------------------------------------------------------- PreVote

HandlePreVote(i, m) ==
  /\ ~removed[i]
  /\ \/ /\ (m.from \notin voters[i] \/ i \notin voters[i])
        /\ msgs' = msgs \ {m}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ m.from \in voters[i] /\ i \in voters[i]
        /\ \E recent \in BOOLEAN :
             LET rejectAlive == state[i] = "leader" \/ (leaderId[i] # NoNode /\ recent)
                 grant == ~rejectAlive
                          /\ ~(m.term < currentTerm[i])
                          /\ ~(m.term = currentTerm[i] /\ votedFor[i] # NoNode /\ votedFor[i] # m.from)
                          /\ UpToDate(i, m.lastTerm, m.lastIndex)
             IN msgs' = (msgs \ {m}) \cup {[type |-> "PreVoteResp", from |-> i, to |-> m.from,
                                            term |-> IF grant THEN m.term ELSE currentTerm[i], granted |-> grant]}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
  /\ UNCHANGED <<crashes, committed, leadersOfTerm>>

HandlePreVoteResp(i, m) ==
  /\ \/ /\ (removed[i] \/ state[i] # "precandidate" \/ m.from \notin voters[i])
        /\ msgs' = msgs \ {m}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ ~removed[i] /\ state[i] = "precandidate" /\ m.from \in voters[i]
        /\ \/ /\ m.term > currentTerm[i] /\ ~m.granted
              /\ state' = [state EXCEPT ![i] = "follower"]
              /\ currentTerm' = [currentTerm EXCEPT ![i] = m.term]
              /\ votedFor' = [votedFor EXCEPT ![i] = NoNode]
              /\ leaderId' = [leaderId EXCEPT ![i] = NoNode]
              /\ msgs' = msgs \ {m}
              /\ UNCHANGED <<log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                             pendingConfIndex, everMember, removed, preVotes, votes, nextIndex, matchIndex, transferee>>
           \/ /\ ~(m.term > currentTerm[i] /\ ~m.granted)
              /\ m.granted /\ m.term = currentTerm[i] + 1
              /\ LET pv == preVotes[i] \cup {m.from} IN
                 \/ /\ GrantedCount(i, pv) >= Quorum(i)
                    /\ msgs' = (msgs \ {m}) \cup CandMsgs(i, currentTerm[i])
                    /\ BecomeCandidate(i, currentTerm[i])
                    /\ UNCHANGED <<snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                                   pendingConfIndex, everMember, removed>>
                 \/ /\ GrantedCount(i, pv) < Quorum(i)
                    /\ preVotes' = [preVotes EXCEPT ![i] = pv]
                    /\ msgs' = msgs \ {m}
                    /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex,
                                   voters, learners, pendingConfIndex, everMember, removed, state, leaderId, votes,
                                   nextIndex, matchIndex, transferee>>
           \/ /\ ~(m.term > currentTerm[i] /\ ~m.granted)
              /\ ~(m.granted /\ m.term = currentTerm[i] + 1)
              /\ msgs' = msgs \ {m}
              /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
  /\ UNCHANGED <<crashes, committed, leadersOfTerm>>

\* --------------------------------------------------------- RequestVote

HandleVote(i, m) ==
  /\ \/ /\ (removed[i] \/ m.from \notin voters[i] \/ i \notin voters[i])
        /\ msgs' = msgs \ {m}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ ~removed[i] /\ m.from \in voters[i] /\ i \in voters[i]
        /\ LET stepped == m.term > currentTerm[i]
               t == IF stepped THEN m.term ELSE currentTerm[i]
               v == IF stepped THEN NoNode ELSE votedFor[i]
               grant == m.term >= t /\ (v = NoNode \/ v = m.from) /\ UpToDate(i, m.lastTerm, m.lastIndex)
           IN /\ currentTerm' = [currentTerm EXCEPT ![i] = t]
              /\ votedFor' = [votedFor EXCEPT ![i] = IF grant THEN m.from ELSE v]
              /\ state' = [state EXCEPT ![i] = IF stepped THEN "follower" ELSE state[i]]
              /\ leaderId' = [leaderId EXCEPT ![i] = IF stepped THEN NoNode ELSE leaderId[i]]
              /\ transferee' = [transferee EXCEPT ![i] = IF stepped THEN NoNode ELSE transferee[i]]
              /\ votes' = [votes EXCEPT ![i] = IF stepped THEN {} ELSE votes[i]]
              /\ preVotes' = [preVotes EXCEPT ![i] = IF stepped THEN {} ELSE preVotes[i]]
              /\ msgs' = (msgs \ {m}) \cup {[type |-> "VoteResp", from |-> i, to |-> m.from, term |-> t, granted |-> grant]}
              /\ UNCHANGED <<log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                             pendingConfIndex, everMember, removed, nextIndex, matchIndex>>
  /\ UNCHANGED <<crashes, committed, leadersOfTerm>>

StepDownHigher(i, t) ==
  /\ state' = [state EXCEPT ![i] = "follower"]
  /\ currentTerm' = [currentTerm EXCEPT ![i] = t]
  /\ votedFor' = [votedFor EXCEPT ![i] = NoNode]
  /\ leaderId' = [leaderId EXCEPT ![i] = NoNode]
  /\ transferee' = [transferee EXCEPT ![i] = NoNode]
  /\ votes' = [votes EXCEPT ![i] = {}]
  /\ preVotes' = [preVotes EXCEPT ![i] = {}]
  /\ UNCHANGED <<log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                 pendingConfIndex, everMember, removed, nextIndex, matchIndex, leadersOfTerm>>

HandleVoteResp(i, m) ==
  /\ \/ /\ (removed[i] \/ m.from \notin voters[i])
        /\ msgs' = msgs \ {m}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ ~removed[i] /\ m.from \in voters[i] /\ m.term > currentTerm[i]
        /\ msgs' = msgs \ {m}
        /\ StepDownHigher(i, m.term)
     \/ /\ ~removed[i] /\ m.from \in voters[i] /\ m.term <= currentTerm[i]
        /\ (state[i] # "candidate" \/ m.term # currentTerm[i] \/ ~m.granted)
        /\ msgs' = msgs \ {m}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ ~removed[i] /\ m.from \in voters[i] /\ m.term <= currentTerm[i]
        /\ state[i] = "candidate" /\ m.term = currentTerm[i] /\ m.granted
        /\ LET vs == votes[i] \cup {m.from} IN
           \/ /\ GrantedCount(i, vs) >= Quorum(i)
              /\ msgs = msgs
              /\ LeadNow(i, currentTerm[i], log[i])
              /\ msgs' = (msgs \ {m}) \cup LeaderWinMsgs(i)
              /\ votes' = [votes EXCEPT ![i] = {}]
              /\ preVotes' = [preVotes EXCEPT ![i] = {}]
              /\ transferee' = [transferee EXCEPT ![i] = NoNode]
              /\ UNCHANGED <<currentTerm, votedFor, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex,
                             voters, learners, pendingConfIndex, everMember, removed>>
           \/ /\ GrantedCount(i, vs) < Quorum(i)
              /\ votes' = [votes EXCEPT ![i] = vs]
              /\ msgs' = msgs \ {m}
              /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex,
                             voters, learners, pendingConfIndex, everMember, removed, state, leaderId, preVotes,
                             nextIndex, matchIndex, transferee, leadersOfTerm>>
  /\ UNCHANGED <<crashes, committed>>

\* --------------------------------------------------------- proposals

Propose(i, v) ==
  /\ state[i] = "leader"
  /\ transferee[i] = NoNode
  /\ LastIndex(i) < MaxLogLen
  /\ LET idx == LastIndex(i) + 1
         nl == Append(log[i], [term |-> currentTerm[i], kind |-> "cmd", value |-> v, cv |-> {}, cl |-> {}])
     IN /\ log' = [log EXCEPT ![i] = nl]
        /\ matchIndex' = [matchIndex EXCEPT ![i][i] = IF i \in voters[i] THEN idx ELSE matchIndex[i][i]]
        /\ msgs' = msgs \cup {AppendMsgFrom(i, p, Max(nextIndex[i][p], 1), nl, currentTerm[i], commitIndex[i])
                              : p \in (voters[i] \cup learners[i]) \ {i}}
  /\ UNCHANGED <<currentTerm, votedFor, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                 pendingConfIndex, everMember, removed, state, leaderId, preVotes, votes, nextIndex, transferee,
                 crashes, committed, leadersOfTerm>>

CommittedInCurrentTerm(i) == TermAt(i, commitIndex[i]) = currentTerm[i]

ProposeConfChange(i, type, n) ==
  /\ state[i] = "leader"
  /\ transferee[i] = NoNode
  /\ CommittedInCurrentTerm(i)
  /\ pendingConfIndex[i] <= commitIndex[i]
  /\ LastIndex(i) < MaxLogLen
  /\ \/ type = "addLearner" /\ n \notin voters[i] /\ n \notin learners[i]
     \/ type = "promote" /\ n \notin voters[i]
     \/ type = "remove" /\ n \in voters[i] \cup learners[i] /\ ~(n \in voters[i] /\ Cardinality(voters[i]) <= 1)
  /\ LET c == ApplyChange(voters[i], learners[i], type, n)
         idx == LastIndex(i) + 1
         nl == Append(log[i], [term |-> currentTerm[i], kind |-> "cc", value |-> type, cv |-> c.voters, cl |-> c.learners])
         before == voters[i] \cup learners[i]
     IN /\ log' = [log EXCEPT ![i] = nl]
        /\ voters' = [voters EXCEPT ![i] = c.voters]
        /\ learners' = [learners EXCEPT ![i] = c.learners]
        /\ pendingConfIndex' = [pendingConfIndex EXCEPT ![i] = idx]
        /\ everMember' = [everMember EXCEPT ![i] = everMember[i] \/ (i \in c.voters \cup c.learners /\ c.voters # {})]
        /\ matchIndex' = [matchIndex EXCEPT ![i][i] = IF i \in c.voters THEN idx ELSE matchIndex[i][i]]
        /\ nextIndex' = [nextIndex EXCEPT ![i] = [p \in Server |->
                             IF p = i THEN nextIndex[i][p]
                             ELSE IF p \in c.voters \cup c.learners
                                  THEN (IF p \in before THEN nextIndex[i][p] ELSE idx + 1)
                                  ELSE 0]]
        /\ msgs' = msgs \cup {AppendMsgFrom(i, p, Max(IF p \in before THEN nextIndex[i][p] ELSE idx + 1, 1), nl, currentTerm[i], commitIndex[i])
                              : p \in (c.voters \cup c.learners) \ {i}}
  /\ UNCHANGED <<currentTerm, votedFor, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, removed,
                 state, leaderId, preVotes, votes, transferee, crashes, committed, leadersOfTerm>>

\* maybeAdvanceCommit
AdvanceCommit(i) ==
  /\ state[i] = "leader"
  /\ voters[i] # {}
  /\ LET mt(n) == IF n = i THEN LastIndex(i) ELSE matchIndex[i][n]
         cands == {mt(n) : n \in voters[i]}
         good == {N \in cands : Cardinality({n \in voters[i] : mt(n) >= N}) >= Quorum(i)}
     IN /\ good # {}
        /\ LET N == MaxSet(good) IN
           /\ N > commitIndex[i]
           /\ TermAt(i, N) = currentTerm[i]
           /\ commitIndex' = [commitIndex EXCEPT ![i] = N]
           /\ RecordCommits(i, log[i], snapIndex[i], commitIndex[i], N)
           /\ LET rem == RemovedAfter(i, voters[i], learners[i], everMember[i], pendingConfIndex[i], N) IN
              /\ removed' = [removed EXCEPT ![i] = rem]
              /\ state' = [state EXCEPT ![i] = IF rem THEN "follower" ELSE "leader"]
              /\ leaderId' = [leaderId EXCEPT ![i] = IF rem THEN NoNode ELSE leaderId[i]]
           /\ msgs' = msgs \cup {AppendMsgFrom(i, p, Max(nextIndex[i][p], 1), log[i], currentTerm[i], N)
                                 : p \in (voters[i] \cup learners[i]) \ {i}}
  /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, voters, learners,
                 pendingConfIndex, everMember, preVotes, votes, nextIndex, matchIndex, transferee, crashes, leadersOfTerm>>

SendAppend(i, p) ==
  /\ state[i] = "leader"
  /\ p \in (voters[i] \cup learners[i]) \ {i}
  /\ msgs' = msgs \cup {ReplMsg(i, p)}
  /\ UNCHANGED <<nodeVars, crashes, committed, leadersOfTerm>>

\* ------------------------------------------------------ AppendEntries

WithIndexes(ents, start) == [k \in 1..Len(ents) |-> [index |-> start + k - 1, term |-> ents[k].term,
                                                    kind |-> ents[k].kind, value |-> ents[k].value,
                                                    cv |-> ents[k].cv, cl |-> ents[k].cl]]

FirstConflict(i, ents) ==
  LET bad == {k \in 1..Len(ents) : TermAt(i, ents[k].index) # ents[k].term}
  IN IF bad = {} THEN 0 ELSE (CHOOSE x \in {ents[k].index : k \in bad} : \A y \in {ents[k].index : k \in bad} : x <= y)

FirstIndexOfTerm(i, startIdx, t) ==
  LET cand == {idx \in (snapIndex[i] + 1)..startIdx : \A j \in idx..startIdx : TermAt(i, j) = t}
  IN IF cand = {} THEN startIdx ELSE CHOOSE x \in cand : \A y \in cand : x <= y

LastIndexOfTerm(i, t) ==
  LET s == {idx \in (snapIndex[i] + 1)..LastIndex(i) : TermAt(i, idx) = t}
  IN IF s = {} THEN 0 ELSE MaxSet(s)

AppResp(i, m, t, ok, mi, ci, ct) ==
  [type |-> "AppResp", from |-> i, to |-> m.from, term |-> t, success |-> ok,
   matchIndex |-> mi, conflictIndex |-> ci, conflictTerm |-> ct]

\* Apply entries ents (with absolute indexes) whose conflict index is ci.
ApplyEntries(i, m, t, ents, ci, lastNew, cap) ==
  LET doAppend == ci # 0
      off == IF doAppend THEN (IF Len(ents) > 0 THEN ci - ents[1].index ELSE 0) ELSE 0
      tail == IF doAppend THEN [k \in 1..(Len(ents) - off) |-> ents[k + off]] ELSE << >>
      truncated == doAppend /\ ci <= LastIndex(i)
      nl == IF doAppend THEN AppendFrom(log[i], snapIndex[i], ci, tail) ELSE log[i]
      appendedCC == doAppend /\ \E k \in 1..Len(tail) : tail[k].kind = "cc"
      conf == IF truncated THEN Recomputed(i, nl)
              ELSE IF doAppend THEN Replay([voters |-> voters[i], learners |-> learners[i]], tail)
              ELSE [voters |-> voters[i], learners |-> learners[i]]
      pend == IF truncated THEN LastCC(nl, snapIndex[i])
              ELSE IF appendedCC THEN Max(pendingConfIndex[i], LastCC(nl, snapIndex[i]))
              ELSE pendingConfIndex[i]
      c == IF m.leaderCommit > commitIndex[i] THEN cap ELSE commitIndex[i]
      ever == everMember[i] \/ (i \in conf.voters \cup conf.learners /\ conf.voters # {})
  IN /\ log' = [log EXCEPT ![i] = nl]
     /\ voters' = [voters EXCEPT ![i] = conf.voters]
     /\ learners' = [learners EXCEPT ![i] = conf.learners]
     /\ pendingConfIndex' = [pendingConfIndex EXCEPT ![i] = pend]
     /\ everMember' = [everMember EXCEPT ![i] = ever]
     /\ commitIndex' = [commitIndex EXCEPT ![i] = c]
     /\ RecordCommits(i, nl, snapIndex[i], commitIndex[i], c)
     /\ removed' = [removed EXCEPT ![i] = RemovedAfter(i, conf.voters, conf.learners, ever, pend, c)]
     /\ msgs' = (msgs \ {m}) \cup {AppResp(i, m, t, TRUE, lastNew, 0, 0)}

HandleAppend(i, m) ==
  /\ ~removed[i]
  /\ \/ /\ m.term < currentTerm[i]
        /\ msgs' = (msgs \ {m}) \cup {AppResp(i, m, currentTerm[i], FALSE, 0, 0, 0)}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ m.term >= currentTerm[i]
        /\ LET stepDown == m.term > currentTerm[i] \/ state[i] # "follower" \/ leaderId[i] # m.from
               t == m.term
               ents == WithIndexes(m.entries, m.prevIndex + 1)
               lastNew == m.prevIndex + Len(m.entries)
               si == snapIndex[i]
           IN /\ currentTerm' = [currentTerm EXCEPT ![i] = t]
              /\ votedFor' = [votedFor EXCEPT ![i] = IF t > currentTerm[i] THEN NoNode ELSE votedFor[i]]
              /\ state' = [state EXCEPT ![i] = "follower"]
              /\ leaderId' = [leaderId EXCEPT ![i] = m.from]
              /\ transferee' = [transferee EXCEPT ![i] = IF stepDown THEN NoNode ELSE transferee[i]]
              /\ votes' = [votes EXCEPT ![i] = IF stepDown THEN {} ELSE votes[i]]
              /\ preVotes' = [preVotes EXCEPT ![i] = IF stepDown THEN {} ELSE preVotes[i]]
              /\ \/ /\ m.prevIndex < si
                    /\ lastNew <= si
                    /\ LET c == IF m.leaderCommit > commitIndex[i] THEN Min(m.leaderCommit, LastIndex(i)) ELSE commitIndex[i] IN
                       /\ commitIndex' = [commitIndex EXCEPT ![i] = c]
                       /\ RecordCommits(i, log[i], si, commitIndex[i], c)
                       /\ removed' = [removed EXCEPT ![i] = RemovedAfter(i, voters[i], learners[i], everMember[i], pendingConfIndex[i], c)]
                    /\ msgs' = (msgs \ {m}) \cup {AppResp(i, m, t, TRUE, si, 0, 0)}
                    /\ UNCHANGED <<log, voters, learners, pendingConfIndex, everMember>>
                 \/ /\ m.prevIndex < si
                    /\ lastNew > si
                    /\ LET trimmed == [k \in 1..(lastNew - si) |-> ents[k + (si - m.prevIndex)]]
                       IN ApplyEntries(i, m, t, trimmed, FirstConflict(i, trimmed), lastNew, Min(m.leaderCommit, lastNew))
                 \/ /\ m.prevIndex >= si
                    /\ ~(m.prevIndex <= LastIndex(i) /\ TermAt(i, m.prevIndex) = m.prevTerm)
                    /\ LET short == m.prevIndex > LastIndex(i) IN
                       msgs' = (msgs \ {m}) \cup {AppResp(i, m, t, FALSE, 0,
                                   IF short THEN LastIndex(i) + 1 ELSE FirstIndexOfTerm(i, m.prevIndex, TermAt(i, m.prevIndex)),
                                   IF short THEN 0 ELSE TermAt(i, m.prevIndex))}
                    /\ UNCHANGED <<log, commitIndex, voters, learners, pendingConfIndex, everMember, removed, committed>>
                 \/ /\ m.prevIndex >= si
                    /\ m.prevIndex <= LastIndex(i) /\ TermAt(i, m.prevIndex) = m.prevTerm
                    /\ ApplyEntries(i, m, t, ents, IF Len(ents) = 0 THEN 0 ELSE FirstConflict(i, ents), lastNew, Min(m.leaderCommit, lastNew))
  /\ UNCHANGED <<snapIndex, snapTerm, snapVoters, snapLearners, nextIndex, matchIndex, crashes, leadersOfTerm>>

HandleAppendResp(i, m) ==
  /\ \/ /\ (removed[i] \/ (m.term <= currentTerm[i] /\ (state[i] # "leader" \/ m.term # currentTerm[i] \/ m.from \notin voters[i] \cup learners[i])))
        /\ msgs' = msgs \ {m}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ ~removed[i] /\ m.term > currentTerm[i]
        /\ msgs' = msgs \ {m}
        /\ StepDownHigher(i, m.term)
     \/ /\ ~removed[i] /\ m.term = currentTerm[i] /\ state[i] = "leader" /\ m.from \in voters[i] \cup learners[i]
        /\ m.success
        /\ LET adv == m.matchIndex > matchIndex[i][m.from]
               mi == IF adv THEN m.matchIndex ELSE matchIndex[i][m.from]
               ni == IF adv THEN m.matchIndex + 1 ELSE nextIndex[i][m.from]
           IN /\ matchIndex' = [matchIndex EXCEPT ![i][m.from] = mi]
              /\ nextIndex' = [nextIndex EXCEPT ![i][m.from] = ni]
              /\ msgs' = (msgs \ {m})
                   \cup (IF ni <= LastIndex(i) THEN {AppendMsgFrom(i, m.from, ni, log[i], currentTerm[i], commitIndex[i])} ELSE {})
                   \cup (IF transferee[i] = m.from /\ mi = LastIndex(i) THEN {TimeoutNowMsg(i, m.from)} ELSE {})
              /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                             pendingConfIndex, everMember, removed, state, leaderId, preVotes, votes, transferee>>
     \/ /\ ~removed[i] /\ m.term = currentTerm[i] /\ state[i] = "leader" /\ m.from \in voters[i] \cup learners[i]
        /\ ~m.success
        /\ LET ni0 == IF m.conflictTerm # 0
                      THEN IF LastIndexOfTerm(i, m.conflictTerm) > 0 THEN LastIndexOfTerm(i, m.conflictTerm) + 1
                           ELSE IF m.conflictIndex > 0 THEN m.conflictIndex ELSE 1
                      ELSE IF m.conflictIndex > 0 THEN m.conflictIndex
                      ELSE IF nextIndex[i][m.from] > 1 THEN nextIndex[i][m.from] - 1 ELSE nextIndex[i][m.from]
               ni == Max(ni0, matchIndex[i][m.from] + 1)
           IN /\ nextIndex' = [nextIndex EXCEPT ![i][m.from] = ni]
              /\ msgs' = (msgs \ {m}) \cup {AppendMsgFrom(i, m.from, ni, log[i], currentTerm[i], commitIndex[i])}
              /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                             pendingConfIndex, everMember, removed, state, leaderId, preVotes, votes, matchIndex, transferee>>
  /\ UNCHANGED <<crashes, committed, leadersOfTerm>>

\* ---------------------------------------------------------- snapshots

Compact(i, idx) ==
  /\ ~removed[i]
  /\ idx > snapIndex[i]
  /\ idx <= commitIndex[i]
  /\ LET c == TrueConfAt(i, idx) IN
     /\ snapTerm' = [snapTerm EXCEPT ![i] = TermAt(i, idx)]
     /\ snapVoters' = [snapVoters EXCEPT ![i] = c.voters]
     /\ snapLearners' = [snapLearners EXCEPT ![i] = c.learners]
     /\ log' = [log EXCEPT ![i] = Slice(i, idx + 1, LastIndex(i))]
     /\ snapIndex' = [snapIndex EXCEPT ![i] = idx]
  /\ UNCHANGED <<currentTerm, votedFor, commitIndex, voters, learners, pendingConfIndex, everMember, removed,
                 state, leaderId, preVotes, votes, nextIndex, matchIndex, transferee, msgs, crashes, committed, leadersOfTerm>>

SnapResp(i, m, t, mi) == [type |-> "SnapResp", from |-> i, to |-> m.from, term |-> t, success |-> TRUE, matchIndex |-> mi]

HandleSnap(i, m) ==
  /\ ~removed[i]
  /\ \/ /\ m.term < currentTerm[i]
        /\ msgs' = (msgs \ {m}) \cup {SnapResp(i, m, currentTerm[i], commitIndex[i])}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ m.term >= currentTerm[i]
        /\ LET stepDown == m.term > currentTerm[i] \/ state[i] # "follower" \/ leaderId[i] # m.from IN
           /\ currentTerm' = [currentTerm EXCEPT ![i] = m.term]
           /\ votedFor' = [votedFor EXCEPT ![i] = IF m.term > currentTerm[i] THEN NoNode ELSE votedFor[i]]
           /\ state' = [state EXCEPT ![i] = "follower"]
           /\ leaderId' = [leaderId EXCEPT ![i] = m.from]
           /\ transferee' = [transferee EXCEPT ![i] = IF stepDown THEN NoNode ELSE transferee[i]]
           /\ votes' = [votes EXCEPT ![i] = IF stepDown THEN {} ELSE votes[i]]
           /\ preVotes' = [preVotes EXCEPT ![i] = IF stepDown THEN {} ELSE preVotes[i]]
           /\ \/ /\ m.snapIndex <= commitIndex[i]
                 /\ msgs' = (msgs \ {m}) \cup {SnapResp(i, m, m.term, commitIndex[i])}
                 /\ UNCHANGED <<log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                                pendingConfIndex, everMember, removed, committed>>
              \/ /\ m.snapIndex > commitIndex[i]
                 /\ m.snapIndex <= LastIndex(i) /\ TermAt(i, m.snapIndex) = m.snapTerm
                 /\ commitIndex' = [commitIndex EXCEPT ![i] = m.snapIndex]
                 /\ RecordCommits(i, log[i], snapIndex[i], commitIndex[i], m.snapIndex)
                 /\ removed' = [removed EXCEPT ![i] = RemovedAfter(i, voters[i], learners[i], everMember[i], pendingConfIndex[i], m.snapIndex)]
                 /\ msgs' = (msgs \ {m}) \cup {SnapResp(i, m, m.term, m.snapIndex)}
                 /\ UNCHANGED <<log, snapIndex, snapTerm, snapVoters, snapLearners, voters, learners, pendingConfIndex, everMember>>
              \/ /\ m.snapIndex > commitIndex[i]
                 /\ ~(m.snapIndex <= LastIndex(i) /\ TermAt(i, m.snapIndex) = m.snapTerm)
                 /\ LET hasConf == m.snapVoters # {} \/ m.snapLearners # {}
                        base == IF ~hasConf THEN [voters |-> voters[i], learners |-> learners[i]]
                                ELSE [voters |-> m.snapVoters, learners |-> m.snapLearners]
                        ever == everMember[i] \/ (i \in base.voters \cup base.learners /\ base.voters # {})
                        pend == IF hasConf THEN 0 ELSE pendingConfIndex[i]
                    IN /\ snapIndex' = [snapIndex EXCEPT ![i] = m.snapIndex]
                       /\ snapTerm' = [snapTerm EXCEPT ![i] = m.snapTerm]
                       /\ snapVoters' = [snapVoters EXCEPT ![i] = m.snapVoters]
                       /\ snapLearners' = [snapLearners EXCEPT ![i] = m.snapLearners]
                       /\ log' = [log EXCEPT ![i] = << >>]
                       /\ commitIndex' = [commitIndex EXCEPT ![i] = m.snapIndex]
                       /\ committed' = committed
                       /\ voters' = [voters EXCEPT ![i] = base.voters]
                       /\ learners' = [learners EXCEPT ![i] = base.learners]
                       /\ pendingConfIndex' = [pendingConfIndex EXCEPT ![i] = pend]
                       /\ everMember' = [everMember EXCEPT ![i] = ever]
                       /\ removed' = [removed EXCEPT ![i] = RemovedAfter(i, base.voters, base.learners, ever, pend, m.snapIndex)]
                       /\ msgs' = (msgs \ {m}) \cup {SnapResp(i, m, m.term, m.snapIndex)}
  /\ UNCHANGED <<nextIndex, matchIndex, crashes, leadersOfTerm>>

HandleSnapResp(i, m) ==
  /\ \/ /\ (removed[i] \/ (m.term <= currentTerm[i] /\ (state[i] # "leader" \/ m.term # currentTerm[i] \/ m.from \notin voters[i] \cup learners[i])))
        /\ msgs' = msgs \ {m}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ ~removed[i] /\ m.term > currentTerm[i]
        /\ msgs' = msgs \ {m}
        /\ StepDownHigher(i, m.term)
     \/ /\ ~removed[i] /\ m.term = currentTerm[i] /\ state[i] = "leader" /\ m.from \in voters[i] \cup learners[i]
        /\ LET adv == m.matchIndex > matchIndex[i][m.from]
               mi == IF adv THEN m.matchIndex ELSE matchIndex[i][m.from]
               ni == IF adv THEN mi + 1 ELSE nextIndex[i][m.from]
           IN /\ matchIndex' = [matchIndex EXCEPT ![i][m.from] = mi]
              /\ nextIndex' = [nextIndex EXCEPT ![i][m.from] = ni]
              /\ msgs' = (msgs \ {m})
                   \cup (IF ni <= LastIndex(i) THEN {AppendMsgFrom(i, m.from, ni, log[i], currentTerm[i], commitIndex[i])} ELSE {})
                   \cup (IF adv /\ transferee[i] = m.from /\ mi = LastIndex(i) THEN {TimeoutNowMsg(i, m.from)} ELSE {})
              /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                             pendingConfIndex, everMember, removed, state, leaderId, preVotes, votes, transferee>>
  /\ UNCHANGED <<crashes, committed, leadersOfTerm>>

\* --------------------------------------------------- leadership transfer

TransferLeader(i, target) ==
  /\ state[i] = "leader"
  /\ target # i
  /\ target \in voters[i]
  /\ transferee' = [transferee EXCEPT ![i] = target]
  /\ msgs' = msgs \cup {IF matchIndex[i][target] = LastIndex(i) THEN TimeoutNowMsg(i, target) ELSE ReplMsg(i, target)}
  /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                 pendingConfIndex, everMember, removed, state, leaderId, preVotes, votes, nextIndex, matchIndex,
                 crashes, committed, leadersOfTerm>>

AbortTransfer(i) ==
  /\ transferee[i] # NoNode
  /\ transferee' = [transferee EXCEPT ![i] = NoNode]
  /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                 pendingConfIndex, everMember, removed, state, leaderId, preVotes, votes, nextIndex, matchIndex, msgs,
                 crashes, committed, leadersOfTerm>>

HandleTimeoutNow(i, m) ==
  /\ LET t0 == Max(m.term, currentTerm[i]) IN
     \/ /\ (removed[i] \/ i \notin voters[i] \/ m.term < currentTerm[i] \/ t0 >= MaxTerm)
        /\ msgs' = msgs \ {m}
        /\ UNCHANGED <<nodeVars, committed, leadersOfTerm>>
     \/ /\ ~removed[i] /\ i \in voters[i] /\ m.term >= currentTerm[i] /\ t0 < MaxTerm
        /\ BecomeCandidate(i, t0)
        /\ msgs' = (msgs \ {m}) \cup CandMsgs(i, t0)
        /\ UNCHANGED <<snapIndex, snapTerm, snapVoters, snapLearners, commitIndex, voters, learners,
                       pendingConfIndex, everMember, removed>>
  /\ UNCHANGED <<crashes, committed>>

\* ------------------------------------------------------ crash/restart

Restart(i) ==
  /\ crashes < MaxCrashes
  /\ crashes' = crashes + 1
  /\ LET c == Recomputed(i, log[i]) IN
     /\ voters' = [voters EXCEPT ![i] = c.voters]
     /\ learners' = [learners EXCEPT ![i] = c.learners]
     /\ pendingConfIndex' = [pendingConfIndex EXCEPT ![i] = LastCC(log[i], snapIndex[i])]
  /\ state' = [state EXCEPT ![i] = "follower"]
  /\ leaderId' = [leaderId EXCEPT ![i] = NoNode]
  /\ preVotes' = [preVotes EXCEPT ![i] = {}]
  /\ votes' = [votes EXCEPT ![i] = {}]
  /\ transferee' = [transferee EXCEPT ![i] = NoNode]
  /\ nextIndex' = [nextIndex EXCEPT ![i] = [p \in Server |-> 0]]
  /\ matchIndex' = [matchIndex EXCEPT ![i] = [p \in Server |-> 0]]
  /\ UNCHANGED <<currentTerm, votedFor, log, snapIndex, snapTerm, snapVoters, snapLearners, commitIndex,
                 everMember, removed, msgs, committed, leadersOfTerm>>

Drop(m) == msgs' = msgs \ {m} /\ UNCHANGED <<nodeVars, crashes, committed, leadersOfTerm>>

Receive(m) ==
  LET i == m.to IN
  CASE m.type = "PreVote"     -> HandlePreVote(i, m)
    [] m.type = "PreVoteResp" -> HandlePreVoteResp(i, m)
    [] m.type = "Vote"        -> HandleVote(i, m)
    [] m.type = "VoteResp"    -> HandleVoteResp(i, m)
    [] m.type = "App"         -> HandleAppend(i, m)
    [] m.type = "AppResp"     -> HandleAppendResp(i, m)
    [] m.type = "Snap"        -> HandleSnap(i, m)
    [] m.type = "SnapResp"    -> HandleSnapResp(i, m)
    [] m.type = "TimeoutNow"  -> HandleTimeoutNow(i, m)

Next ==
  \/ \E i \in Server : Timeout(i)
  \/ EnableCrash /\ \E i \in Server : Restart(i)
  \/ \E i \in Server : AdvanceCommit(i)
  \/ EnableSend /\ \E i \in Server : \E p \in Server : SendAppend(i, p)
  \/ \E i \in Server : \E v \in Values : Propose(i, v)
  \/ EnableCC /\ \E i \in Server : \E n \in Server : \E ty \in {"addLearner", "promote", "remove"} : ProposeConfChange(i, ty, n)
  \/ EnableTransfer /\ \E i \in Server : \E n \in Server : TransferLeader(i, n)
  \/ EnableTransfer /\ \E i \in Server : AbortTransfer(i)
  \/ EnableSnap /\ \E i \in Server : \E idx \in 1..MaxLogLen : Compact(i, idx)
  \/ \E m \in msgs : Receive(m)
  \/ EnableDrop /\ \E m \in msgs : Drop(m)

Spec == Init /\ [][Next]_vars

StateConstraint ==
  /\ Cardinality(msgs) <= MaxMsgs
  /\ \A i \in Server : currentTerm[i] <= MaxTerm
  /\ \A i \in Server : LastIndex(i) <= MaxLogLen

\* ---------------------------------------------------------- invariants

ElectionSafety == \A t \in DOMAIN leadersOfTerm : Cardinality(leadersOfTerm[t]) <= 1

SameEntry(a, b) == a.term = b.term /\ a.kind = b.kind /\ a.value = b.value

LogMatching ==
  \A i, j \in Server :
    \A idx \in (Max(snapIndex[i], snapIndex[j]) + 1)..Min(LastIndex(i), LastIndex(j)) :
      TermAt(i, idx) = TermAt(j, idx) =>
        \A k \in (Max(snapIndex[i], snapIndex[j]) + 1)..idx : SameEntry(EntryAt(i, k), EntryAt(j, k))

\* A leader of term t has every entry committed in a term < t.
LeaderCompleteness ==
  \A i \in Server : state[i] = "leader" =>
    \A k \in DOMAIN committed :
      committed[k].term < currentTerm[i] =>
        \/ k <= snapIndex[i]
        \/ (k <= LastIndex(i) /\ SameEntry(EntryAt(i, k), committed[k]))

CommittedEntriesNeverLost ==
  \A i \in Server :
    \A k \in (snapIndex[i] + 1)..Min(commitIndex[i], LastIndex(i)) :
      k \in DOMAIN committed /\ SameEntry(EntryAt(i, k), committed[k])

StateMachineSafety ==
  \A i, j \in Server :
    \A k \in (Max(snapIndex[i], snapIndex[j]) + 1)..Min(Min(commitIndex[i], LastIndex(i)), Min(commitIndex[j], LastIndex(j))) :
      SameEntry(EntryAt(i, k), EntryAt(j, k))

OneConfChangeInFlight ==
  \A i \in Server :
    Cardinality({k \in 1..Len(log[i]) : log[i][k].kind = "cc" /\ snapIndex[i] + k > commitIndex[i]}) <= 1

\* Seed-1097 invariant: the configuration in force is the snapshot-boundary
\* (or bootstrap) configuration plus the conf changes still in the log.
MembershipConsistent ==
  \A i \in Server :
    /\ voters[i] = TrueRecomputed(i, log[i]).voters
    /\ learners[i] = TrueRecomputed(i, log[i]).learners

=============================================================================
