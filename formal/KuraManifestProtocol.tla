----------------------- MODULE KuraManifestProtocol -----------------------
\* Formal TLA+ model of Kura's S3 / LocalCasStore manifest coordination protocol:
\*   - Single-writer fencing via `CURRENT` ETag CAS (`If-Match` / `If-None-Match`)
\*   - Lost-response and delayed-PUT reconciliation (`reconcile_current`)
\*   - Bounded-RAM compaction & retention retirement persisted in `CURRENT.retired_runs`
\*   - Multi-generation reader pins (`Weak<Manifest>`) & read-only replica polling lag
\*   - Safe non-recursive orphan GC with pre-delete fencing CAS
\*
\* Synced to commit: 9d8d134 (kura-engine/src/{catalog.rs, engine.rs, store.rs, local_store.rs})
\* Model checker: everystate 0.4.2 (`everystate -workers 4 -deadlock -config formal/KuraManifestProtocol.cfg formal/KuraManifestProtocol.tla`)

EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
    Writers,        \* Model checking: {"A", "B"}
    WalRuns,        \* Model checking: {"w1", "w2"}
    CompactRuns,    \* Model checking: {"c1"}
    MaxEtag,        \* Model checking: 6
    MaxGen,         \* Model checking: 5
    MaxLostResp     \* Model checking: 1

AllRuns == WalRuns \cup CompactRuns
None == "none"

VARIABLES
    \* Object-store state (store.rs / local_store.rs)
    s3_runs,            \* SUBSET AllRuns: objects currently stored under runs/
    s3_current,         \* [etag, gen, nonce, live, retired]
    delayed_puts,       \* In-flight conditional PUTs timed out before reaching S3
    run_payload,        \* [AllRuns -> SUBSET WalRuns]: logical WAL payloads in each run
    used_runs,          \* SUBSET AllRuns: unique ULIDs already allocated
    grace_elapsed,      \* SUBSET AllRuns: monotonic wall-clock predicate (now_ms >= retired_at_ms + grace)

    \* Per-writer Catalog + Engine state (catalog.rs / engine.rs)
    w_state,            \* [Writers -> {"unstarted", "active", "fenced"}]
    w_etag,             \* [Writers -> 0..MaxEtag]
    w_gen,              \* [Writers -> -1..MaxGen]
    w_live,             \* [Writers -> SUBSET AllRuns]
    w_pc,               \* [Writers -> phase]
    w_cur_run,          \* [Writers -> AllRuns \cup {None}]
    w_compact_inputs,   \* [Writers -> SUBSET AllRuns]
    w_inflight_upload,  \* [Writers -> AllRuns \cup {None}]
    w_retired,          \* [Writers -> SUBSET [run: AllRuns, gen: 0..MaxGen]]
    w_reclaim_ready,    \* [Writers -> SUBSET AllRuns]
    w_gc_candidates,    \* [Writers -> SUBSET AllRuns]

    \* Local pinned readers & stateless --read-only replica (catalog.rs:305-495)
    reader_pin_gen,     \* [Writers -> -1..MaxGen] (-1 = not pinning)
    reader_pin_runs,    \* [Writers -> SUBSET AllRuns]
    replica_gen,        \* 0..MaxGen
    replica_live,       \* SUBSET AllRuns
    replica_grace,      \* SUBSET AllRuns

    \* Ghost history variables for invariants
    acked_payloads,     \* SUBSET WalRuns: batches acknowledged Ok(CommitReceipt)
    expired_payloads,   \* SUBSET WalRuns: batches explicitly expired by retention
    lost_resp_count,    \* 0..MaxLostResp
    fenced_mutated_cur, \* BOOLEAN: true if a non-owner ever mutated s3_current
    fenced_deleted_obj  \* BOOLEAN: true if a fenced writer ever deleted a live/in-grace run

vars == <<
    s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
    w_state, w_etag, w_gen, w_live, w_pc, w_cur_run, w_compact_inputs,
    w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
    reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
    acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
>>

\* catalog.rs:455-475
RetiredKeys(w) == { b.run : b \in w_retired[w] }
S3RetiredKeys == { b.run : b \in s3_current.retired }
S3InGraceKeys == S3RetiredKeys \ grace_elapsed

\* catalog.rs:1185-1201
BatchReadyToReclaim(w, b) ==
    /\ b.run \in grace_elapsed
    /\ (reader_pin_gen[w] = -1 \/ reader_pin_gen[w] >= b.gen)

CoveredPayloads(runs) ==
    UNION { run_payload[r] : r \in runs }

\* Initial state: Writer A opened empty CURRENT (gen=0, etag=1, nonce="A"; catalog.rs:171-200);
\* Writer B has not started; read-only replica initialized at gen=0 (catalog.rs:305-328).
Init ==
    /\ s3_runs = {}
    /\ s3_current = [etag |-> 1, gen |-> 0, nonce |-> "A", live |-> {}, retired |-> {}]
    /\ delayed_puts = {}
    /\ run_payload = [r \in AllRuns |-> IF r \in WalRuns THEN {r} ELSE {}]
    /\ used_runs = {}
    /\ grace_elapsed = {}
    /\ w_state = [w \in Writers |-> IF w = "A" THEN "active" ELSE "unstarted"]
    /\ w_etag = [w \in Writers |-> IF w = "A" THEN 1 ELSE 0]
    /\ w_gen = [w \in Writers |-> IF w = "A" THEN 0 ELSE -1]
    /\ w_live = [w \in Writers |-> {}]
    /\ w_pc = [w \in Writers |-> "idle"]
    /\ w_cur_run = [w \in Writers |-> None]
    /\ w_compact_inputs = [w \in Writers |-> {}]
    /\ w_inflight_upload = [w \in Writers |-> None]
    /\ w_retired = [w \in Writers |-> {}]
    /\ w_reclaim_ready = [w \in Writers |-> {}]
    /\ w_gc_candidates = [w \in Writers |-> {}]
    /\ reader_pin_gen = [w \in Writers |-> -1]
    /\ reader_pin_runs = [w \in Writers |-> {}]
    /\ replica_gen = 0
    /\ replica_live = {}
    /\ replica_grace = {}
    /\ acked_payloads = {}
    /\ expired_payloads = {}
    /\ lost_resp_count = 0
    /\ fenced_mutated_cur = FALSE
    /\ fenced_deleted_obj = FALSE

\* ---------------------------------------------------------------------------
\* 1. Writer B Startup Takeover (Catalog::open_with_clock, catalog.rs:212-254)
\*    Fences CURRENT with nonce="B" and seeds w_retired["B"] from CURRENT.retired_runs
\*    (catalog.rs:265-282).
\* ---------------------------------------------------------------------------
WriterBOpen ==
    /\ w_state["B"] = "unstarted"
    /\ s3_current.etag < MaxEtag
    /\ LET new_etag == s3_current.etag + 1
           next_cur == [s3_current EXCEPT !.etag = new_etag, !.nonce = "B"]
       IN
       /\ s3_current' = next_cur
       /\ w_state' = [w_state EXCEPT !["B"] = "active"]
       /\ w_etag' = [w_etag EXCEPT !["B"] = new_etag]
       /\ w_gen' = [w_gen EXCEPT !["B"] = s3_current.gen]
       /\ w_live' = [w_live EXCEPT !["B"] = s3_current.live]
       /\ w_retired' = [w_retired EXCEPT !["B"] = s3_current.retired]
    /\ UNCHANGED <<
        s3_runs, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_pc, w_cur_run, w_compact_inputs, w_inflight_upload,
        w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 2. WAL Ingest (engine.rs:511-645, catalog.rs:851-1028)
\* ---------------------------------------------------------------------------

\* Upload WAL via put_if_absent + register InFlightUploadGuard (engine.rs:582-598)
WalUpload(w, r) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ r \in WalRuns \ used_runs
    /\ s3_runs' = s3_runs \cup {r}
    /\ used_runs' = used_runs \cup {r}
    /\ w_pc' = [w_pc EXCEPT ![w] = "wal_uploaded"]
    /\ w_cur_run' = [w_cur_run EXCEPT ![w] = r]
    /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = r]
    /\ UNCHANGED <<
        s3_current, delayed_puts, run_payload, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_compact_inputs,
        w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* publish_wal If-Match CAS succeeds synchronously (catalog.rs:914-924)
WalPutSuccess(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ LET r == w_cur_run[w]
           new_etag == s3_current.etag + 1
           new_gen == w_gen[w] + 1
           new_live == w_live[w] \cup {r}
       IN
       /\ s3_current' = [s3_current EXCEPT !.etag = new_etag, !.gen = new_gen, !.nonce = w, !.live = new_live]
       /\ w_etag' = [w_etag EXCEPT ![w] = new_etag]
       /\ w_gen' = [w_gen EXCEPT ![w] = new_gen]
       /\ w_live' = [w_live EXCEPT ![w] = new_live]
       /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
       /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
       /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
       /\ acked_payloads' = acked_payloads \cup {r}
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        s3_runs, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_compact_inputs, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        expired_payloads, lost_resp_count, fenced_deleted_obj
       >>

\* publish_wal If-Match CAS lands on S3, then HTTP response times out (catalog.rs:974)
WalPutLostResponse(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ LET r == w_cur_run[w]
           new_etag == s3_current.etag + 1
           new_gen == w_gen[w] + 1
           new_live == w_live[w] \cup {r}
       IN
       /\ s3_current' = [s3_current EXCEPT !.etag = new_etag, !.gen = new_gen, !.nonce = w, !.live = new_live]
       /\ w_pc' = [w_pc EXCEPT ![w] = "wal_put_ambig"]
       /\ lost_resp_count' = lost_resp_count + 1
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        s3_runs, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, fenced_deleted_obj
       >>

\* publish_wal If-Match CAS times out BEFORE reaching S3; PUT stays in flight (catalog.rs:974)
WalPutDelayedTimeout(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ LET r == w_cur_run[w]
           p == [
               writer |-> w,
               expected_etag |-> w_etag[w],
               target_gen |-> w_gen[w] + 1,
               next_live |-> w_live[w] \cup {r},
               next_retired |-> w_retired[w],
               kind |-> "wal",
               run |-> r
           ]
       IN
       /\ delayed_puts' = delayed_puts \cup {p}
       /\ w_pc' = [w_pc EXCEPT ![w] = "wal_put_ambig"]
       /\ lost_resp_count' = lost_resp_count + 1
    /\ UNCHANGED <<
        s3_runs, s3_current, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, fenced_mutated_cur, fenced_deleted_obj
       >>

\* publish_wal If-Match CAS receives 412 PreconditionFailed (catalog.rs:925)
WalPut412(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ w_etag[w] /= s3_current.etag
    /\ w_pc' = [w_pc EXCEPT ![w] = "wal_put_412"]
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* reconcile_current inside publish_wal (catalog.rs:804-846, 926-1025)
\* Always checks fence_nonce FIRST (catalog.rs:821). On FencedOut, returns Uncertain
\* so a fenced writer never issues S3 DELETEs (catalog.rs:958-964, 1012-1015).
WalReconcile(w) ==
    /\ w_pc[w] \in {"wal_put_ambig", "wal_put_412"}
    /\ LET r == w_cur_run[w]
           present == r \in s3_current.live
       IN
       IF s3_current.nonce /= w THEN
           IF present THEN
               \* CommittedThenFenced (catalog.rs:823-826, 943-951, 993-1001)
               /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
               /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
               /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
               /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
               /\ acked_payloads' = acked_payloads \cup {r}
               /\ UNCHANGED <<w_etag, w_gen, w_live, w_retired>>
           ELSE
               \* FencedOut -> Uncertain (no delete by fenced writer!)
               /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
               /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
               /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
               /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
               /\ UNCHANGED <<w_etag, w_gen, w_live, w_retired, acked_payloads>>
       ELSE IF present THEN
           \* Committed (catalog.rs:832-836, 930-942, 980-992)
           /\ w_etag' = [w_etag EXCEPT ![w] = s3_current.etag]
           /\ w_gen' = [w_gen EXCEPT ![w] = s3_current.gen]
           /\ w_live' = [w_live EXCEPT ![w] = s3_current.live]
           /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup s3_current.retired]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
           /\ acked_payloads' = acked_payloads \cup {r}
           /\ UNCHANGED <<w_state>>
       ELSE IF s3_current.etag /= w_etag[w] THEN
           \* SameOwnerAdvanced -> adopt & retry CAS (catalog.rs:837-841, 952-957, 1002-1009)
           /\ w_etag' = [w_etag EXCEPT ![w] = s3_current.etag]
           /\ w_gen' = [w_gen EXCEPT ![w] = s3_current.gen]
           /\ w_live' = [w_live EXCEPT ![w] = s3_current.live]
           /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup s3_current.retired]
           /\ w_pc' = [w_pc EXCEPT ![w] = "wal_uploaded"]
           /\ UNCHANGED <<w_state, w_cur_run, w_inflight_upload, acked_payloads>>
       ELSE
           \* UnchangedAtExpectedEtag -> Uncertain, keeps WAL intact (catalog.rs:842-844, 1016-1021)
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
           /\ UNCHANGED <<w_state, w_etag, w_gen, w_live, w_retired, acked_payloads>>
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_compact_inputs, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* reconcile_current GET itself fails transiently -> Uncertain (catalog.rs:1016-1021)
WalReconcileTransientFail(w) ==
    /\ w_pc[w] = "wal_put_ambig"
    /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
    /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
    /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_compact_inputs,
        w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 3. Delayed Network Delivery of In-Flight Conditional PUTs (store.rs:339-375)
\* ---------------------------------------------------------------------------
DeliverDelayedPut(p) ==
    /\ p \in delayed_puts
    /\ IF p.expected_etag = s3_current.etag /\ s3_current.etag < MaxEtag THEN
           /\ s3_current' = [
               etag |-> s3_current.etag + 1,
               gen |-> p.target_gen,
               nonce |-> p.writer,
               live |-> p.next_live,
               retired |-> p.next_retired
              ]
           /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= p.writer)
       ELSE
           /\ UNCHANGED <<s3_current, fenced_mutated_cur>>
    /\ delayed_puts' = delayed_puts \ {p}
    /\ UNCHANGED <<
        s3_runs, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_pc, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 4. Compaction (engine.rs:1024-1195, catalog.rs:1032-1175)
\* ---------------------------------------------------------------------------
CompactUpload(w, c, inputs) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ c \in CompactRuns \ used_runs
    /\ inputs \subseteq (w_live[w] \cap WalRuns)
    /\ inputs /= {}
    /\ inputs \subseteq s3_runs
    /\ s3_runs' = s3_runs \cup {c}
    /\ used_runs' = used_runs \cup {c}
    /\ run_payload' = [run_payload EXCEPT ![c] = CoveredPayloads(inputs)]
    /\ w_pc' = [w_pc EXCEPT ![w] = "compact_uploaded"]
    /\ w_cur_run' = [w_cur_run EXCEPT ![w] = c]
    /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = inputs]
    /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = c]
    /\ UNCHANGED <<
        s3_current, delayed_puts, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

CompactPutSuccess(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "compact_uploaded"
    /\ w_compact_inputs[w] \subseteq w_live[w]
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ LET c == w_cur_run[w]
           inputs == w_compact_inputs[w]
           new_etag == s3_current.etag + 1
           new_gen == w_gen[w] + 1
           new_live == (w_live[w] \ inputs) \cup {c}
           ret == { [run |-> r, gen |-> new_gen] : r \in inputs }
           new_retired == s3_current.retired \cup ret
       IN
       /\ s3_current' = [etag |-> new_etag, gen |-> new_gen, nonce |-> w, live |-> new_live, retired |-> new_retired]
       /\ w_etag' = [w_etag EXCEPT ![w] = new_etag]
       /\ w_gen' = [w_gen EXCEPT ![w] = new_gen]
       /\ w_live' = [w_live EXCEPT ![w] = new_live]
       /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup ret]
       /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
       /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
       /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = {}]
       /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        s3_runs, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_deleted_obj
       >>

CompactPutLostResponse(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "compact_uploaded"
    /\ w_compact_inputs[w] \subseteq w_live[w]
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ LET c == w_cur_run[w]
           inputs == w_compact_inputs[w]
           new_etag == s3_current.etag + 1
           new_gen == w_gen[w] + 1
           new_live == (w_live[w] \ inputs) \cup {c}
           ret == { [run |-> r, gen |-> new_gen] : r \in inputs }
           new_retired == s3_current.retired \cup ret
       IN
       /\ s3_current' = [etag |-> new_etag, gen |-> new_gen, nonce |-> w, live |-> new_live, retired |-> new_retired]
       /\ w_pc' = [w_pc EXCEPT ![w] = "compact_put_ambig"]
       /\ lost_resp_count' = lost_resp_count + 1
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        s3_runs, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, fenced_deleted_obj
       >>

CompactPut412(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "compact_uploaded"
    /\ w_etag[w] /= s3_current.etag
    /\ w_pc' = [w_pc EXCEPT ![w] = "compact_put_ambig"]
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

CompactReconcile(w) ==
    /\ w_pc[w] = "compact_put_ambig"
    /\ LET c == w_cur_run[w]
           present == c \in s3_current.live
       IN
       IF s3_current.nonce /= w THEN
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = {}]
           /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
           /\ UNCHANGED <<w_etag, w_gen, w_live, w_retired>>
       ELSE IF present THEN
           /\ w_etag' = [w_etag EXCEPT ![w] = s3_current.etag]
           /\ w_gen' = [w_gen EXCEPT ![w] = s3_current.gen]
           /\ w_live' = [w_live EXCEPT ![w] = s3_current.live]
           /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup s3_current.retired]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = {}]
           /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
           /\ UNCHANGED <<w_state>>
       ELSE IF s3_current.etag /= w_etag[w] /\ w_compact_inputs[w] \subseteq s3_current.live THEN
           /\ w_etag' = [w_etag EXCEPT ![w] = s3_current.etag]
           /\ w_gen' = [w_gen EXCEPT ![w] = s3_current.gen]
           /\ w_live' = [w_live EXCEPT ![w] = s3_current.live]
           /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup s3_current.retired]
           /\ w_pc' = [w_pc EXCEPT ![w] = "compact_uploaded"]
           /\ UNCHANGED <<w_state, w_cur_run, w_compact_inputs, w_inflight_upload>>
       ELSE
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = {}]
           /\ w_inflight_upload' = [w_inflight_upload EXCEPT ![w] = None]
           /\ UNCHANGED <<w_state, w_etag, w_gen, w_live, w_retired>>
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 5. Retention Expiry (catalog.rs:643-772)
\* ---------------------------------------------------------------------------
ExpireRun(w, r) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ r \in w_live[w]
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ LET new_etag == s3_current.etag + 1
           new_gen == w_gen[w] + 1
           new_live == w_live[w] \ {r}
           ret == {[run |-> r, gen |-> new_gen]}
           new_retired == s3_current.retired \cup ret
       IN
       /\ s3_current' = [etag |-> new_etag, gen |-> new_gen, nonce |-> w, live |-> new_live, retired |-> new_retired]
       /\ w_etag' = [w_etag EXCEPT ![w] = new_etag]
       /\ w_gen' = [w_gen EXCEPT ![w] = new_gen]
       /\ w_live' = [w_live EXCEPT ![w] = new_live]
       /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup ret]
       /\ expired_payloads' = expired_payloads \cup run_payload[r]
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        s3_runs, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_pc, w_cur_run, w_compact_inputs, w_inflight_upload,
        w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, lost_resp_count, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 6. Safe Orphan GC (engine.rs:1197-1277, catalog.rs:505-638)
\* ---------------------------------------------------------------------------
GcStartAndList(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ IF s3_current.nonce /= w THEN
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ UNCHANGED <<w_etag, w_gen, w_live, w_retired, w_pc, w_gc_candidates>>
       ELSE
           LET protected == s3_current.live \cup S3RetiredKeys \cup RetiredKeys(w) \cup {w_inflight_upload[w]}
               cands == s3_runs \ protected
           IN
           /\ w_etag' = [w_etag EXCEPT ![w] = s3_current.etag]
           /\ w_gen' = [w_gen EXCEPT ![w] = s3_current.gen]
           /\ w_live' = [w_live EXCEPT ![w] = s3_current.live]
           /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup s3_current.retired]
           /\ IF cands = {} THEN
                  /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
                  /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = {}]
              ELSE
                  /\ w_pc' = [w_pc EXCEPT ![w] = "gc_listed"]
                  /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = cands]
           /\ UNCHANGED <<w_state>>
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_cur_run, w_compact_inputs, w_inflight_upload, w_reclaim_ready,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

GcConfirmCas(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "gc_listed"
    /\ IF w_etag[w] = s3_current.etag THEN
           /\ s3_current.etag < MaxEtag
           /\ w_gen[w] < MaxGen
           /\ LET new_etag == s3_current.etag + 1
                  new_gen == w_gen[w] + 1
                  post_prot == s3_current.live \cup S3RetiredKeys \cup RetiredKeys(w) \cup {w_inflight_upload[w]}
                  filtered == w_gc_candidates[w] \ post_prot
              IN
              /\ s3_current' = [s3_current EXCEPT !.etag = new_etag, !.gen = new_gen]
              /\ w_etag' = [w_etag EXCEPT ![w] = new_etag]
              /\ w_gen' = [w_gen EXCEPT ![w] = new_gen]
              /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = filtered]
              /\ w_pc' = [w_pc EXCEPT ![w] = IF filtered = {} THEN "idle" ELSE "gc_deleting"]
              /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
              /\ UNCHANGED <<w_state, w_live, w_retired>>
       ELSE IF s3_current.nonce /= w THEN
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = {}]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ UNCHANGED <<s3_current, w_etag, w_gen, w_live, w_retired, fenced_mutated_cur>>
       ELSE
           LET post_prot == s3_current.live \cup S3RetiredKeys \cup RetiredKeys(w) \cup {w_inflight_upload[w]}
               filtered == w_gc_candidates[w] \ post_prot
           IN
           /\ w_etag' = [w_etag EXCEPT ![w] = s3_current.etag]
           /\ w_gen' = [w_gen EXCEPT ![w] = s3_current.gen]
           /\ w_live' = [w_live EXCEPT ![w] = s3_current.live]
           /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup s3_current.retired]
           /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = filtered]
           /\ w_pc' = [w_pc EXCEPT ![w] = IF filtered = {} THEN "idle" ELSE "gc_deleting"]
           /\ UNCHANGED <<s3_current, w_state, fenced_mutated_cur>>
    /\ UNCHANGED <<
        s3_runs, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_cur_run, w_compact_inputs, w_inflight_upload, w_reclaim_ready,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_deleted_obj
       >>

GcDeleteCandidate(w, r) ==
    /\ w_pc[w] = "gc_deleting"
    /\ r \in w_gc_candidates[w]
    /\ LET rem == w_gc_candidates[w] \ {r}
           other_protected ==
               r \in s3_current.live
               \/ r \in S3InGraceKeys
               \/ r \in replica_live
               \/ r \in replica_grace
               \/ \E o \in Writers \ {w} : r \in reader_pin_runs[o]
       IN
       /\ s3_runs' = s3_runs \ {r}
       /\ fenced_deleted_obj' = (fenced_deleted_obj \/ (s3_current.nonce /= w /\ other_protected))
       /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = rem]
       /\ w_pc' = [w_pc EXCEPT ![w] = IF rem = {} THEN "idle" ELSE "gc_deleting"]
    /\ UNCHANGED <<
        s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur
       >>

\* ---------------------------------------------------------------------------
\* 7. Local Reader Pins, Read-Only Replica Polling, Grace Window, Reclamation
\* ---------------------------------------------------------------------------
ReaderPin(w) ==
    /\ w_state[w] = "active"
    /\ reader_pin_gen[w] = -1
    /\ reader_pin_gen' = [reader_pin_gen EXCEPT ![w] = w_gen[w]]
    /\ reader_pin_runs' = [reader_pin_runs EXCEPT ![w] = w_live[w]]
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_pc, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

ReaderUnpin(w) ==
    /\ reader_pin_gen[w] >= 0
    /\ reader_pin_gen' = [reader_pin_gen EXCEPT ![w] = -1]
    /\ reader_pin_runs' = [reader_pin_runs EXCEPT ![w] = {}]
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_pc, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

ReplicaRefresh ==
    /\ replica_gen < s3_current.gen
    /\ replica_gen' = s3_current.gen
    /\ replica_live' = s3_current.live
    /\ replica_grace' = replica_grace \cup (replica_live \ s3_current.live)
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_pc, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* Bounded-clock assumption: deletion_grace elapses after replica polling catches up past b.gen
GraceExpire(b) ==
    /\ b \in s3_current.retired
    /\ b.run \notin grace_elapsed
    /\ replica_gen >= b.gen
    /\ grace_elapsed' = grace_elapsed \cup {b.run}
    /\ replica_grace' = replica_grace \ {b.run}
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs,
        w_state, w_etag, w_gen, w_live, w_pc, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_reclaim_ready, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* catalog.rs:1180-1203
ReclaimCollect(w) ==
    /\ w_state[w] = "active"
    /\ LET ready == { b \in w_retired[w] : BatchReadyToReclaim(w, b) }
           ready_keys == { b.run : b \in ready }
       IN
       /\ ready /= {}
       /\ w_retired' = [w_retired EXCEPT ![w] = @ \ ready]
       /\ w_reclaim_ready' = [w_reclaim_ready EXCEPT ![w] = @ \cup ready_keys]
    /\ UNCHANGED <<
        s3_runs, s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_pc, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* catalog.rs:1204-1206
ReclaimDelete(w, r) ==
    /\ r \in w_reclaim_ready[w]
    /\ s3_runs' = s3_runs \ {r}
    /\ w_reclaim_ready' = [w_reclaim_ready EXCEPT ![w] = @ \ {r}]
    /\ UNCHANGED <<
        s3_current, delayed_puts, run_payload, used_runs, grace_elapsed,
        w_state, w_etag, w_gen, w_live, w_pc, w_cur_run, w_compact_inputs,
        w_inflight_upload, w_retired, w_gc_candidates,
        reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_grace,
        acked_payloads, expired_payloads, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

Next ==
    \/ WriterBOpen
    \/ ReplicaRefresh
    \/ \E p \in delayed_puts : DeliverDelayedPut(p)
    \/ \E b \in s3_current.retired : GraceExpire(b)
    \/ \E w \in Writers :
        \/ \E r \in WalRuns : WalUpload(w, r)
        \/ WalPutSuccess(w)
        \/ WalPutLostResponse(w)
        \/ WalPutDelayedTimeout(w)
        \/ WalPut412(w)
        \/ WalReconcile(w)
        \/ WalReconcileTransientFail(w)
        \/ \E c \in CompactRuns : \E inputs \in SUBSET (w_live[w] \cap WalRuns) : CompactUpload(w, c, inputs)
        \/ CompactPutSuccess(w)
        \/ CompactPutLostResponse(w)
        \/ CompactPut412(w)
        \/ CompactReconcile(w)
        \/ \E r \in w_live[w] : ExpireRun(w, r)
        \/ GcStartAndList(w)
        \/ GcConfirmCas(w)
        \/ \E r \in w_gc_candidates[w] : GcDeleteCandidate(w, r)
        \/ ReaderPin(w)
        \/ ReaderUnpin(w)
        \/ ReclaimCollect(w)
        \/ \E r \in w_reclaim_ready[w] : ReclaimDelete(w, r)

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* SAFETY INVARIANTS
\* ===========================================================================

TypeOK ==
    /\ s3_runs \subseteq AllRuns
    /\ s3_current.etag \in 1..MaxEtag
    /\ s3_current.gen \in 0..MaxGen
    /\ s3_current.nonce \in Writers
    /\ s3_current.live \subseteq AllRuns
    /\ \A w \in Writers : w_state[w] \in {"unstarted", "active", "fenced"}

\* Invariant 1: No live CURRENT manifest ever references a deleted run or WAL object.
\* Harm if broken: live queries and compactions fail permanently with 404 NotFound.
NoDanglingCurrentRef ==
    s3_current.live \subseteq s3_runs

\* Invariant 2: No active owner's pinned reader, no in-grace retired run in CURRENT, and no
\* read-only replica live/in-grace run is ever deleted out from under it.
\* Harm if broken: concurrent trace queries or DuckDB HTTP Range reads fail mid-scan with 404.
NoDeletedPinnedOrReplicaRun ==
    /\ \A w \in Writers : (s3_current.nonce = w /\ reader_pin_gen[w] >= 0) => (reader_pin_runs[w] \subseteq s3_runs)
    /\ S3InGraceKeys \subseteq s3_runs
    /\ replica_live \subseteq s3_runs
    /\ replica_grace \subseteq s3_runs

\* Invariant 3: A fenced writer never mutates CURRENT and never deletes objects belonging to
\* the new writer (live, pinned, or in-grace).
\* Harm if broken: split-brain overwrite or silent data loss after failover.
FencedWriterNeverMutatesOrDeletesLive ==
    /\ ~fenced_mutated_cur
    /\ ~fenced_deleted_obj

\* Invariant 4: Every acknowledged WAL batch (not explicitly expired by retention) remains
\* covered by CURRENT.live_runs across takeover, compaction, and GC.
\* Harm if broken: acknowledged agent traces vanish permanently.
NoLostCommittedWrites ==
    (acked_payloads \ expired_payloads) \subseteq CoveredPayloads(s3_current.live)

\* Invariant 5: A writer that still owns CURRENT (s3_current.nonce = w) is never falsely marked
\* fenced out after a lost CURRENT PUT response.
\* Harm if broken: a single transient network blip permanently wedges the sole live writer.
OwnerNeverFalselyFenced ==
    \A w \in Writers : (s3_current.nonce = w) => (w_state[w] = "active")

=============================================================================
