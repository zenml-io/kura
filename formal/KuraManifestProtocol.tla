----------------------- MODULE KuraManifestProtocol -----------------------
\* Formal TLA+ model of Kura's S3 / LocalCasStore manifest coordination protocol:
\*   - Single-writer fencing via `CURRENT` ETag CAS (`If-Match` / `If-None-Match`)
\*   - Lost-response and delayed-PUT reconciliation (`reconcile_current`)
\*   - `409 Conflict` ("conflict, retry") answers to conditional PUTs (issue #22)
\*   - Bounded-RAM compaction & retention retirement persisted in `CURRENT.retired_runs`
\*   - Late annotation batches (`annotations/{ulid}.kannot`, `CURRENT.annotation_runs`) with
\*     `idempotency_key` dedup via `CURRENT.recent_ops`, and annotation compaction
\*   - GDPR delete (rewrite + publish + `revoked_run_ids` + immediate reclaim), the zero-match
\*     GDPR delete's fencing CAS (`fence_zero_match_delete` -> `fencing_cas`), and
\*     content-aware retention that rewrites runs (`replace_runs_and_annotations`)
\*   - Multi-generation reader pins (`Weak<Manifest>`) & read-only replica polling lag
\*   - Safe non-recursive orphan GC over `runs/` AND `annotations/` with pre-delete fencing CAS
\*
\* Synced to commit: e6dd99ea8f0aeb9fdbaefacd86a20afe2ea8fdba
\* Covered-files digest (SHA-256): feaa99dcbc3e5c50e69ba7baf4705a4203d04f37f6cd52403993c7f8fdbbc129
\*   (kura-engine/src/{catalog.rs, engine.rs, local_store.rs, store.rs}; machine-checked by
\*   `uv run scripts/check_manifest_sync.py`, which recomputes the digest and must match SKILL.md)
\* Model checker: everystate 0.4.2 (`everystate -workers 4 -deadlock -config formal/KuraManifestProtocol.cfg formal/KuraManifestProtocol.tla`)
\*
\* Abstractions (see docs/FORMAL_VERIFICATION.md for the full list):
\*   - Each writer has two processes. The main process (`w_pc`) runs WAL ingest, add_annotations,
\*     WAL compaction, GDPR delete, content retention and GC one at a time. The annotation
\*     compaction process (`ac_pc`) runs compact_annotations concurrently with the main process,
\*     so add_annotations can publish while compaction is preparing (catalog.rs:1635-1661 carries
\*     the new batch forward). Both share the writer's gate (`publish_gate`, catalog.rs:241: one
\*     CAS at a time, one view) and the InFlightUploadGuard set. `compact_lock` serialises WAL
\*     compaction, annotation compaction, GDPR delete (zero-match included) and content retention
\*     inside one process (engine.rs:1746, 2341, 2525, 2563), modelled by CompactLockFree.
\*     add_annotations with `?skip_missing=true` also holds it (Kura::add_live_annotations in
\*     annotation_check.rs); the model lets every add_annotations run without it, which only adds
\*     interleavings (see AnnUpload). Its strict-generation abort is RwAnnAbort.
\*   - Object IDs for compaction / rewrite / annotation outputs are picked with CHOOSE (they are
\*     interchangeable fresh ULIDs). WAL IDs keep a free choice because `PiiRun` is special.
\*   - A GDPR rewrite writes one replacement run for all rewritten runs (the code writes one per
\*     rewritten run); every replaced run is still retired and revoked individually.
\*   - Deletion grace is a generation watermark (`grace_gen`, `Elapsed`): an entry retired at
\*     generation g leaves grace only after `CURRENT` reached g. The code measures grace in wall
\*     time from `retired_at_ms`, which a writer stamps BEFORE sending the PUT; a writer that
\*     adopts a persisted entry it has not tracked yet floors the stamp at its own clock
\*     (`local_retired_at_ms`, catalog.rs:58-60, used by `from_initial` catalog.rs:368-380 and
\*     `install_view` catalog.rs:514-527), so grace never starts before the entry is visible. That
\*     floor is what makes the watermark a sound abstraction for delayed retiring PUTs. Revoked
\*     GDPR runs are not floored; GdprReclaim ignores grace anyway.
\*   - GC's fencing_cas(None) is one atomic step when the CAS lands (stored, or a lost response
\*     reconciled as committed). A GC fence PUT that is delayed, makes GC give up without deleting,
\*     and lands later is not modelled. GC's object deletes after the fence are separate steps
\*     (GcDeleteCandidate), so failover, delayed PUTs and rewrites can interleave between the fence
\*     and each delete. The zero-match delete's fencing_cas is modelled for every outcome (6b).
\*   - Annotations are modelled as distinct batches with distinct keys: NoLostCommittedAnnotations
\*     does not model latest-wins supersession of the same (target, key, source) by a later batch.
\*     recent_ops is modelled as an unbounded set; the code keeps only the newest 256 op ids
\*     (MAX_RECENT_OPS, catalog.rs:32, 135-142), so AnnotationPublishedAtMostOnce holds for
\*     retries that arrive while their key is still inside that 256-entry dedup window.
\*   - Span dedup (dedup.rs) is modelled at payload level only: WalResendUpload uploads a WAL batch
\*     that also carries a copy of an earlier batch's payload (a client re-send), and
\*     CompactDropAll is a compaction whose every input payload has another copy in a live run of
\*     the writer's view, so dedup drops every row and the compaction publishes NO output run.
\*     Re-sends never carry the GDPR subject (the zero-match ack bookkeeping tracks PiiRun only).
\*   - The change-feed horizon `CURRENT.feed_safe_ms` (feed.rs) is data only: no guard, retry,
\*     retirement, GC or delete reads it, so the model omits it. Three places write it: the
\*     `FeedTicket` safe point inside publish_wal's own CAS (catalog.rs:1037-1041, 1083-1085), the
\*     takeover fence's PUT in open_with_clock (catalog.rs:306-309), and Catalog::finish_feed
\*     (catalog.rs:1233-1266). finish_feed is an owner CAS under publish_gate that changes only
\*     `generation` and `feed_safe_ms`: like GC's fencing_cas(None) it just moves CURRENT's ETag
\*     forward (it does not even prune retired_runs), it never deletes or retires, it skips when
\*     fenced, and after a 412 it only adopts same-owner state via reconcile_current, as the
\*     modelled publish_wal SameOwnerAdvanced retry does. A WAL batch whose publish was uncertain
\*     never calls it, so it never races that batch's own delayed PUT.
\*   - Per-run Bloom filters (issue #17) are pruning data, not protocol state. Runs written since
\*     #17 keep both filters in a zstd skippable frame at the end of the run's own `routes` extent
\*     (no new object, key, retirement or GC rule) and CURRENT records only
\*     `RunRef.routes_bloom_len`; older runs keep inline filters. A reader loads a frame with a
\*     range read of the run's own object while it holds the pinned Arc<Manifest> listing that
\*     run (bloom_load.rs `load_blooms`; Kura::delete_data loads under its own pin, engine.rs:1751;
\*     the startup prefetch re-pins the newest snapshot for each round of 64 runs), i.e. the same
\*     ReaderPin rule as every other sidecar read, so no action or variable changes. Decoded frames
\*     live only in RunIo's bounded cache, never in a Manifest. RunIo never reads, serves or caches
\*     a frame of a run that the newest installed CURRENT revokes (RunIo::set_revoked_runs, called
\*     by install_view before the swap, catalog.rs:466-468), which only removes reads. The same
\*     guard covers every RunIo RAM / NVMe cache path (get_range_cached, get_range_if_cached,
\*     get_decoded_cached, admit_range): a revoked run's key is refused and evicted before any
\*     read, and again before and after bytes enter a cache, so a stale pin can neither be served
\*     nor re-cache a revoked run's bytes. Again this only removes reads (out of scope: caches). A frame that
\*     cannot be read leaves the run unpruned: a lookup may read more runs, never fewer.
\*   - reclaim_revoked_immediately deletes EVERY locally retired key whose local readers drained,
\*     not only the revoked runs (catalog.rs:1757-1766, 1778-1791), and skips deletion grace. See
\*     GdprReclaim for the exact scope checked by FencedWriterNeverMutatesOrDeletesLive.
\*   - A conditional PUT has a THIRD answer besides stored and 412: `409 Conflict`, meaning the
\*     store refused the request without writing it (S3 ConditionalRequestConflict, R2 locked
\*     bucket). RunIo::put_if_match / put_if_absent (store.rs:489-505) re-send the SAME request
\*     (same body, same If-Match ETag) up to CONFLICT_ATTEMPTS times (store.rs:73, 515-535) while
\*     still holding publish_gate. A 409 that a later attempt gets past is a stutter: a refused
\*     request changes no variable, and re-sending the same conditional PUT later is exactly a
\*     CAS step taken later, which every *PutSuccess / *Put412 step already covers (if CURRENT
\*     moved meanwhile, the re-sent request gets 412 and the caller reconciles as usual). When
\*     every attempt gets 409, settle (store.rs:793-801) returns an error, so the caller takes its
\*     ambiguous Err(orig_err) arm and reconciles: WalPutConflict, CompactPutFailed,
\*     RwPutConflict, ZmPutConflict and GcPutConflict. Unlike a lost response nothing reached S3
\*     and nothing is left in flight. All but GcPutConflict share the MaxLostResp budget with lost
\*     responses, delayed PUTs and failed PUTs (one budget of ambiguous outcomes per behaviour)
\*     and are switched on by ConflictAnswers (every config except .spans, which keeps its
\*     pre-#22 state space to stay inside the CI memory budget; the main config covers spans too).
\*     Paths with no ambiguous-outcome step in the model stay that way: a takeover PUT in
\*     open_with_clock that gets 409 every time fails the open (catalog.rs:324-341; B stays
\*     unstarted, a stutter); ExpireRun models only the CAS that lands; finish_feed returns on any
\*     error (catalog.rs:1263) and is out of scope (data only).

EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
    Writers,        \* Model checking: {"A", "B"}
    WalRuns,        \* Model checking: {"w1", "w2"}
    CompactRuns,    \* Model checking: {"c1", "c2"} (compaction AND rewrite outputs)
    AnnRuns,        \* Model checking: {"a1", "a2", "a3"} (`.kannot` objects)
    AnnOps,         \* Model checking: {"k1", "k2"} (annotation `idempotency_key`s)
    RwToks,         \* Model checking: {"t1", "t2"} (unique `rewrite:{ulid}` op ids, catalog.rs:1577)
    PiiRun,         \* Model checking: "w1" (the WAL batch holding the data a GDPR delete removes)
    PiiAnnOp,       \* Model checking: "k1" (the annotation batch about the GDPR subject)
    RetainPayloads, \* Model checking: {"w2"} (payloads content-aware retention keeps)
    MaxEtag,        \* Model checking: 6
    MaxGen,         \* Model checking: 5
    MaxLostResp,    \* Model checking: 1 (ambiguous CAS outcomes: lost response, delayed PUT, failed PUT, 409 x CONFLICT_ATTEMPTS)
    MaxUploads,     \* Model checking: 2 (client WAL + annotation uploads per behaviour)
    ConflictAnswers \* Model checking: TRUE (conditional PUTs may answer 409 on every attempt; FALSE in .spans for its memory budget)

None == "none"
Pii == "pii"
AllRuns == WalRuns \cup CompactRuns
AllObjs == AllRuns \cup AnnRuns
Payloads == WalRuns \cup {Pii}

\* In-flight rewrite / annotation-publish descriptor (w_rw). kind is one of
\*   "ann"       Catalog::publish_annotations_at (catalog.rs:1443-1557)
\*   "gdpr"      Kura::delete_data -> replace_runs_and_annotations(.., Some(gen), true) (engine.rs:2003-2013)
\*   "retention" run_content_retention -> replace_runs_and_annotations(.., Some(gen), false) (engine.rs:2808-2817)
\*   "acompact"  compact_annotations -> replace_runs_and_annotations(.., None, false) (engine.rs:2547-2549)
\*   "zero"      zero-match Kura::delete_data -> fence_zero_match_delete(scanned_gen) (engine.rs:1963-1979);
\*               only sgen (the scanned generation) is used; "ann" records sgen for RwAnnAbort
NoRw == [kind |-> "none", rr |-> {}, nr |-> {}, ra |-> {}, na |-> {}, revoke |-> FALSE,
         strict |-> FALSE, sgen |-> 0, tok |-> None, op |-> None, drop |-> {}]

VARIABLES
    \* Object-store state (store.rs / local_store.rs)
    s3_runs,            \* SUBSET AllRuns: objects currently stored under runs/
    s3_anns,            \* SUBSET AnnRuns: objects currently stored under annotations/
    s3_current,         \* [etag, gen, nonce, live, retired, anns, ops, revoked]
    delayed_puts,       \* In-flight conditional PUTs timed out before reaching S3
    run_payload,        \* [AllRuns -> SUBSET Payloads]: logical span payloads in each run
    ann_payload,        \* [AnnRuns -> SUBSET AnnOps]: logical annotation batches in each object
    used_runs,          \* SUBSET (AllObjs \cup RwToks): unique ULIDs already allocated
    uploads,            \* 0..MaxUploads: client WAL batches + annotation batches uploaded so far
    grace_gen,          \* -1..MaxGen: every entry retired at gen <= grace_gen is past retired_deletion_grace_secs

    \* Per-writer Catalog + Engine state (catalog.rs / engine.rs)
    w_state,            \* [Writers -> {"unstarted", "active", "fenced"}]
    w_etag,             \* [Writers -> 0..MaxEtag]
    w_gen,              \* [Writers -> -1..MaxGen]
    w_live,             \* [Writers -> SUBSET AllRuns]   (gate.manifest.live_runs)
    w_anns,             \* [Writers -> SUBSET AnnRuns]   (gate.manifest.annotation_runs)
    w_ops,              \* [Writers -> SUBSET AnnOps]    (gate.manifest.recent_ops, annotation keys)
    w_pc,               \* [Writers -> phase]
    w_cur_run,          \* [Writers -> AllRuns \cup {None}]
    w_compact_inputs,   \* [Writers -> SUBSET AllRuns]
    w_inflight,         \* [Writers -> SUBSET AllObjs]   (InFlightUploadGuard, engine.rs:206-238)
    w_rw,               \* [Writers -> rewrite / annotation descriptor]
    w_retired,          \* [Writers -> SUBSET [run: AllObjs, gen: 0..MaxGen]]
    w_gc_candidates,    \* [Writers -> SUBSET AllObjs]
    ac_pc,              \* [Writers -> phase] annotation compaction process (compact_annotations)
    ac_rw,              \* [Writers -> rewrite descriptor] of the annotation compaction process
    ac_inflight,        \* [Writers -> SUBSET AnnRuns] its InFlightUploadGuard entries

    \* Local pinned readers & stateless --read-only replica (catalog.rs:410-429, 572-622, 658-683)
    reader_pin_gen,     \* [Writers -> -1..MaxGen] (-1 = not pinning)
    reader_pin_runs,    \* [Writers -> SUBSET AllObjs]
    replica_gen,        \* 0..MaxGen
    replica_live,       \* SUBSET AllRuns
    replica_anns,       \* SUBSET AnnRuns
    replica_grace,      \* SUBSET AllObjs
    replica_revoked,    \* SUBSET AllRuns: revoked_run_ids in the replica's view

    \* Ghost history variables for invariants
    acked_payloads,     \* SUBSET Payloads: span payloads acknowledged Ok(CommitReceipt)
    expired_payloads,   \* SUBSET Payloads: payloads removed from CURRENT by retention
    acked_anns,         \* SUBSET AnnOps: annotation batches acknowledged Ok(AnnotationReceipt)
    gdpr_removed,       \* SUBSET (Payloads \cup AnnOps): removed from CURRENT by a GDPR CAS that landed
    gdpr_acked,         \* SUBSET (Payloads \cup AnnOps): removals acknowledged to the delete caller
    gdpr_licensed,      \* SUBSET AllObjs: objects the GDPR immediate reclaim deleted (grace skipped)
    lost_resp_count,    \* 0..MaxLostResp (lost responses + delayed / failed PUTs + exhausted 409s)
    fenced_mutated_cur, \* BOOLEAN: true if a non-owner ever mutated s3_current
    fenced_deleted_obj  \* BOOLEAN: true if a fenced writer ever deleted a live/pinned/in-grace object

vars == <<
    s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
    w_state, w_etag, w_gen, w_live, w_anns, w_ops, w_pc, w_cur_run, w_compact_inputs,
    w_inflight, w_rw, w_retired, w_gc_candidates, ac_pc, ac_rw, ac_inflight,
    reader_pin_gen, reader_pin_runs, replica_gen, replica_live, replica_anns, replica_grace, replica_revoked,
    acked_payloads, expired_payloads, acked_anns, gdpr_removed, gdpr_acked, gdpr_licensed,
    lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
>>

view_vars == <<w_etag, w_gen, w_live, w_anns, w_ops, w_retired>>
reader_vars == <<reader_pin_gen, reader_pin_runs>>
replica_vars == <<replica_gen, replica_live, replica_anns, replica_grace, replica_revoked>>
new_ghosts == <<acked_anns, gdpr_removed, gdpr_acked, gdpr_licensed>>
comp_vars == <<ac_pc, ac_rw, ac_inflight>>

S3Objs == s3_runs \cup s3_anns

\* Retired keys: local retirement queue + persisted CURRENT.retired_runs (catalog.rs:624-647)
RetiredKeys(w) == { b.run : b \in w_retired[w] }
S3RetiredKeys == { b.run : b \in s3_current.retired }
\* Grace runs on wall-clock time from retired_at_ms; CURRENT generations advance with time, so
\* entries retired at older generations always leave grace first (a watermark, not a set).
Elapsed(b) == b.gen <= grace_gen
S3InGraceKeys == { b.run : b \in { x \in s3_current.retired : ~Elapsed(x) } }

\* reclaim_drained_retired readiness: readers drained AND grace elapsed (catalog.rs:1842-1854)
BatchReadyToReclaim(w, b) ==
    /\ Elapsed(b)
    /\ (reader_pin_gen[w] = -1 \/ reader_pin_gen[w] >= b.gen)

\* reclaim_revoked_immediately readiness: readers drained, grace IGNORED (catalog.rs:1773-1792)
BatchReadyForGdprPurge(w, b) ==
    reader_pin_gen[w] = -1 \/ reader_pin_gen[w] >= b.gen

CoveredPayloads(runs) == UNION { run_payload[r] : r \in runs }
CoveredAnns(objs) == UNION { ann_payload[a] : a \in objs }

\* Protected keys GC must never delete (catalog.rs:635-647, engine.rs:2892-2898)
\* InFlightUploadGuard set shared by both processes of a writer (engine.rs:206-238)
InflAll(w) == w_inflight[w] \cup ac_inflight[w]

\* publish_gate (catalog.rs:241) is held by a CAS AND its reconcile: publish_wal, publish_compaction,
\* publish_annotations, replace_runs_and_annotations and fencing_cas lock it before the PUT and keep
\* it through reconcile_current (e.g. catalog.rs:1458-1551). A process in an ambiguous / 412 phase
\* therefore holds the gate, and the writer's other process cannot start a CAS (or GC's ownership
\* GET) until it finishes. Steps that complete a CAS atomically take and release the gate in one
\* step. The model releases the gate between a SameOwnerAdvanced reconcile and the retry CAS (the
\* code retries inside the same lock): that only adds interleavings.
MainHoldsGate(w) ==
    w_pc[w] \in {"wal_put_ambig", "wal_put_412", "compact_put_ambig", "rw_put_ambig", "rw_put_412", "zm_ambig", "zm_412"}
CompHoldsGate(w) == ac_pc[w] \in {"rw_put_ambig", "rw_put_412"}
GateFree(w, s) == IF s = "m" THEN ~CompHoldsGate(w) ELSE ~MainHoldsGate(w)

GcProtected(w) ==
    s3_current.live \cup s3_current.anns \cup S3RetiredKeys \cup RetiredKeys(w) \cup InflAll(w)

\* Objects owned by someone else that a non-owner must never delete
OtherProtected(w, x) ==
    \/ x \in s3_current.live
    \/ x \in s3_current.anns
    \/ x \in S3InGraceKeys
    \/ x \in replica_live
    \/ x \in replica_anns
    \/ x \in replica_grace
    \/ \E o \in Writers \ {w} : x \in reader_pin_runs[o]

\* Strict subset that even the GDPR exception never licenses
StrictProtected(w, x) ==
    \/ x \in s3_current.live
    \/ x \in s3_current.anns
    \/ \E o \in Writers \ {w} : s3_current.nonce = o /\ reader_pin_gen[o] >= 0 /\ x \in reader_pin_runs[o]

FreshRunAvail == CompactRuns \ used_runs /= {}
FreshRun == CHOOSE c \in CompactRuns \ used_runs : TRUE
FreshAnnAvail == AnnRuns \ used_runs /= {}
FreshAnn == CHOOSE a \in AnnRuns \ used_runs : TRUE
FreshTokAvail == RwToks \ used_runs /= {}
FreshTok == CHOOSE t \in RwToks \ used_runs : TRUE

\* prune_manifest_retired (catalog.rs:433-453): every synchronous CAS drops retired entries whose
\* grace elapsed and that the writer no longer tracks locally, plus revoked ids without an entry.
\* Delayed PUTs keep the base list (never drops more than the real code).
PruneRetired(w, retired) == { b \in retired : ~Elapsed(b) \/ b.run \in RetiredKeys(w) }
PruneCur(cur, w) ==
    LET kept == PruneRetired(w, cur.retired)
    IN [cur EXCEPT !.retired = kept, !.revoked = { r \in cur.revoked : r \in { b.run : b \in kept } }]

\* Effect of one CAS landing on CURRENT. A conditional PUT only lands when its If-Match ETag
\* equals CURRENT's, so the writer's base manifest IS s3_current; next = base.clone() + delta.
ApplyWal(cur, r, g, w) ==
    [cur EXCEPT !.etag = cur.etag + 1, !.gen = g, !.nonce = w, !.live = cur.live \cup {r}]

\* fencing_cas(Some(scanned_gen)) next manifest (catalog.rs:760-767): gate.manifest.clone() with
\* generation + 1 and NO prune_manifest_retired, so revoked_run_ids is never pruned or capped.
ApplyZm(cur, g, w) == [cur EXCEPT !.etag = cur.etag + 1, !.gen = g, !.nonce = w]

\* replace_runs_and_annotations next-manifest construction (catalog.rs:1610-1674) and
\* publish_annotations (catalog.rs:1474-1482).
ApplyRw(cur, rw, g, w) ==
    [cur EXCEPT
        !.etag = cur.etag + 1,
        !.gen = g,
        !.nonce = w,
        !.live = (cur.live \ rw.rr) \cup rw.nr,
        !.anns = (cur.anns \ rw.ra) \cup rw.na,
        !.retired = cur.retired \cup { [run |-> x, gen |-> g] : x \in rw.rr \cup rw.ra },
        !.revoked = IF rw.revoke THEN cur.revoked \cup rw.rr ELSE cur.revoked,
        !.ops = cur.ops \cup (IF rw.kind = "ann" THEN {rw.op} ELSE {rw.tok})]

\* Ghost bookkeeping when a rewrite CAS lands on S3 (whether or not the caller sees the response).
ExpiredAfter(rw) == IF rw.kind = "retention" THEN expired_payloads \cup rw.drop ELSE expired_payloads
GdprRemovedAfter(rw) == IF rw.kind = "gdpr" THEN gdpr_removed \cup rw.drop ELSE gdpr_removed
\* Ghost bookkeeping when the caller receives Ok (GDPR: GdprAckedAfter, section 6).
AckedAnnsAfter(rw) == IF rw.kind = "ann" THEN acked_anns \cup {rw.op} ELSE acked_anns

\* Adopt live CURRENT into the writer's gate + view (install_view, catalog.rs:458-560)
AdoptView(w) ==
    /\ w_etag' = [w_etag EXCEPT ![w] = s3_current.etag]
    /\ w_gen' = [w_gen EXCEPT ![w] = s3_current.gen]
    /\ w_live' = [w_live EXCEPT ![w] = s3_current.live]
    /\ w_anns' = [w_anns EXCEPT ![w] = s3_current.anns]
    /\ w_ops' = [w_ops EXCEPT ![w] = s3_current.ops \cap AnnOps]
    /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup s3_current.retired]

\* Best-effort deletes of objects this operation uploaded itself (delete_best_effort, store.rs:776)
CleanupUploads(w, objs) ==
    /\ s3_runs' = s3_runs \ objs
    /\ s3_anns' = s3_anns \ objs
    /\ fenced_deleted_obj' = (fenced_deleted_obj \/ (s3_current.nonce /= w /\ \E x \in objs : OtherProtected(w, x)))

\* Initial state: Writer A opened empty CURRENT (gen=0, etag=1, nonce="A"; catalog.rs:264-279);
\* Writer B has not started; read-only replica initialized at gen=0 (catalog.rs:410-429).
Init ==
    /\ s3_runs = {}
    /\ s3_anns = {}
    /\ s3_current = [etag |-> 1, gen |-> 0, nonce |-> "A", live |-> {}, retired |-> {},
                     anns |-> {}, ops |-> {}, revoked |-> {}]
    /\ delayed_puts = {}
    /\ run_payload = [r \in AllRuns |-> IF r = PiiRun THEN {r, Pii} ELSE IF r \in WalRuns THEN {r} ELSE {}]
    /\ ann_payload = [a \in AnnRuns |-> {}]
    /\ used_runs = {}
    /\ uploads = 0
    /\ grace_gen = -1
    /\ w_state = [w \in Writers |-> IF w = "A" THEN "active" ELSE "unstarted"]
    /\ w_etag = [w \in Writers |-> IF w = "A" THEN 1 ELSE 0]
    /\ w_gen = [w \in Writers |-> IF w = "A" THEN 0 ELSE -1]
    /\ w_live = [w \in Writers |-> {}]
    /\ w_anns = [w \in Writers |-> {}]
    /\ w_ops = [w \in Writers |-> {}]
    /\ w_pc = [w \in Writers |-> "idle"]
    /\ w_cur_run = [w \in Writers |-> None]
    /\ w_compact_inputs = [w \in Writers |-> {}]
    /\ w_inflight = [w \in Writers |-> {}]
    /\ w_rw = [w \in Writers |-> NoRw]
    /\ w_retired = [w \in Writers |-> {}]
    /\ w_gc_candidates = [w \in Writers |-> {}]
    /\ ac_pc = [w \in Writers |-> "idle"]
    /\ ac_rw = [w \in Writers |-> NoRw]
    /\ ac_inflight = [w \in Writers |-> {}]
    /\ reader_pin_gen = [w \in Writers |-> -1]
    /\ reader_pin_runs = [w \in Writers |-> {}]
    /\ replica_gen = 0
    /\ replica_live = {}
    /\ replica_anns = {}
    /\ replica_grace = {}
    /\ replica_revoked = {}
    /\ acked_payloads = {}
    /\ expired_payloads = {}
    /\ acked_anns = {}
    /\ gdpr_removed = {}
    /\ gdpr_acked = {}
    /\ gdpr_licensed = {}
    /\ lost_resp_count = 0
    /\ fenced_mutated_cur = FALSE
    /\ fenced_deleted_obj = FALSE

\* ---------------------------------------------------------------------------
\* 1. Writer B Startup Takeover (Catalog::open_with_clock, catalog.rs:256-349)
\*    Fences CURRENT with nonce="B" and seeds w_retired["B"] from CURRENT.retired_runs
\*    (from_initial, catalog.rs:360-384).
\* ---------------------------------------------------------------------------
WriterBOpen ==
    /\ "B" \in Writers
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
       /\ w_anns' = [w_anns EXCEPT !["B"] = s3_current.anns]
       /\ w_ops' = [w_ops EXCEPT !["B"] = s3_current.ops \cap AnnOps]
       /\ w_retired' = [w_retired EXCEPT !["B"] = s3_current.retired]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_pc, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 2. WAL Ingest (Kura::ingest_with_permit engine.rs:935-1089, Catalog::publish_wal catalog.rs:1037-1226)
\* ---------------------------------------------------------------------------

\* Upload WAL via put_if_absent after registering InFlightUploadGuard (engine.rs:1013-1027)
WalUploadSteps(w, r) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ r \in WalRuns \ used_runs
    /\ uploads < MaxUploads
    /\ uploads' = uploads + 1
    /\ s3_runs' = s3_runs \cup {r}
    /\ used_runs' = used_runs \cup {r}
    /\ w_pc' = [w_pc EXCEPT ![w] = "wal_uploaded"]
    /\ w_cur_run' = [w_cur_run EXCEPT ![w] = r]
    /\ w_inflight' = [w_inflight EXCEPT ![w] = {r}]
    /\ UNCHANGED <<
        comp_vars, s3_anns, s3_current, delayed_puts, ann_payload, grace_gen,
        w_state, view_vars, w_compact_inputs, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

WalUpload(w, r) == WalUploadSteps(w, r) /\ UNCHANGED run_payload

\* A client re-send: WAL batch r also carries every span of an earlier batch r0 (regrouped retry
\* or late duplicate, issue #9). The engine stores both copies; reads and compaction keep one.
WalResendUpload(w, r, r0) ==
    /\ r0 \in used_runs \cap WalRuns
    /\ Pii \notin run_payload[r0]
    /\ WalUploadSteps(w, r)
    /\ run_payload' = [run_payload EXCEPT ![r] = @ \cup run_payload[r0]]

\* publish_wal If-Match CAS succeeds synchronously (catalog.rs:1112-1121)
WalPutSuccess(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ ~CompHoldsGate(w)
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ LET r == w_cur_run[w]
           new_gen == w_gen[w] + 1
           next == ApplyWal(PruneCur(s3_current, w), r, new_gen, w)
       IN
       /\ s3_current' = next
       /\ w_etag' = [w_etag EXCEPT ![w] = next.etag]
       /\ w_gen' = [w_gen EXCEPT ![w] = new_gen]
       /\ w_live' = [w_live EXCEPT ![w] = next.live]
       /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
       /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
       /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
       /\ acked_payloads' = acked_payloads \cup run_payload[r]
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, w_anns, w_ops, w_retired, w_compact_inputs, w_rw, w_gc_candidates,
        reader_vars, replica_vars,
        expired_payloads, new_ghosts, lost_resp_count, fenced_deleted_obj
       >>

\* publish_wal If-Match CAS lands on S3, then HTTP response times out (catalog.rs:1172-1177)
WalPutLostResponse(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ ~CompHoldsGate(w)
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ s3_current' = ApplyWal(PruneCur(s3_current, w), w_cur_run[w], w_gen[w] + 1, w)
    /\ w_pc' = [w_pc EXCEPT ![w] = "wal_put_ambig"]
    /\ lost_resp_count' = lost_resp_count + 1
    /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_deleted_obj
       >>

\* publish_wal If-Match CAS times out BEFORE reaching S3; PUT stays in flight (catalog.rs:1172-1177)
WalPutDelayedTimeout(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ ~CompHoldsGate(w)
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ LET p == [writer |-> w, expected_etag |-> w_etag[w], target_gen |-> w_gen[w] + 1,
                 kind |-> "wal", run |-> w_cur_run[w], rw |-> NoRw]
       IN delayed_puts' = delayed_puts \cup {p}
    /\ w_pc' = [w_pc EXCEPT ![w] = "wal_put_ambig"]
    /\ lost_resp_count' = lost_resp_count + 1
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_mutated_cur, fenced_deleted_obj
       >>

\* publish_wal If-Match CAS receives 412 PreconditionFailed (catalog.rs:1122-1125)
WalPut412(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ ~CompHoldsGate(w)
    /\ w_etag[w] /= s3_current.etag
    /\ w_pc' = [w_pc EXCEPT ![w] = "wal_put_412"]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* publish_wal's put_if_match got 409 Conflict on every one of its CONFLICT_ATTEMPTS requests
\* (store.rs:515-535) and returned an error (store.rs:793-801), so publish_wal takes its ambiguous
\* Err(orig_err) arm (catalog.rs:1172-1220). Nothing reached S3 and no request is in flight.
WalPutConflict(w) ==
    /\ ConflictAnswers
    /\ w_state[w] = "active"
    /\ w_pc[w] = "wal_uploaded"
    /\ ~CompHoldsGate(w)
    /\ lost_resp_count < MaxLostResp
    /\ w_pc' = [w_pc EXCEPT ![w] = "wal_put_ambig"]
    /\ lost_resp_count' = lost_resp_count + 1
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_mutated_cur, fenced_deleted_obj
       >>

\* reconcile_current inside publish_wal (catalog.rs:989-1030, 1122-1220)
\* Always checks fence_nonce FIRST (catalog.rs:1006-1015). On FencedOut, returns Uncertain
\* so a fenced writer never issues S3 DELETEs (catalog.rs:1155-1163, 1208-1212; engine.rs:1073-1076).
WalReconcile(w) ==
    /\ w_pc[w] \in {"wal_put_ambig", "wal_put_412"}
    /\ LET r == w_cur_run[w]
           present == r \in s3_current.live
       IN
       IF s3_current.nonce /= w THEN
           \* CommittedThenFenced (catalog.rs:1140-1148, 1191-1199) or FencedOut -> Uncertain
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
           /\ acked_payloads' = IF present THEN acked_payloads \cup run_payload[r] ELSE acked_payloads
           /\ UNCHANGED view_vars
       ELSE IF present THEN
           \* Committed (catalog.rs:1127-1139, 1178-1190)
           /\ AdoptView(w)
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
           /\ acked_payloads' = acked_payloads \cup run_payload[r]
           /\ UNCHANGED <<w_state>>
       ELSE IF s3_current.etag /= w_etag[w] THEN
           \* SameOwnerAdvanced -> adopt & retry CAS (catalog.rs:1149-1154, 1200-1207)
           /\ AdoptView(w)
           /\ w_pc' = [w_pc EXCEPT ![w] = "wal_uploaded"]
           /\ UNCHANGED <<w_state, w_cur_run, w_inflight, acked_payloads>>
       ELSE
           \* UnchangedAtExpectedEtag -> Uncertain, keeps WAL intact (catalog.rs:1164-1168, 1213-1218)
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
           /\ UNCHANGED <<w_state, view_vars, acked_payloads>>
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_compact_inputs, w_rw, w_gc_candidates, reader_vars, replica_vars,
        expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* reconcile_current GET itself fails transiently -> Uncertain (catalog.rs:1213-1218)
WalReconcileTransientFail(w) ==
    /\ w_pc[w] = "wal_put_ambig"
    /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
    /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
    /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_compact_inputs, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 3. Delayed Network Delivery of In-Flight Conditional PUTs (RunIo::put_if_match, store.rs:496-505, 553-568)
\* ---------------------------------------------------------------------------
DeliverDelayedPut(p) ==
    /\ p \in delayed_puts
    /\ IF p.expected_etag = s3_current.etag /\ s3_current.etag < MaxEtag THEN
           /\ s3_current' = IF p.kind = "wal"
                               THEN ApplyWal(s3_current, p.run, p.target_gen, p.writer)
                               ELSE IF p.kind = "zm"
                               THEN ApplyZm(s3_current, p.target_gen, p.writer)
                               ELSE ApplyRw(s3_current, p.rw, p.target_gen, p.writer)
           /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= p.writer)
           /\ expired_payloads' = ExpiredAfter(p.rw)
           /\ gdpr_removed' = GdprRemovedAfter(p.rw)
       ELSE
           /\ UNCHANGED <<s3_current, fenced_mutated_cur, expired_payloads, gdpr_removed>>
    /\ delayed_puts' = delayed_puts \ {p}
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_pc, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, acked_anns, gdpr_acked, gdpr_licensed, lost_resp_count, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 4. Compaction (compact_one_batch engine.rs:2332-2513, Catalog::publish_compaction catalog.rs:1271-1428)
\* Compaction drops row copies superseded by a newer copy of the same (trace_id, span_id) in any
\* live run (dedup.rs). Partial drops only change what the output run holds (payload level: the
\* output still covers its inputs). When every row is dropped the compaction uploads nothing and
\* publishes NO output (CompactDropAll): w_cur_run then holds the CAS's op id, a fresh unused
\* CompactRuns symbol that never reaches storage, recorded in CURRENT.recent_ops (catalog.rs).
\* ---------------------------------------------------------------------------
CompactUpload(w, inputs) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ CompactLockFree(w)
    /\ FreshRunAvail
    /\ inputs \subseteq (w_live[w] \cap WalRuns)
    /\ inputs /= {}
    /\ inputs \subseteq s3_runs
    /\ LET c == FreshRun IN
       /\ s3_runs' = s3_runs \cup {c}
       /\ used_runs' = used_runs \cup {c}
       /\ run_payload' = [run_payload EXCEPT ![c] = CoveredPayloads(inputs)]
       /\ w_cur_run' = [w_cur_run EXCEPT ![w] = c]
       /\ w_inflight' = [w_inflight EXCEPT ![w] = {c}]
    /\ w_pc' = [w_pc EXCEPT ![w] = "compact_uploaded"]
    /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = inputs]
    /\ UNCHANGED <<
        comp_vars, uploads,
        s3_anns, s3_current, delayed_puts, ann_payload, grace_gen,
        w_state, view_vars, w_rw, w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* Every input row has a winning copy in another live run of the view: nothing to upload.
CompactDropAll(w, inputs) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ CompactLockFree(w)
    /\ FreshRunAvail
    /\ inputs \subseteq (w_live[w] \cap WalRuns)
    /\ inputs /= {}
    /\ inputs \subseteq s3_runs
    /\ CoveredPayloads(inputs) \subseteq CoveredPayloads(w_live[w] \ inputs)
    /\ LET op == FreshRun IN
       /\ used_runs' = used_runs \cup {op}
       /\ w_cur_run' = [w_cur_run EXCEPT ![w] = op]
    /\ w_pc' = [w_pc EXCEPT ![w] = "compact_uploaded"]
    /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = inputs]
    /\ UNCHANGED <<
        comp_vars, uploads, s3_runs, run_payload, w_inflight,
        s3_anns, s3_current, delayed_puts, ann_payload, grace_gen,
        w_state, view_vars, w_rw, w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* Output runs of the in-flight compaction: {} for CompactDropAll (its op id has no payload; every
\* uploaded compaction output covers at least one WAL payload).
CompactOut(c) == IF run_payload[c] = {} THEN {} ELSE {c}

\* publish_compaction next manifest (catalog.rs:1308-1345) landing on S3. A zero-output CAS also
\* records its op id in recent_ops.
ApplyCompact(cur, w, c, inputs, g) ==
    [cur EXCEPT !.etag = cur.etag + 1, !.gen = g, !.nonce = w,
                !.live = (cur.live \ inputs) \cup CompactOut(c),
                !.retired = cur.retired \cup { [run |-> r, gen |-> g] : r \in inputs },
                !.ops = IF CompactOut(c) = {} THEN cur.ops \cup {c} ELSE cur.ops]

CompactPutSuccess(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "compact_uploaded"
    /\ w_compact_inputs[w] \subseteq w_live[w]
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ LET c == w_cur_run[w]
           inputs == w_compact_inputs[w]
           new_gen == w_gen[w] + 1
           next == ApplyCompact(PruneCur(s3_current, w), w, c, inputs, new_gen)
       IN
       /\ s3_current' = next
       /\ w_etag' = [w_etag EXCEPT ![w] = next.etag]
       /\ w_gen' = [w_gen EXCEPT ![w] = new_gen]
       /\ w_live' = [w_live EXCEPT ![w] = next.live]
       /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup { [run |-> r, gen |-> new_gen] : r \in inputs }]
       /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
       /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
       /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = {}]
       /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, w_anns, w_ops, w_rw, w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_deleted_obj
       >>

CompactPutLostResponse(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "compact_uploaded"
    /\ w_compact_inputs[w] \subseteq w_live[w]
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ s3_current' = ApplyCompact(PruneCur(s3_current, w), w, w_cur_run[w], w_compact_inputs[w], w_gen[w] + 1)
    /\ w_pc' = [w_pc EXCEPT ![w] = "compact_put_ambig"]
    /\ lost_resp_count' = lost_resp_count + 1
    /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_deleted_obj
       >>

\* publish_compaction If-Match PUT fails with a transport error and never reaches S3, or gets
\* 409 Conflict on all CONFLICT_ATTEMPTS requests (store.rs:515-535, 793-801): the Err(orig_err)
\* arm, catalog.rs:1392. The PUT is not modelled as landing later.
CompactPutFailed(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "compact_uploaded"
    /\ lost_resp_count < MaxLostResp
    /\ w_pc' = [w_pc EXCEPT ![w] = "compact_put_ambig"]
    /\ lost_resp_count' = lost_resp_count + 1
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_mutated_cur, fenced_deleted_obj
       >>

CompactPut412(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "compact_uploaded"
    /\ w_etag[w] /= s3_current.etag
    /\ w_pc' = [w_pc EXCEPT ![w] = "compact_put_ambig"]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* publish_compaction reconcile paths (catalog.rs:1347-1423). `present` is the Rust closure: an
\* output run is live, or (zero outputs) our op id is in recent_ops and every input is gone. On
\* Committed, install_view(manifest, retired_keys) retires the inputs locally at the live
\* generation even if they are still live (catalog.rs:474-482), so `present` must never be vacuous.
CompactReconcile(w) ==
    /\ w_pc[w] = "compact_put_ambig"
    /\ LET c == w_cur_run[w]
           inputs == w_compact_inputs[w]
           present == IF CompactOut(c) = {}
                      THEN c \in s3_current.ops /\ inputs \cap s3_current.live = {}
                      ELSE c \in s3_current.live
       IN
       IF s3_current.nonce /= w THEN
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = {}]
           /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
           /\ UNCHANGED view_vars
       ELSE IF present THEN
           /\ w_etag' = [w_etag EXCEPT ![w] = s3_current.etag]
           /\ w_gen' = [w_gen EXCEPT ![w] = s3_current.gen]
           /\ w_live' = [w_live EXCEPT ![w] = s3_current.live]
           /\ w_anns' = [w_anns EXCEPT ![w] = s3_current.anns]
           /\ w_ops' = [w_ops EXCEPT ![w] = s3_current.ops \cap AnnOps]
           /\ w_retired' = [w_retired EXCEPT ![w] = LET adopted == w_retired[w] \cup s3_current.retired
                                IN adopted \cup { [run |-> r, gen |-> s3_current.gen] :
                                                   r \in inputs \ { b.run : b \in adopted } }]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = {}]
           /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
           /\ UNCHANGED <<w_state>>
       ELSE IF s3_current.etag /= w_etag[w] /\ w_compact_inputs[w] \subseteq s3_current.live THEN
           /\ AdoptView(w)
           /\ w_pc' = [w_pc EXCEPT ![w] = "compact_uploaded"]
           /\ UNCHANGED <<w_state, w_cur_run, w_compact_inputs, w_inflight>>
       ELSE
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_cur_run' = [w_cur_run EXCEPT ![w] = None]
           /\ w_compact_inputs' = [w_compact_inputs EXCEPT ![w] = {}]
           /\ w_inflight' = [w_inflight EXCEPT ![w] = {}]
           /\ UNCHANGED <<w_state, view_vars>>
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_rw, w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 5. Retention Expiry without rewrite (Catalog::expire_runs_older_than, catalog.rs:826-953;
\*    called from run_content_retention when keep_errors = keep_annotated = false, engine.rs:2567-2585)
\* ---------------------------------------------------------------------------
ExpireRun(w, r) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ CompactLockFree(w)
    /\ r \in w_live[w]
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ LET new_gen == w_gen[w] + 1
           ret == {[run |-> r, gen |-> new_gen]}
           base == PruneCur(s3_current, w)
           next == [base EXCEPT !.etag = base.etag + 1, !.gen = new_gen, !.nonce = w,
                                !.live = base.live \ {r},
                                !.retired = base.retired \cup ret]
       IN
       /\ s3_current' = next
       /\ w_etag' = [w_etag EXCEPT ![w] = next.etag]
       /\ w_gen' = [w_gen EXCEPT ![w] = new_gen]
       /\ w_live' = [w_live EXCEPT ![w] = next.live]
       /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup ret]
       \* A payload with another copy in a live run (a re-send) is not expired by this step.
       /\ expired_payloads' = expired_payloads \cup (run_payload[r] \ CoveredPayloads(next.live))
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, w_anns, w_ops, w_pc, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, new_ghosts, lost_resp_count, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 6. Annotation batches, annotation compaction, GDPR delete, content-aware retention rewrite.
\*    Upload steps register InFlightUploadGuard and put_if_absent the new objects; the shared
\*    Rw* steps below model the CAS of publish_annotations and replace_runs_and_annotations.
\* ---------------------------------------------------------------------------

\* Kura::add_annotations: upload `annotations/{ulid}.kannot` (engine.rs:1536-1543)
\* Environment assumption: once a GDPR delete of the subject was acknowledged, the client does not
\* submit the subject's annotation batch again (that would be new data, which no delete blocks).
\* Uploads that started before the ack, and their delayed PUTs, are all still modelled.
\* `?skip_missing=true` (Kura::add_annotations_skip_missing, annotation_check.rs) enforces this
\* assumption on the server for clients that ask: under compact_lock, held from before it pins the
\* view until publish_annotations returns, it drops every item whose target has no live span. That
\* only removes items from the batch and serialises the step with compact_annotations, GDPR deletes
\* and retention on the same writer, i.e. a subset of the behaviours AnnUpload already allows. It
\* also publishes only onto the generation it checked targets on, which adds one abort step
\* (RwAnnAbort); a new check-and-publish round after that abort is a new AnnUpload.
AnnUpload(w, k) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ k = PiiAnnOp => PiiAnnOp \notin gdpr_acked
    /\ FreshAnnAvail
    /\ uploads < MaxUploads
    /\ uploads' = uploads + 1
    /\ LET a == FreshAnn IN
       /\ s3_anns' = s3_anns \cup {a}
       /\ used_runs' = used_runs \cup {a}
       /\ ann_payload' = [ann_payload EXCEPT ![a] = {k}]
       /\ w_inflight' = [w_inflight EXCEPT ![w] = {a}]
       /\ w_rw' = [w_rw EXCEPT ![w] = [NoRw EXCEPT !.kind = "ann", !.na = {a}, !.op = k, !.sgen = w_gen[w]]]
    /\ w_pc' = [w_pc EXCEPT ![w] = "rw_uploaded"]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_current, delayed_puts, run_payload, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_gc_candidates,
        reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* compact_lock (engine.rs:1746, 2341, 2525, 2563) is held by the main process while it runs WAL
\* compaction, a GDPR delete (including its immediate reclaim and the zero-match fence) or a content
\* retention rewrite, and by the annotation compaction process while it is not idle. A
\* `skip_missing` add_annotations (annotation_check.rs) also holds it; "ann" phases do not take it here,
\* a superset of the real interleavings.
RwPhases == {"rw_uploaded", "rw_put_ambig", "rw_put_412"}
MainHoldsCompactLock(w) ==
    \/ w_pc[w] \in {"compact_uploaded", "compact_put_ambig", "gdpr_reclaim", "zm_ambig", "zm_412", "zm_retry"}
    \/ w_pc[w] \in RwPhases /\ w_rw[w].kind \in {"gdpr", "retention"}
CompactLockFree(w) == ac_pc[w] = "idle"

\* Process-slot helpers: s = "m" is the main process (w_pc, w_rw, w_inflight), s = "c" the
\* annotation compaction process (ac_pc, ac_rw, ac_inflight).
PcOf(w, s) == IF s = "m" THEN w_pc[w] ELSE ac_pc[w]
RwOf(w, s) == IF s = "m" THEN w_rw[w] ELSE ac_rw[w]
SetPc(w, s, v) ==
    IF s = "m" THEN w_pc' = [w_pc EXCEPT ![w] = v] /\ ac_pc' = ac_pc
    ELSE ac_pc' = [ac_pc EXCEPT ![w] = v] /\ w_pc' = w_pc
SetRw(w, s, v) ==
    IF s = "m" THEN w_rw' = [w_rw EXCEPT ![w] = v] /\ ac_rw' = ac_rw
    ELSE ac_rw' = [ac_rw EXCEPT ![w] = v] /\ w_rw' = w_rw
SetInfl(w, s, v) ==
    IF s = "m" THEN w_inflight' = [w_inflight EXCEPT ![w] = v] /\ ac_inflight' = ac_inflight
    ELSE ac_inflight' = [ac_inflight EXCEPT ![w] = v] /\ w_inflight' = w_inflight
slot_rw_vars == <<w_rw, ac_rw, w_inflight, ac_inflight>>

\* compact_annotations: merge >= 2 live batches into one (engine.rs:2517-2552), on the writer's
\* annotation compaction process. R models the batches in the compaction snapshot; batches that
\* add_annotations publishes after the snapshot (the main process may run AnnUpload / Rw* "ann"
\* steps between this step and the compaction CAS) are carried forward by
\* replace_runs_and_annotations (catalog.rs:1635-1661), because ApplyRw keeps cur.anns \ R.
AnnCompactUpload(w, R) ==
    /\ w_state[w] = "active"
    /\ ac_pc[w] = "idle"
    /\ ~MainHoldsCompactLock(w)
    /\ R \subseteq w_anns[w]
    /\ Cardinality(R) >= 2
    /\ FreshAnnAvail
    /\ FreshTokAvail
    /\ LET a == FreshAnn
           t == FreshTok
       IN
       /\ s3_anns' = s3_anns \cup {a}
       /\ used_runs' = used_runs \cup {a, t}
       /\ ann_payload' = [ann_payload EXCEPT ![a] = CoveredAnns(R)]
       /\ ac_inflight' = [ac_inflight EXCEPT ![w] = {a}]
       /\ ac_rw' = [ac_rw EXCEPT ![w] = [NoRw EXCEPT !.kind = "acompact", !.ra = R, !.na = {a}, !.tok = t]]
    /\ ac_pc' = [ac_pc EXCEPT ![w] = "rw_uploaded"]
    /\ UNCHANGED <<
        uploads,
        s3_runs, s3_current, delayed_puts, run_payload, grace_gen,
        w_state, view_vars, w_pc, w_rw, w_inflight, w_cur_run, w_compact_inputs, w_gc_candidates,
        reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* Kura::delete_data scan + uploads (engine.rs:1748-1998): every live run holding the subject's
\* spans is rewritten without them (dropped if nothing survives); if any live annotation targets
\* the subject, ALL annotation batches are replaced by one batch of the survivors (engine.rs:1913-1961).
\* The zero-match path (engine.rs:1963-1979) is the fencing CAS in section 6b.
GdprUpload(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ CompactLockFree(w)
    /\ FreshTokAvail
    /\ LET rr == { r \in w_live[w] : Pii \in run_payload[r] }
           kept_runs == CoveredPayloads(rr) \ {Pii}
           hit_anns == \E a \in w_anns[w] : PiiAnnOp \in ann_payload[a]
           ra == IF hit_anns THEN w_anns[w] ELSE {}
           kept_anns == CoveredAnns(ra) \ {PiiAnnOp}
           need_run == kept_runs /= {}
           need_ann == kept_anns /= {}
           n == FreshRun
           a == FreshAnn
           t == FreshTok
           nr == IF need_run THEN {n} ELSE {}
           na == IF need_ann THEN {a} ELSE {}
           drop == (IF rr /= {} THEN {Pii} ELSE {}) \cup (IF hit_anns THEN {PiiAnnOp} ELSE {})
       IN
       /\ drop /= {}
       /\ need_run => FreshRunAvail
       /\ need_ann => FreshAnnAvail
       /\ s3_runs' = s3_runs \cup nr
       /\ s3_anns' = s3_anns \cup na
       /\ used_runs' = used_runs \cup nr \cup na \cup {t}
       /\ run_payload' = IF need_run THEN [run_payload EXCEPT ![n] = kept_runs] ELSE run_payload
       /\ ann_payload' = IF need_ann THEN [ann_payload EXCEPT ![a] = kept_anns] ELSE ann_payload
       /\ w_inflight' = [w_inflight EXCEPT ![w] = nr \cup na]
       /\ w_rw' = [w_rw EXCEPT ![w] = [kind |-> "gdpr", rr |-> rr, nr |-> nr, ra |-> ra, na |-> na,
                                         revoke |-> TRUE, strict |-> TRUE, sgen |-> w_gen[w],
                                         tok |-> t, op |-> None, drop |-> drop]]
    /\ w_pc' = [w_pc EXCEPT ![w] = "rw_uploaded"]
    /\ UNCHANGED <<
        uploads,
        s3_current, delayed_puts, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_gc_candidates, comp_vars,
        reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* run_content_retention rewrite (engine.rs:2587-2803): every expired run in R loses the spans
\* retention does not protect; the survivors of all of them go into one new compacted run.
RetentionUpload(w, R) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ CompactLockFree(w)
    /\ R \subseteq w_live[w]
    /\ R /= {}
    /\ \A r \in R : run_payload[r] \ RetainPayloads /= {}
    /\ FreshTokAvail
    /\ LET kept == CoveredPayloads(R) \cap RetainPayloads
           n == FreshRun
           t == FreshTok
           nr == IF kept /= {} THEN {n} ELSE {}
       IN
       /\ kept /= {} => FreshRunAvail
       /\ s3_runs' = s3_runs \cup nr
       /\ used_runs' = used_runs \cup nr \cup {t}
       /\ run_payload' = IF kept /= {} THEN [run_payload EXCEPT ![n] = kept] ELSE run_payload
       /\ w_inflight' = [w_inflight EXCEPT ![w] = nr]
       /\ w_rw' = [w_rw EXCEPT ![w] = [kind |-> "retention", rr |-> R, nr |-> nr, ra |-> {}, na |-> {},
                                         revoke |-> FALSE, strict |-> TRUE, sgen |-> w_gen[w],
                                         tok |-> t, op |-> None,
                                         drop |-> CoveredPayloads(R) \ kept \ CoveredPayloads(w_live[w] \ R)]]
    /\ w_pc' = [w_pc EXCEPT ![w] = "rw_uploaded"]
    /\ UNCHANGED <<
        uploads,
        s3_anns, s3_current, delayed_puts, ann_payload, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_gc_candidates, comp_vars,
        reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* The Rw* steps below take a process slot s: "m" for add_annotations / GDPR delete / content
\* retention (main process), "c" for compact_annotations (annotation compaction process).
\*
\* Checks made under publish_gate before building the next manifest:
\*   publish_annotations: idempotency key already in recent_ops (catalog.rs:1465-1467)
\*   replace_runs_and_annotations: strict generation (catalog.rs:1585-1592) and replaced runs /
\*   annotation batches still live (catalog.rs:1595-1608)
RwPrecheckOK(w, s) ==
    LET rw == RwOf(w, s) IN
    IF rw.kind = "ann" THEN rw.op \notin w_ops[w]
    ELSE /\ (rw.strict => w_gen[w] = rw.sgen)
         /\ rw.rr \subseteq w_live[w]
         /\ rw.ra \subseteq w_anns[w]

RwIdle(w, s) ==
    /\ SetPc(w, s, "idle")
    /\ SetRw(w, s, NoRw)
    /\ SetInfl(w, s, {})

\* What a GDPR delete's ack promises, beyond the data its CAS removed (rw.drop): subject data whose
\* upload already finished (its ingest or add_annotations returned, so it is in no
\* InFlightUploadGuard) is not live and never becomes live, because the delete's CAS advanced the
\* ETag past every delayed PUT. Data still being ingested may legitimately commit after the ack.
\* Shared by the zero-match ack (ZmPutSuccess, ZmReconcile) and the non-zero ack (GdprAckedAfter).
ZmAck ==
    (IF PiiRun \in used_runs /\ \A o \in Writers : PiiRun \notin InflAll(o) THEN {Pii} ELSE {})
    \cup (IF \E a \in AnnRuns \cap used_runs :
               /\ PiiAnnOp \in ann_payload[a]
               /\ \A o \in Writers : a \notin InflAll(o)
          THEN {PiiAnnOp} ELSE {})

\* Ghost bookkeeping when the caller of a non-zero GDPR delete receives Ok while its writer still
\* owns CURRENT: the removed data plus ZmAck (mixed live annotation + delayed WAL PUT cases).
GdprAckedAfter(rw) == IF rw.kind = "gdpr" THEN gdpr_acked \cup rw.drop \cup ZmAck ELSE gdpr_acked
\* After a CommittedThenFenced reconcile another writer may already have committed new subject data
\* after our CAS landed, so only the data our CAS removed is promised.
GdprAckedFencedAfter(rw) == IF rw.kind = "gdpr" THEN gdpr_acked \cup rw.drop ELSE gdpr_acked

\* Precheck fails:
\*   "ann": Ok((gen, false)) -> add_annotations deletes its unused upload (engine.rs:1565-1568)
\*   "gdpr"/"retention": ManifestConflict while not fenced -> delete uploads, rescan
\*                       (engine.rs:2031-2041, 2829-2835)
\*   "acompact": ManifestConflict propagates with `?` (engine.rs:2547-2549), upload left for GC
RwPrecheckFail(w, s) ==
    /\ w_state[w] = "active"
    /\ PcOf(w, s) = "rw_uploaded"
    /\ GateFree(w, s)
    /\ ~RwPrecheckOK(w, s)
    /\ LET rw == RwOf(w, s) IN
       /\ IF rw.kind \in {"ann", "gdpr", "retention"}
             THEN CleanupUploads(w, rw.nr \cup rw.na)
             ELSE UNCHANGED <<s3_runs, s3_anns, fenced_deleted_obj>>
       /\ acked_anns' = AckedAnnsAfter(rw)
    /\ RwIdle(w, s)
    /\ UNCHANGED <<
        s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_gc_candidates,
        reader_vars, replica_vars,
        acked_payloads, expired_payloads, gdpr_removed, gdpr_acked, gdpr_licensed,
        lost_resp_count, fenced_mutated_cur
       >>

\* `?skip_missing=true` publishes with a strict generation (Catalog::publish_annotations_at(..,
\* Some(g)), catalog.rs:1468-1473): when the writer's view is no longer at generation g (another
\* publish of this writer, or a same-owner-advanced reconcile that looped back to rw_uploaded) it
\* answers ManifestConflict before any PUT, after the idempotency check. The caller, still owning
\* CURRENT, deletes its upload (engine.rs:1552-1557) and re-checks its targets on the new view; a
\* fenced writer deletes nothing. sgen is the writer's generation when the batch was checked and
\* uploaded (AnnUpload). Any "ann" publish may take this step, without an ack, once the view moved
\* past sgen: strict publishes must, plain ones in the model may (a superset; the plain path's
\* other unfenced ManifestConflict, two same-owner-advanced rounds, deletes the same unpublished
\* upload; 412 with CURRENT unchanged is unreachable here). rw_uploaded is reached only before the
\* first PUT or after a reconcile that saw the ETag move without our batch, so no delayed PUT of
\* the batch can still land.
RwAnnAbort(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "rw_uploaded"
    /\ w_rw[w].kind = "ann"
    /\ w_rw[w].op \notin w_ops[w]
    /\ w_gen[w] /= w_rw[w].sgen
    /\ GateFree(w, "m")
    /\ CleanupUploads(w, w_rw[w].na)
    /\ RwIdle(w, "m")
    /\ UNCHANGED <<
        s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_gc_candidates,
        reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur
       >>

\* CAS succeeds synchronously (catalog.rs:1489-1496, 1680-1686). GDPR delete then runs
\* reclaim_revoked_immediately (engine.rs:2019-2020).
RwPutSuccess(w, s) ==
    /\ w_state[w] = "active"
    /\ PcOf(w, s) = "rw_uploaded"
    /\ GateFree(w, s)
    /\ RwPrecheckOK(w, s)
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ LET rw == RwOf(w, s)
           g == w_gen[w] + 1
           next == ApplyRw(PruneCur(s3_current, w), rw, g, w)
       IN
       /\ s3_current' = next
       /\ w_etag' = [w_etag EXCEPT ![w] = next.etag]
       /\ w_gen' = [w_gen EXCEPT ![w] = g]
       /\ w_live' = [w_live EXCEPT ![w] = next.live]
       /\ w_anns' = [w_anns EXCEPT ![w] = next.anns]
       /\ w_ops' = [w_ops EXCEPT ![w] = next.ops \cap AnnOps]
       /\ w_retired' = [w_retired EXCEPT ![w] = w_retired[w] \cup { [run |-> x, gen |-> g] : x \in rw.rr \cup rw.ra }]
       /\ SetPc(w, s, IF rw.kind = "gdpr" THEN "gdpr_reclaim" ELSE "idle")
       /\ SetRw(w, s, NoRw)
       /\ SetInfl(w, s, {})
       /\ expired_payloads' = ExpiredAfter(rw)
       /\ gdpr_removed' = GdprRemovedAfter(rw)
       /\ gdpr_acked' = GdprAckedAfter(rw)
       /\ acked_anns' = AckedAnnsAfter(rw)
       /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, w_cur_run, w_compact_inputs, w_gc_candidates,
        reader_vars, replica_vars,
        acked_payloads, gdpr_licensed, lost_resp_count, fenced_deleted_obj
       >>

\* CAS lands on S3, then the response is lost (catalog.rs:1523, 1715)
RwPutLostResponse(w, s) ==
    /\ w_state[w] = "active"
    /\ PcOf(w, s) = "rw_uploaded"
    /\ GateFree(w, s)
    /\ RwPrecheckOK(w, s)
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ LET rw == RwOf(w, s) IN
       /\ s3_current' = ApplyRw(PruneCur(s3_current, w), rw, w_gen[w] + 1, w)
       /\ expired_payloads' = ExpiredAfter(rw)
       /\ gdpr_removed' = GdprRemovedAfter(rw)
    /\ SetPc(w, s, "rw_put_ambig")
    /\ lost_resp_count' = lost_resp_count + 1
    /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, slot_rw_vars,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, acked_anns, gdpr_acked, gdpr_licensed, fenced_deleted_obj
       >>

\* CAS times out before reaching S3 and stays in flight (catalog.rs:1523, 1715)
RwPutDelayed(w, s) ==
    /\ w_state[w] = "active"
    /\ PcOf(w, s) = "rw_uploaded"
    /\ GateFree(w, s)
    /\ RwPrecheckOK(w, s)
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ LET p == [writer |-> w, expected_etag |-> w_etag[w], target_gen |-> w_gen[w] + 1,
                 kind |-> "rw", run |-> None, rw |-> RwOf(w, s)]
       IN delayed_puts' = delayed_puts \cup {p}
    /\ SetPc(w, s, "rw_put_ambig")
    /\ lost_resp_count' = lost_resp_count + 1
    /\ UNCHANGED <<
        s3_runs, s3_anns, s3_current, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, slot_rw_vars,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_mutated_cur, fenced_deleted_obj
       >>

\* CAS receives 412 PreconditionFailed (catalog.rs:1497, 1687)
RwPut412(w, s) ==
    /\ w_state[w] = "active"
    /\ PcOf(w, s) = "rw_uploaded"
    /\ GateFree(w, s)
    /\ RwPrecheckOK(w, s)
    /\ w_etag[w] /= s3_current.etag
    /\ SetPc(w, s, "rw_put_412")
    /\ UNCHANGED <<
        s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, slot_rw_vars,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* 409 Conflict on all CONFLICT_ATTEMPTS requests (store.rs:515-535, 793-801): the ambiguous
\* Err(orig_err) arm (catalog.rs:1523, 1715). Nothing reached S3 and no request is in flight.
RwPutConflict(w, s) ==
    /\ ConflictAnswers
    /\ w_state[w] = "active"
    /\ PcOf(w, s) = "rw_uploaded"
    /\ GateFree(w, s)
    /\ RwPrecheckOK(w, s)
    /\ lost_resp_count < MaxLostResp
    /\ SetPc(w, s, "rw_put_ambig")
    /\ lost_resp_count' = lost_resp_count + 1
    /\ UNCHANGED <<
        s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, slot_rw_vars,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_mutated_cur, fenced_deleted_obj
       >>

\* change_present closures: annotation op_id OR batch id (catalog.rs:1484-1487); unique
\* rewrite op_id (catalog.rs:1676-1678).
RwPresent(w, s) ==
    LET rw == RwOf(w, s) IN
    IF rw.kind = "ann" THEN rw.op \in s3_current.ops \/ rw.na \subseteq s3_current.anns
    ELSE rw.tok \in s3_current.ops

\* reconcile_current for publish_annotations (catalog.rs:1497-1551) and
\* replace_runs_and_annotations (catalog.rs:1687-1745), plus the callers' cleanup rules.
RwReconcile(w, s) ==
    /\ PcOf(w, s) \in {"rw_put_ambig", "rw_put_412"}
    /\ LET rw == RwOf(w, s)
           present == RwPresent(w, s)
       IN
       IF s3_current.nonce /= w THEN
           \* CommittedThenFenced -> Ok (catalog.rs:1507-1509, 1699-1701) or FencedOut -> Err.
           \* Fenced: no cleanup (engine.rs:2031 `!is_fenced_out()`, 2823), no immediate reclaim
           \* (catalog.rs:1770-1772).
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ RwIdle(w, s)
           /\ gdpr_acked' = IF present THEN GdprAckedFencedAfter(rw) ELSE gdpr_acked
           /\ acked_anns' = IF present THEN AckedAnnsAfter(rw) ELSE acked_anns
           /\ UNCHANGED <<view_vars, s3_runs, s3_anns, fenced_deleted_obj>>
       ELSE IF present THEN
           \* Committed (catalog.rs:1499-1506, 1692-1698). For "ann", used = our batch id is live;
           \* if not, add_annotations deletes the unused upload (engine.rs:1552-1568).
           /\ AdoptView(w)
           /\ IF rw.kind = "ann" /\ ~(rw.na \subseteq s3_current.anns)
                 THEN CleanupUploads(w, rw.na)
                 ELSE UNCHANGED <<s3_runs, s3_anns, fenced_deleted_obj>>
           /\ SetPc(w, s, IF rw.kind = "gdpr" THEN "gdpr_reclaim" ELSE "idle")
           /\ SetRw(w, s, NoRw)
           /\ SetInfl(w, s, {})
           /\ gdpr_acked' = GdprAckedAfter(rw)
           /\ acked_anns' = AckedAnnsAfter(rw)
           /\ UNCHANGED <<w_state>>
       ELSE IF s3_current.etag /= w_etag[w] THEN
           \* SameOwnerAdvanced -> adopt, loop back to the prechecks (catalog.rs:1510-1515, 1702-1707)
           /\ AdoptView(w)
           /\ SetPc(w, s, "rw_uploaded")
           /\ UNCHANGED <<w_state, slot_rw_vars, s3_runs, s3_anns, fenced_deleted_obj, gdpr_acked, acked_anns>>
       ELSE
           \* UnchangedAtExpectedEtag: after 412 -> ManifestConflict (gdpr/retention clean up their
           \* uploads, engine.rs:2031-2041, 2829-2835); after a transport error -> orig_err, keep uploads.
           /\ IF PcOf(w, s) = "rw_put_412" /\ rw.kind \in {"gdpr", "retention"}
                 THEN CleanupUploads(w, rw.nr \cup rw.na)
                 ELSE UNCHANGED <<s3_runs, s3_anns, fenced_deleted_obj>>
           /\ RwIdle(w, s)
           /\ UNCHANGED <<w_state, view_vars, gdpr_acked, acked_anns>>
    /\ UNCHANGED <<
        s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_cur_run, w_compact_inputs, w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, gdpr_removed, gdpr_licensed, lost_resp_count, fenced_mutated_cur
       >>

\* reconcile_current GET fails -> Err(orig_err); uploads are kept (catalog.rs:1547-1549, 1741-1743)
RwReconcileTransientFail(w, s) ==
    /\ PcOf(w, s) = "rw_put_ambig"
    /\ RwIdle(w, s)
    /\ UNCHANGED <<
        s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_gc_candidates,
        reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* Catalog::reclaim_revoked_immediately (catalog.rs:1756-1825), called right after a GDPR delete
\* commits (engine.rs:2019-2020), still holding compact_lock. Matches the Rust scope exactly: it
\* targets the delete's replaced keys PLUS EVERY locally retired key (catalog.rs:1757-1766), so
\* non-revoked compaction inputs and retention-expired runs are deleted too; it skips the deletion
\* grace window, and only honours local reader pins (catalog.rs:1773-1792) and the local fenced
\* flag (catalog.rs:1770-1772). Deletes are best effort and never fail the delete.
\*
\* Scope of FencedWriterNeverMutatesOrDeletesLive for this step: every key it deletes is checked
\* against StrictProtected (live in CURRENT, or pinned by the new owner's readers), revoked or not;
\* the in-grace and replica clauses do not apply to any key it deletes (gdpr_licensed). Checking
\* non-revoked keys against the full OtherProtected FAILS on the real behaviour (10 states):
\* A expires w2 (retired, in grace, not revoked), A's GDPR delete rewrites w1 and commits, B takes
\* over, then A's reclaim (A has not noticed the takeover) deletes w2, which is still in grace in
\* B's CURRENT. DST seed 3 shows the same with a lagging replica. Restricting the reclaim to
\* revoked keys would need a Rust change in catalog.rs; see docs/FORMAL_VERIFICATION.md.
GdprReclaim(w) ==
    /\ w_pc[w] = "gdpr_reclaim"
    /\ IF w_state[w] = "active" THEN
           LET ready == { b \in w_retired[w] : BatchReadyForGdprPurge(w, b) }
               keys == { b.run : b \in ready }
           IN
           /\ s3_runs' = s3_runs \ keys
           /\ s3_anns' = s3_anns \ keys
           /\ w_retired' = [w_retired EXCEPT ![w] = @ \ ready]
           /\ gdpr_licensed' = gdpr_licensed \cup keys
           /\ fenced_deleted_obj' = (fenced_deleted_obj \/ (s3_current.nonce /= w /\ \E x \in keys : StrictProtected(w, x)))
       ELSE
           UNCHANGED <<s3_runs, s3_anns, w_retired, gdpr_licensed, fenced_deleted_obj>>
    /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<
        comp_vars, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, w_etag, w_gen, w_live, w_anns, w_ops, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, acked_anns, gdpr_removed, gdpr_acked,
        lost_resp_count, fenced_mutated_cur
       >>

\* ---------------------------------------------------------------------------
\* 6b. Zero-match GDPR delete (Kura::delete_data engine.rs:1963-1979 ->
\*     Catalog::fence_zero_match_delete catalog.rs:732-734 -> Catalog::fencing_cas catalog.rs:741-821)
\*     When the scan finds nothing to remove, the delete still advances CURRENT's generation and
\*     ETag with an If-Match CAS before it acks, so a WAL or annotation PUT that timed out earlier
\*     (its ingest already returned Uncertain) and still carries the old ETag can never land after
\*     the ack. The CAS keeps every other field, so it never prunes revoked_run_ids. On an
\*     ambiguous outcome it reconciles: same owner + generation >= target + exactly the scanned
\*     live runs and annotation batches = our CAS landed (ack); same owner moved on = adopt and,
\*     if the generation changed, rescan (modelled as ending the attempt; any later delete is a
\*     fresh Gdpr*/Zm* step); CURRENT unchanged at our ETag or another owner = error, no ack.
\* ---------------------------------------------------------------------------

\* The scan over the writer's view found no span or annotation of the subject (engine.rs:1963).
ZeroMatch(w) ==
    /\ ~\E r \in w_live[w] : Pii \in run_payload[r]
    /\ ~\E a \in w_anns[w] : PiiAnnOp \in ann_payload[a]

\* A zero-match ack promises ZmAck (section 6): subject data whose upload already finished is not
\* live and never becomes live.

\* A CAS attempt starts from idle after a zero-match scan, or from zm_retry after a same-owner
\* advance that kept the scanned generation (catalog.rs:751-757, 806-813). Model budget only: a
\* new zero-match delete spends one RwToks token, so it shares the per-behaviour bound on deletes
\* and rewrites (the code allocates no op id here; the token never enters CURRENT.recent_ops).
ZmAttempt(w) ==
    /\ w_state[w] = "active"
    /\ \/ w_pc[w] = "idle" /\ CompactLockFree(w) /\ ZeroMatch(w) /\ FreshTokAvail
       \/ w_pc[w] = "zm_retry"
ZmBudget(w) == used_runs' = IF w_pc[w] = "idle" THEN used_runs \cup {FreshTok} ELSE used_runs
ZmDesc(w) == [NoRw EXCEPT !.kind = "zero", !.sgen = IF w_pc[w] = "zm_retry" THEN w_rw[w].sgen ELSE w_gen[w]]

\* put_if_match stored (catalog.rs:775-780): install_view(next) and ack the delete.
ZmPutSuccess(w) ==
    /\ ZmAttempt(w)
    /\ ZmBudget(w)
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ LET next == ApplyZm(s3_current, w_gen[w] + 1, w) IN
       /\ s3_current' = next
       /\ w_etag' = [w_etag EXCEPT ![w] = next.etag]
       /\ w_gen' = [w_gen EXCEPT ![w] = next.gen]
    /\ gdpr_acked' = gdpr_acked \cup ZmAck
    /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
    /\ w_rw' = [w_rw EXCEPT ![w] = NoRw]
    /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, uploads, grace_gen,
        w_state, w_live, w_anns, w_ops, w_retired, w_cur_run, w_compact_inputs, w_inflight,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, acked_anns, gdpr_removed, gdpr_licensed,
        lost_resp_count, fenced_deleted_obj
       >>

\* The CAS lands, then the response is lost (catalog.rs:791-796).
ZmPutLostResponse(w) ==
    /\ ZmAttempt(w)
    /\ ZmBudget(w)
    /\ w_etag[w] = s3_current.etag
    /\ s3_current.etag < MaxEtag
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ s3_current' = ApplyZm(s3_current, w_gen[w] + 1, w)
    /\ w_pc' = [w_pc EXCEPT ![w] = "zm_ambig"]
    /\ w_rw' = [w_rw EXCEPT ![w] = ZmDesc(w)]
    /\ lost_resp_count' = lost_resp_count + 1
    /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_deleted_obj
       >>

\* The CAS times out before reaching S3 and stays in flight (catalog.rs:791-796).
ZmPutDelayed(w) ==
    /\ ZmAttempt(w)
    /\ ZmBudget(w)
    /\ w_gen[w] < MaxGen
    /\ lost_resp_count < MaxLostResp
    /\ LET p == [writer |-> w, expected_etag |-> w_etag[w], target_gen |-> w_gen[w] + 1,
                 kind |-> "zm", run |-> None, rw |-> NoRw]
       IN delayed_puts' = delayed_puts \cup {p}
    /\ w_pc' = [w_pc EXCEPT ![w] = "zm_ambig"]
    /\ w_rw' = [w_rw EXCEPT ![w] = ZmDesc(w)]
    /\ lost_resp_count' = lost_resp_count + 1
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, run_payload, ann_payload, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_mutated_cur, fenced_deleted_obj
       >>

\* The CAS receives 412 PreconditionFailed (catalog.rs:781-790).
ZmPut412(w) ==
    /\ ZmAttempt(w)
    /\ ZmBudget(w)
    /\ w_etag[w] /= s3_current.etag
    /\ w_pc' = [w_pc EXCEPT ![w] = "zm_412"]
    /\ w_rw' = [w_rw EXCEPT ![w] = ZmDesc(w)]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* 409 Conflict on all CONFLICT_ATTEMPTS requests (store.rs:515-535, 793-801): fencing_cas's
\* ambiguous Err(orig_err) arm (catalog.rs:791-796). Nothing reached S3 and nothing is in flight.
ZmPutConflict(w) ==
    /\ ConflictAnswers
    /\ ZmAttempt(w)
    /\ ZmBudget(w)
    /\ lost_resp_count < MaxLostResp
    /\ w_pc' = [w_pc EXCEPT ![w] = "zm_ambig"]
    /\ w_rw' = [w_rw EXCEPT ![w] = ZmDesc(w)]
    /\ lost_resp_count' = lost_resp_count + 1
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, fenced_mutated_cur, fenced_deleted_obj
       >>

\* change_present for the zero-match fence (catalog.rs:769-772): generation reached the target AND
\* CURRENT lists exactly the runs and annotation batches we scanned. Without the second clause,
\* any same-owner commit that reached the target generation (for example a delayed WAL PUT that
\* re-published the subject) would be mistaken for our fence.
ZmLanded(w) ==
    /\ s3_current.gen >= w_rw[w].sgen + 1
    /\ s3_current.live = w_live[w]
    /\ s3_current.anns = w_anns[w]

\* reconcile_current (catalog.rs:989-1030) and fencing_cas's handling of each outcome (catalog.rs:781-817).
ZmReconcile(w) ==
    /\ w_pc[w] \in {"zm_ambig", "zm_412"}
    /\ IF s3_current.nonce /= w THEN
           \* CommittedThenFenced or FencedOut -> Err, no ack (catalog.rs:814-816)
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_rw' = [w_rw EXCEPT ![w] = NoRw]
           /\ UNCHANGED <<view_vars, gdpr_acked>>
       ELSE IF ZmLanded(w) THEN
           \* Committed -> adopt and ack (catalog.rs:799-805)
           /\ AdoptView(w)
           /\ gdpr_acked' = gdpr_acked \cup ZmAck
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_rw' = [w_rw EXCEPT ![w] = NoRw]
           /\ UNCHANGED w_state
       ELSE IF s3_current.etag /= w_etag[w] THEN
           \* SameOwnerAdvanced -> adopt; rescan if the generation moved, else retry (catalog.rs:806-813)
           /\ AdoptView(w)
           /\ IF s3_current.gen /= w_rw[w].sgen
                 THEN /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
                      /\ w_rw' = [w_rw EXCEPT ![w] = NoRw]
                 ELSE /\ w_pc' = [w_pc EXCEPT ![w] = "zm_retry"]
                      /\ UNCHANGED w_rw
           /\ UNCHANGED <<w_state, gdpr_acked>>
       ELSE
           \* UnchangedAtExpectedEtag -> Err after 412 (catalog.rs:783-787) or orig_err after a
           \* transport error (catalog.rs:794): a delayed PUT may still land, so never ack.
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ w_rw' = [w_rw EXCEPT ![w] = NoRw]
           /\ UNCHANGED <<w_state, view_vars, gdpr_acked>>
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_cur_run, w_compact_inputs, w_inflight, w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, acked_anns, gdpr_removed, gdpr_licensed,
        lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* reconcile_current's GET fails -> Err, no ack (catalog.rs:782 `?`, 772).
ZmReconcileTransientFail(w) ==
    /\ w_pc[w] \in {"zm_ambig", "zm_412"}
    /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
    /\ w_rw' = [w_rw EXCEPT ![w] = NoRw]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* ---------------------------------------------------------------------------
\* 7. Safe Orphan GC over runs/ AND annotations/ (run_gc_and_retention engine.rs:2844-2942,
\*    verify_ownership_for_gc catalog.rs:688-718, confirm_gc_ownership_cas catalog.rs:722-725 ->
\*    fencing_cas(None) catalog.rs:741-821, which prunes retired entries and treats any same-owner
\*    CURRENT at generation >= target as committed)
\* ---------------------------------------------------------------------------
GcStartAndList(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "idle"
    /\ ~CompHoldsGate(w)
    /\ IF s3_current.nonce /= w THEN
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ UNCHANGED <<view_vars, w_pc, w_gc_candidates>>
       ELSE
           LET cands == S3Objs \ GcProtected(w)
           IN
           \* install_view only when the ETag changed (catalog.rs:712-716)
           /\ IF s3_current.etag /= w_etag[w] THEN AdoptView(w) ELSE UNCHANGED view_vars
           /\ IF cands = {} THEN
                  /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
                  /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = {}]
              ELSE
                  /\ w_pc' = [w_pc EXCEPT ![w] = "gc_listed"]
                  /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = cands]
           /\ UNCHANGED <<w_state>>
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_cur_run, w_compact_inputs, w_inflight, w_rw, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* After the fencing CAS, GC keeps the re-filtered candidates (engine.rs:2919-2925) and deletes them
\* one by one in later steps (GcDeleteCandidate), with no further ownership check.
GcFenced(w, filtered) ==
    /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = filtered]
    /\ w_pc' = [w_pc EXCEPT ![w] = IF filtered = {} THEN "idle" ELSE "gc_deleting"]

GcConfirmCas(w) ==
    /\ w_state[w] = "active"
    /\ w_pc[w] = "gc_listed"
    /\ ~CompHoldsGate(w)
    /\ IF w_etag[w] = s3_current.etag THEN
           /\ s3_current.etag < MaxEtag
           /\ w_gen[w] < MaxGen
           /\ LET new_etag == s3_current.etag + 1
                  new_gen == w_gen[w] + 1
                  filtered == w_gc_candidates[w] \ GcProtected(w)
              IN
              /\ s3_current' = [PruneCur(s3_current, w) EXCEPT !.etag = new_etag, !.gen = new_gen]
              /\ w_etag' = [w_etag EXCEPT ![w] = new_etag]
              /\ w_gen' = [w_gen EXCEPT ![w] = new_gen]
              /\ GcFenced(w, filtered)
              /\ fenced_mutated_cur' = (fenced_mutated_cur \/ s3_current.nonce /= w)
              /\ UNCHANGED <<w_state, w_live, w_anns, w_ops, w_retired>>
       ELSE IF s3_current.nonce /= w THEN
           /\ w_state' = [w_state EXCEPT ![w] = "fenced"]
           /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = {}]
           /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
           /\ UNCHANGED <<s3_current, view_vars, fenced_mutated_cur>>
       ELSE IF s3_current.gen >= w_gen[w] + 1 THEN
           \* 412 -> reconcile Committed (generation >= target): adopt, re-filter
           \* (catalog.rs:781-790, 799-805)
           LET post_prot == s3_current.live \cup s3_current.anns \cup S3RetiredKeys
                            \cup RetiredKeys(w) \cup InflAll(w)
               filtered == w_gc_candidates[w] \ post_prot
           IN
           /\ AdoptView(w)
           /\ GcFenced(w, filtered)
           /\ UNCHANGED <<s3_current, w_state, fenced_mutated_cur>>
       ELSE
           \* 412 -> SameOwnerAdvanced below the target: adopt and retry the CAS (catalog.rs:806-813)
           /\ AdoptView(w)
           /\ UNCHANGED <<s3_current, w_state, fenced_mutated_cur, w_gc_candidates, w_pc>>
    /\ UNCHANGED <<
        s3_runs, s3_anns, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_cur_run, w_compact_inputs, w_inflight, w_rw, comp_vars, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_deleted_obj
       >>

\* GC's fencing PUT got 409 Conflict on all CONFLICT_ATTEMPTS requests (store.rs:515-535,
\* 738-746), so fencing_cas reconciles in its Err(orig_err) arm (catalog.rs:793-796). A changed
\* CURRENT is handled exactly like the 412 branches of GcConfirmCas above. If CURRENT still holds
\* our ETag (or the reconcile GET fails), fencing_cas returns the error and run_gc_and_retention
\* stops before deleting anything (engine.rs:2919): GC gives up. Not budgeted (a locked bucket
\* makes every GC give up, and giving up changes no stored state), so a 409 on GC's fence combines
\* with a lost response or delayed PUT elsewhere in the same behaviour even when MaxLostResp = 1.
GcPutConflict(w) ==
    /\ ConflictAnswers
    /\ w_state[w] = "active"
    /\ w_pc[w] = "gc_listed"
    /\ ~CompHoldsGate(w)
    /\ w_pc' = [w_pc EXCEPT ![w] = "idle"]
    /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = {}]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* One io.delete_object of the delete loop (engine.rs:2922-2934). The loop runs no ownership check,
\* so another writer may take over, and delayed PUTs, rewrites and replica polls may interleave,
\* between the fence and any delete. The fence advanced the ETag, so no delayed PUT can publish a
\* candidate, and no new upload reuses its ULID.
GcDeleteCandidate(w, x) ==
    /\ w_pc[w] = "gc_deleting"
    /\ x \in w_gc_candidates[w]
    /\ LET rem == w_gc_candidates[w] \ {x} IN
       /\ s3_runs' = s3_runs \ {x}
       /\ s3_anns' = s3_anns \ {x}
       /\ fenced_deleted_obj' = (fenced_deleted_obj \/ (s3_current.nonce /= w /\ OtherProtected(w, x)))
       /\ w_gc_candidates' = [w_gc_candidates EXCEPT ![w] = rem]
       /\ w_pc' = [w_pc EXCEPT ![w] = IF rem = {} THEN "idle" ELSE "gc_deleting"]
    /\ UNCHANGED <<
        s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_cur_run, w_compact_inputs, w_inflight, w_rw, comp_vars,
        reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur
       >>

\* ---------------------------------------------------------------------------
\* 8. Local Reader Pins, Read-Only Replica Polling, Grace Window, Reclamation
\* ---------------------------------------------------------------------------

\* Catalog::pin / pin_run_for_range hold an Arc<Manifest> (catalog.rs:593-622, 964-966). Every
\* read of a pinned run's object happens under this pin, Bloom-frame loads included (bloom_load.rs).
ReaderPin(w) ==
    /\ w_state[w] = "active"
    /\ reader_pin_gen[w] = -1
    /\ reader_pin_gen' = [reader_pin_gen EXCEPT ![w] = w_gen[w]]
    /\ reader_pin_runs' = [reader_pin_runs EXCEPT ![w] = w_live[w] \cup w_anns[w]]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_pc, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

ReaderUnpin(w) ==
    /\ reader_pin_gen[w] >= 0
    /\ reader_pin_gen' = [reader_pin_gen EXCEPT ![w] = -1]
    /\ reader_pin_runs' = [reader_pin_runs EXCEPT ![w] = {}]
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_pc, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* Catalog::refresh_from_s3_diff + install_view on a --read-only replica (catalog.rs:658-683,
\* 439-538): removed runs AND annotation batches move into the replica's grace list; revoked
\* run ids are refused by pin_run_for_range (catalog.rs:595-597).
ReplicaRefresh ==
    /\ replica_gen < s3_current.gen
    /\ replica_gen' = s3_current.gen
    /\ replica_live' = s3_current.live
    /\ replica_anns' = s3_current.anns
    /\ replica_grace' = replica_grace \cup ((replica_live \cup replica_anns) \ (s3_current.live \cup s3_current.anns))
    /\ replica_revoked' = s3_current.revoked
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, view_vars, w_pc, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* Wall-clock time passes until every entry retired at generation <= g has left grace (one step may
\* cover a long clock jump). Bounded-clock assumption: the read-only replica has polled past g (and
\* finished its queries) before deletion_grace elapses, so its grace entries for those objects end too.
AllRetired == s3_current.retired \cup UNION { w_retired[w] : w \in Writers }
GraceExpire ==
    /\ \E g \in { b.gen : b \in { x \in AllRetired : ~Elapsed(x) } } :
          /\ replica_gen >= g
          /\ grace_gen' = g
          /\ replica_grace' = replica_grace \ { b.run : b \in { x \in AllRetired : x.gen <= g } }
    /\ UNCHANGED <<
        comp_vars, s3_runs, s3_anns, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads,
        w_state, view_vars, w_pc, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars,
        replica_gen, replica_live, replica_anns, replica_revoked,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

\* Catalog::reclaim_drained_retired (catalog.rs:1831-1886): select keys whose readers drained AND
\* grace elapsed, then delete them. The delete loop is one step: these keys are retired and can
\* never become live again.
ReclaimDrained(w) ==
    /\ w_state[w] = "active"
    /\ LET ready == { b \in w_retired[w] : BatchReadyToReclaim(w, b) }
           ready_keys == { b.run : b \in ready }
       IN
       /\ ready /= {}
       /\ w_retired' = [w_retired EXCEPT ![w] = @ \ ready]
       /\ s3_runs' = s3_runs \ ready_keys
       /\ s3_anns' = s3_anns \ ready_keys
    /\ UNCHANGED <<
        comp_vars, s3_current, delayed_puts, run_payload, ann_payload, used_runs, uploads, grace_gen,
        w_state, w_etag, w_gen, w_live, w_anns, w_ops, w_pc, w_cur_run, w_compact_inputs, w_inflight, w_rw,
        w_gc_candidates, reader_vars, replica_vars,
        acked_payloads, expired_payloads, new_ghosts, lost_resp_count, fenced_mutated_cur, fenced_deleted_obj
       >>

Next ==
    \/ WriterBOpen
    \/ ReplicaRefresh
    \/ \E p \in delayed_puts : DeliverDelayedPut(p)
    \/ GraceExpire
    \/ \E w \in Writers :
        \/ \E r \in WalRuns : WalUpload(w, r)
        \/ \E r, r0 \in WalRuns : WalResendUpload(w, r, r0)
        \/ WalPutSuccess(w)
        \/ WalPutLostResponse(w)
        \/ WalPutDelayedTimeout(w)
        \/ WalPut412(w)
        \/ WalPutConflict(w)
        \/ WalReconcile(w)
        \/ WalReconcileTransientFail(w)
        \/ \E inputs \in SUBSET (w_live[w] \cap WalRuns) : CompactUpload(w, inputs)
        \/ \E inputs \in SUBSET (w_live[w] \cap WalRuns) : CompactDropAll(w, inputs)
        \/ CompactPutSuccess(w)
        \/ CompactPutLostResponse(w)
        \/ CompactPutFailed(w)
        \/ CompactPut412(w)
        \/ CompactReconcile(w)
        \/ \E r \in w_live[w] : ExpireRun(w, r)
        \/ \E k \in AnnOps : AnnUpload(w, k)
        \/ \E R \in SUBSET w_anns[w] : AnnCompactUpload(w, R)
        \/ GdprUpload(w)
        \/ \E R \in SUBSET w_live[w] : RetentionUpload(w, R)
        \/ RwAnnAbort(w)
        \/ \E s \in {"m", "c"} :
            \/ RwPrecheckFail(w, s)
            \/ RwPutSuccess(w, s)
            \/ RwPutLostResponse(w, s)
            \/ RwPutDelayed(w, s)
            \/ RwPut412(w, s)
            \/ RwPutConflict(w, s)
            \/ RwReconcile(w, s)
            \/ RwReconcileTransientFail(w, s)
        \/ GdprReclaim(w)
        \/ ZmPutSuccess(w)
        \/ ZmPutLostResponse(w)
        \/ ZmPutDelayed(w)
        \/ ZmPut412(w)
        \/ ZmPutConflict(w)
        \/ ZmReconcile(w)
        \/ ZmReconcileTransientFail(w)
        \/ GcStartAndList(w)
        \/ GcConfirmCas(w)
        \/ GcPutConflict(w)
        \/ \E x \in w_gc_candidates[w] : GcDeleteCandidate(w, x)
        \/ ReaderPin(w)
        \/ ReaderUnpin(w)
        \/ ReclaimDrained(w)

Spec == Init /\ [][Next]_vars

\* ===========================================================================
\* SAFETY INVARIANTS
\* ===========================================================================

TypeOK ==
    /\ s3_runs \subseteq AllRuns
    /\ s3_anns \subseteq AnnRuns
    /\ s3_current.etag \in 1..MaxEtag
    /\ s3_current.gen \in 0..MaxGen
    /\ s3_current.nonce \in Writers
    /\ s3_current.live \subseteq AllRuns
    /\ s3_current.anns \subseteq AnnRuns
    /\ s3_current.revoked \subseteq AllRuns
    /\ s3_current.ops \subseteq AnnOps \cup RwToks \cup CompactRuns
    /\ \A w \in Writers : w_state[w] \in {"unstarted", "active", "fenced"}

\* Invariant 1: No live CURRENT manifest ever references a deleted run or WAL object.
\* Harm if broken: live queries and compactions fail permanently with 404 NotFound.
NoDanglingCurrentRef ==
    s3_current.live \subseteq s3_runs

\* Invariant 2: No active owner's pinned reader, no in-grace retired run or annotation batch in
\* CURRENT, and no read-only replica live/in-grace object is ever deleted out from under it.
\* Harm if broken: concurrent trace queries or DuckDB HTTP Range reads fail mid-scan with 404.
\*
\* GDPR REVOCATION EXCEPTION (stated explicitly): reclaim_revoked_immediately (catalog.rs:1756-1825)
\* deletes every locally retired object whose local readers have drained, revoked or not, WITHOUT
\* waiting for retired_deletion_grace_secs. Objects it deleted (gdpr_licensed) are therefore exempt from the
\* in-grace and replica clauses below: a replica mid-query on such an object gets a 404. The
\* owner-pin clause has NO exception, and GdprEarlyPurgeScope / ReplicaRecoversAfterRevocation
\* bound what the exception may touch and how a replica recovers.
NoDeletedPinnedOrReplicaRun ==
    /\ \A w \in Writers : (s3_current.nonce = w /\ reader_pin_gen[w] >= 0) => (reader_pin_runs[w] \subseteq S3Objs)
    /\ (S3InGraceKeys \ gdpr_licensed) \subseteq S3Objs
    /\ ((replica_live \cup replica_anns) \ gdpr_licensed) \subseteq S3Objs
    /\ (replica_grace \ gdpr_licensed) \subseteq S3Objs

\* Invariant 3: A fenced writer never mutates CURRENT and never deletes objects belonging to
\* the new writer (live, pinned, or in-grace). GC deletes, cleanup deletes and reclaim deletes are
\* checked against all of that. The GDPR immediate reclaim is checked against the strict part
\* (live + owner pins) only, for revoked AND non-revoked keys, because the Rust reclaim deletes all
\* locally retired keys (see GdprReclaim); its in-grace deletions fall under the exception above.
\* Harm if broken: split-brain overwrite or silent data loss after failover.
FencedWriterNeverMutatesOrDeletesLive ==
    /\ ~fenced_mutated_cur
    /\ ~fenced_deleted_obj

\* Invariant 4: Every acknowledged WAL batch (not removed by retention or a GDPR delete) remains
\* covered by CURRENT.live_runs across takeover, compaction, rewrites and GC.
\* Harm if broken: acknowledged agent traces vanish permanently.
NoLostCommittedWrites ==
    (acked_payloads \ expired_payloads \ gdpr_removed) \subseteq CoveredPayloads(s3_current.live)

\* Invariant 5: A writer that still owns CURRENT (s3_current.nonce = w) is never falsely marked
\* fenced out after a lost CURRENT PUT response or a 409 Conflict answer.
\* Harm if broken: a single transient network blip permanently wedges the sole live writer.
OwnerNeverFalselyFenced ==
    \A w \in Writers : (s3_current.nonce = w) => (w_state[w] = "active")

\* Invariant 6: Once a GDPR delete is acknowledged, no run listed live in CURRENT contains the
\* deleted spans and no live annotation batch contains the deleted annotations, across failover,
\* delayed PUTs, compaction, annotation compaction, retention and GC.
\* Harm if broken: erased personal data comes back and is served again.
NoResurrectedDeletedData ==
    /\ gdpr_acked \cap CoveredPayloads(s3_current.live) = {}
    /\ gdpr_acked \cap CoveredAnns(s3_current.anns) = {}

\* Invariant 7: Every acknowledged annotation batch (not removed by a GDPR delete) stays
\* represented in CURRENT.annotation_runs across retries, compaction, failover and GC.
\* Harm if broken: evaluator scores the client was told were saved silently disappear.
NoLostCommittedAnnotations ==
    (acked_anns \ gdpr_removed) \subseteq CoveredAnns(s3_current.anns)

\* Invariant 8: Every annotation object listed in CURRENT exists in storage.
\* Harm if broken: every annotation query and kura_annotations scan fails with 404.
NoDanglingAnnotationRef ==
    s3_current.anns \subseteq s3_anns

\* Invariant 9 (scope of the GDPR exception): the immediate reclaim never deletes an object that is
\* live in CURRENT or pinned by the owner's readers; it only ever deletes retired objects.
GdprEarlyPurgeScope ==
    /\ gdpr_licensed \cap (s3_current.live \cup s3_current.anns) = {}
    /\ \A w \in Writers : (s3_current.nonce = w /\ reader_pin_gen[w] >= 0) => (reader_pin_runs[w] \cap gdpr_licensed = {})

\* Invariant 10 (replica recovery after revocation): once the replica has polled the current
\* generation, every object in its live view exists and it refuses every revoked run id.
ReplicaReadable == replica_live \cup replica_anns \cup (replica_grace \ replica_revoked)
ReplicaRecoversAfterRevocation ==
    replica_gen = s3_current.gen =>
        /\ (replica_live \cup replica_anns) \subseteq S3Objs
        /\ s3_current.revoked \cap ReplicaReadable = {}

\* Invariant 11: a retried annotation batch (same idempotency_key) is published at most once.
\* Together with NoLostCommittedAnnotations this is exactly-once publication.
AnnotationPublishedAtMostOnce ==
    \A k \in AnnOps : Cardinality({ a \in s3_current.anns : k \in ann_payload[a] }) <= 1

=============================================================================
