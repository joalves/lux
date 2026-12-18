-- 097_live_snapshots.sql — snapshots a runner takes while a placement runs
-- (snapshot.live), so a Run whose host is lost before its exit snapshot is
-- uploaded (a spot reclaim, say) resumes from its latest one instead of
-- from nothing. live: such a snapshot, never a placement's final state; it
-- becomes the Run's snapshot only once uploaded, and only until its
-- placement's exit snapshot is recorded.
ALTER TABLE snapshots ADD COLUMN live boolean NOT NULL DEFAULT false;
