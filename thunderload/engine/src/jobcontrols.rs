//! Control channels and start lifecycle for download jobs.
//!
//! One registry holds every piece of state a pause, cancel, remove
//! or start decision depends on: live control channels, starts in
//! flight, tasks that own a job until their outcome is reported,
//! pause and cancel requests that arrived before a start
//! claimed its channel, and removed job ids. Keeping them behind
//! one lock is what makes those decisions atomic. A remove that
//! checks "not starting" and then marks the job removed in the same
//! critical section cannot be overtaken by a start claiming between
//! the check and the mark, and a pause that queues for a start is
//! tied to that start's generation, so it can never leak into a
//! later start of the same job.
//!
//! The desktop wraps this registry in a mutex and, where a decision
//! also depends on the durable row, reads or writes the job store
//! while holding the registry lock. The lock order is always
//! registry first, store second.

use std::collections::{HashMap, HashSet};

use tokio::sync::watch;

use crate::{DownloadControl, DownloadOutcome};

/// One start in flight. `refs` counts nested holders of the same
/// start: a browser slot claim wraps the start command it launches,
/// and both hold the entry. The generation identifies this start
/// for queued pause intent; a later start of the same job gets a
/// fresh generation.
struct StartingEntry {
    generation: u64,
    refs: usize,
}

#[derive(Default)]
pub struct JobControls {
    /// Live control channels with the incarnation that claimed
    /// them. The incarnation is the generation of the start that
    /// began this run of the job, carried through the claim and
    /// the finishing entry, so a close warning can tell a job
    /// that restarted under the same id from the run it warned
    /// about.
    senders: HashMap<String, (watch::Sender<DownloadControl>, u64)>,
    /// Pause requests waiting for a start to claim its channel.
    /// The value is the generation of the start the pause belongs
    /// to, or None while no start is in flight yet (a due queued
    /// job waiting for the dispatcher): the next start to begin
    /// adopts the intent under its own generation, and the intent
    /// expires when that start ends without claiming, so a pause
    /// can never pause a later, unrelated start.
    pending_pauses: HashMap<String, Option<u64>>,
    pending_cancels: HashSet<String>,
    /// Jobs removed this session. The durable row is gone, so this
    /// tombstone is the only evidence a dispatcher start that was
    /// already being prepared must abort instead of resurrecting
    /// the job. Job ids are never reused, so the tombstone stays
    /// for the session.
    removed: HashSet<String>,
    starting: HashMap<String, StartingEntry>,
    /// Jobs whose transfer task has spawned and has not yet
    /// reported its outcome. The entry spans the whole task, not
    /// just the transfer: the engine receiver drops when the
    /// transfer returns, before the finish path takes the lock,
    /// and in that window the sender alone would look stale. A
    /// cancel then took the cleanup branch and could delete a
    /// just-completed file, and a resume could claim over the
    /// stale sender only to have the first finish remove its
    /// channel. The generation identifies the task, so a guard
    /// dropped after the finish cannot clear a later task's entry.
    /// Task generation beside the incarnation it belongs to:
    /// the generation guards the entry against a stale guard
    /// drop, the incarnation identifies the run for a close
    /// warning.
    finishing: HashMap<String, (u64, u64)>,
    next_generation: u64,
    /// A close has been decided: the warning was confirmed, or
    /// nothing was running when it was asked. New starts are
    /// refused from here on, checked under the same lock that
    /// snapshots the active jobs for the warning, so no start
    /// can slip between the decision and the exit and be killed
    /// unwarned. Cleared when the user declines the warning.
    closing: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PauseOutcome {
    Sent,
    Queued,
    AlreadyCancelling,
    NotActive,
}

/// What a finished transfer's outcome means once a cancel that
/// landed while it was finishing is taken into account.
#[derive(Debug, PartialEq, Eq)]
pub enum FinishAction {
    Completed,
    Paused,
    Cancelled,
    /// Cancelled, and the checkpoint goes with it: the transfer
    /// paused or failed, but a cancel arrived before the finish
    /// was recorded, so nothing may be left behind to resume.
    CancelledDeleting,
    Failed,
}

/// Completed always wins over a racing cancel: the file is whole.
/// A live recording never deletes: its partial file is the
/// recording, whatever the outcome. `outcome` is None when the
/// transfer returned an error.
pub fn finish_action(
    outcome: Option<DownloadOutcome>,
    cancelled: bool,
    live: bool,
) -> FinishAction {
    match outcome {
        Some(DownloadOutcome::Completed) => FinishAction::Completed,
        Some(DownloadOutcome::Cancelled) => FinishAction::Cancelled,
        Some(DownloadOutcome::Paused) if cancelled && !live => {
            FinishAction::CancelledDeleting
        }
        Some(DownloadOutcome::Paused) if cancelled => FinishAction::Cancelled,
        Some(DownloadOutcome::Paused) => FinishAction::Paused,
        None if cancelled && !live => FinishAction::CancelledDeleting,
        None if cancelled => FinishAction::Cancelled,
        None => FinishAction::Failed,
    }
}

impl JobControls {
    /// Marks a start in flight and returns its generation. Every
    /// start command calls this first; a browser slot claim calls
    /// it too and nests around the start command, which then holds
    /// the same entry instead of creating a second one. A pause
    /// queued while the job waited for its start is adopted by
    /// this generation; a pause left over from an older generation
    /// is stale and dropped here rather than applied. Once a
    /// close has been decided a new start is refused with None
    /// and records nothing, so the caller can refuse or queue it
    /// honestly instead of the exit killing it unwarned; a
    /// nested holder of a start already in flight is the same
    /// run the warning counted and is never refused.
    pub fn note_starting(&mut self, job_id: &str) -> Option<u64> {
        if let Some(entry) = self.starting.get_mut(job_id) {
            entry.refs += 1;
            return Some(entry.generation);
        }
        if self.closing {
            return None;
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.starting.insert(
            job_id.to_string(),
            StartingEntry { generation, refs: 1 },
        );
        match self.pending_pauses.get(job_id) {
            Some(None) => {
                self.pending_pauses
                    .insert(job_id.to_string(), Some(generation));
            }
            Some(Some(_)) => {
                self.pending_pauses.remove(job_id);
            }
            None => {}
        }
        Some(generation)
    }

    /// Records that a close has been decided. The caller holds
    /// the registry lock and has just snapshot the active jobs
    /// in the same critical section, so a start either registered
    /// before the snapshot and was warned about, or arrives
    /// after and is refused by note_starting.
    pub fn begin_closing(&mut self) {
        self.closing = true;
    }

    /// The user declined the close warning: starts are allowed
    /// again exactly as before it was asked.
    pub fn cancel_closing(&mut self) {
        self.closing = false;
    }

    pub fn is_closing(&self) -> bool {
        self.closing
    }

    /// Ends one holder of a start. When the last holder ends, the
    /// entry goes and a pause still queued for that generation
    /// expires with it: the start it belonged to is over, claimed
    /// or not, and the intent must not reach the next start.
    pub fn end_starting(&mut self, job_id: &str, generation: u64) {
        let Some(entry) = self.starting.get_mut(job_id) else {
            return;
        };
        if entry.generation != generation {
            return;
        }
        entry.refs = entry.refs.saturating_sub(1);
        if entry.refs > 0 {
            return;
        }
        self.starting.remove(job_id);
        if self.pending_pauses.get(job_id) == Some(&Some(generation)) {
            self.pending_pauses.remove(job_id);
        }
    }

    pub fn is_starting(&self, job_id: &str) -> bool {
        self.starting.contains_key(job_id)
    }

    pub fn starting_or_live(&self, job_id: &str) -> bool {
        self.is_starting(job_id) || self.is_finishing(job_id) || self.has_live(job_id)
    }

    /// Owned by a spawned task, ignoring a start still in flight.
    /// A browser start reporting its own failure holds the starting
    /// entry itself, so asking starting_or_live there always says
    /// yes and the failure flip never runs; the fresh job id means
    /// a live channel or finishing entry can only belong to a task
    /// this start spawned.
    pub fn live_or_finishing(&self, job_id: &str) -> bool {
        self.is_finishing(job_id) || self.has_live(job_id)
    }

    /// Every job a close would interrupt: starts in flight, live
    /// control channels, and tasks still reporting their outcome.
    /// A job in more than one of those counts once. Queued,
    /// scheduled and settled paused jobs hold none of the three,
    /// so they never appear here; neither does a stale sender
    /// whose task already ended.
    pub fn active_job_ids(&self) -> HashSet<String> {
        self.senders
            .iter()
            .filter(|(_, (sender, _))| !sender.is_closed())
            .map(|(id, _)| id.clone())
            .chain(self.starting.keys().cloned())
            .chain(self.finishing.keys().cloned())
            .collect()
    }

    /// The active jobs with the incarnation of each run, for a
    /// close warning snapshot. One run keeps one incarnation
    /// from its start through its claim to its finish report,
    /// and a restart of the same id gets a fresh one, so
    /// comparing snapshots tells a restarted job apart from the
    /// run that was warned about. A stale sender whose task
    /// already ended is left out, as in active_job_ids.
    pub fn active_incarnations(&self) -> HashMap<String, u64> {
        let mut active: HashMap<String, u64> = self
            .senders
            .iter()
            .filter(|(_, (sender, _))| !sender.is_closed())
            .map(|(id, (_, incarnation))| (id.clone(), *incarnation))
            .collect();
        for (id, (_, incarnation)) in &self.finishing {
            active.insert(id.clone(), *incarnation);
        }
        for (id, entry) in &self.starting {
            active.insert(id.clone(), entry.generation);
        }
        active
    }

    /// A remove or cancel cleanup is still in flight: the durable
    /// row may still read Queued while its files and row are being
    /// deleted, so a Queued echo must not resurrect the job in the
    /// frontend.
    pub fn is_removed_or_cancelling(&self, job_id: &str) -> bool {
        self.is_removed(job_id) || self.has_pending_cancel(job_id)
    }

    /// Marks a spawned task as owning the job until its outcome
    /// is reported, returning the task generation. Called before
    /// the spawn, while the start entry still holds, so there is
    /// no instant where neither entry covers the job.
    pub fn note_finishing(&mut self, job_id: &str) -> u64 {
        self.next_generation += 1;
        let generation = self.next_generation;
        // The incarnation is the start that began this run,
        // read from its starting entry or the channel it
        // claimed, so the snapshot token does not change when
        // the start command returns and only this entry and the
        // channel remain.
        let incarnation = self
            .starting
            .get(job_id)
            .map(|entry| entry.generation)
            .or_else(|| {
                self.senders
                    .get(job_id)
                    .map(|(_, incarnation)| *incarnation)
            })
            .unwrap_or(generation);
        self.finishing
            .insert(job_id.to_string(), (generation, incarnation));
        generation
    }

    /// Ends one task's ownership when its guard drops. A finish
    /// that already cleared the entry, or a later task that
    /// replaced it, makes this a no-op.
    pub fn end_finishing(&mut self, job_id: &str, generation: u64) {
        if self.finishing.get(job_id).map(|(gen, _)| *gen) == Some(generation) {
            self.finishing.remove(job_id);
        }
    }

    pub fn is_finishing(&self, job_id: &str) -> bool {
        self.finishing.contains_key(job_id)
    }

    /// Clears everything a task owned, under the same lock the
    /// finish path flips the row and emits with: the sender, the
    /// finishing entry, and any pending cancel the finish has
    /// now honoured or superseded. Clearing the pending cancel
    /// here matters on the deleting arm, where a cancel during
    /// the delete records one; left behind, it would refuse
    /// every later resume as already cancelling.
    pub fn finish_task(&mut self, job_id: &str) {
        self.senders.remove(job_id);
        self.finishing.remove(job_id);
        self.pending_cancels.remove(job_id);
    }

    /// Claims a parallel slot for a browser start or resume,
    /// marking the start in flight in the same critical section
    /// that counted the active jobs, so a remove or pause decision
    /// made under the same lock sees this start. Due queued jobs
    /// count against the limit too: the frontend dispatcher is
    /// about to start them into the free slots. A resume passes
    /// clear_pending_pause: the explicit resume overrides a pause
    /// queued while the job waited, cleared in the same critical
    /// section as the claim so a pause landing after the claim
    /// still queues for this start instead of being wiped by a
    /// clear that ran before it. A refused claim clears nothing;
    /// the caller clears the pause only once the queued flip it
    /// falls back to has landed. Returns the start generation, or
    /// None when every slot is taken (or the limit is not known
    /// yet, or a close has been decided) and the caller queues
    /// the job instead.
    pub fn claim_browser_slot(
        &mut self,
        job_id: &str,
        limit: Option<usize>,
        due_queued: &HashSet<String>,
        clear_pending_pause: bool,
    ) -> Option<u64> {
        let limit = limit?;
        let active = self.active_job_ids();
        let waiting = due_queued
            .iter()
            .filter(|id| id.as_str() != job_id && !active.contains(id.as_str()))
            .count();
        if active.len() + waiting >= limit {
            return None;
        }
        let generation = self.note_starting(job_id)?;
        if clear_pending_pause {
            self.pending_pauses.remove(job_id);
        }
        Some(generation)
    }

    /// Claims the control channel for one start, refusing when the
    /// job already has a live one. A stale sender whose task ended
    /// does not count as live, so a resume claims cleanly; a second
    /// start while the first is still starting or running is
    /// rejected instead of spawning a duplicate transfer on the
    /// same target. A queued cancel, a removed tombstone, or a
    /// pause queued for this start's generation is applied to the
    /// new channel before the lock is released, and the applied
    /// value is returned. The caller writes the durable record
    /// under the same lock when the claim is not cancelled, so a
    /// queued cancel or remove decided under the lock can never be
    /// overwritten by that record.
    pub fn claim(
        &mut self,
        job_id: &str,
        control_tx: watch::Sender<DownloadControl>,
    ) -> Result<DownloadControl, String> {
        if self.is_finishing(job_id) {
            // The previous task has not reported its outcome yet,
            // even if its receivers have already dropped. Claiming
            // over its sender would orphan this start when the
            // first finish removes the channel.
            return Err("This download is already running.".into());
        }
        if let Some((existing, _)) = self.senders.get(job_id) {
            if !existing.is_closed() {
                return Err("This download is already running.".into());
            }
        }
        let generation = self.starting.get(job_id).map(|entry| entry.generation);
        if self.closing && generation.is_none() {
            // A claim with no start in flight would begin a run
            // the close warning never counted. A start already
            // in flight was counted and claims as before. The
            // text matches the start commands' closing refusal,
            // so the frontend leaves the row queued either way.
            return Err(
                "ThunderLoad is closing, so this download was not started.".into(),
            );
        }
        // The channel carries the incarnation of the start that
        // claimed it, so a close snapshot still names this run
        // after the starting entry ends. A claim with no start
        // in flight begins a run of its own.
        let incarnation = match generation {
            Some(generation) => generation,
            None => {
                self.next_generation += 1;
                self.next_generation
            }
        };
        let applied = if self.removed.contains(job_id)
            || self.pending_cancels.remove(job_id)
        {
            self.pending_pauses.remove(job_id);
            DownloadControl::Cancelled
        } else {
            match self.pending_pauses.remove(job_id) {
                Some(None) => DownloadControl::Paused,
                Some(Some(queued_for)) if Some(queued_for) == generation => {
                    DownloadControl::Paused
                }
                _ => DownloadControl::Running,
            }
        };
        if applied != DownloadControl::Running {
            let _ = control_tx.send(applied);
        }
        self.senders
            .insert(job_id.to_string(), (control_tx, incarnation));
        Ok(applied)
    }

    /// Sends a pause to a starting or running job. With no live
    /// channel the caller decides whether a start is on its way
    /// (`queue_if_inactive`), reading the durable row under the
    /// same lock so the decision cannot go stale between the read
    /// and the queueing: then the pause queues for that start,
    /// tied to its generation, otherwise nothing is recorded and
    /// the caller reports the job's actual state. A pause never
    /// downgrades a cancel that already landed.
    pub fn pause(&mut self, job_id: &str, queue_if_inactive: bool) -> PauseOutcome {
        if self.removed.contains(job_id) || self.pending_cancels.contains(job_id) {
            return PauseOutcome::AlreadyCancelling;
        }
        if self.is_finishing(job_id) {
            // The task still owns the job. Send the pause while a
            // receiver is alive; once the transfer has returned
            // and only the finish report is left, the terminal
            // event that follows is the answer, so record nothing
            // that could pause a later start. The sender stays
            // registered for the finish path to read.
            if let Some((sender, _)) = self.senders.get(job_id) {
                if *sender.borrow() == DownloadControl::Cancelled {
                    return PauseOutcome::AlreadyCancelling;
                }
                if !sender.is_closed() {
                    let _ = sender.send(DownloadControl::Paused);
                }
            }
            return PauseOutcome::Sent;
        }
        if let Some((sender, _)) = self.senders.get(job_id) {
            if !sender.is_closed() {
                if *sender.borrow() == DownloadControl::Cancelled {
                    return PauseOutcome::AlreadyCancelling;
                }
                if sender.send(DownloadControl::Paused).is_ok() {
                    return PauseOutcome::Sent;
                }
            }
            self.senders.remove(job_id);
        }
        if queue_if_inactive {
            let generation = self.starting.get(job_id).map(|entry| entry.generation);
            self.pending_pauses.insert(job_id.to_string(), generation);
            PauseOutcome::Queued
        } else {
            self.pending_pauses.remove(job_id);
            PauseOutcome::NotActive
        }
    }

    /// Sends a cancel to a starting or running job, keeping the
    /// sender registered until the start or task reports its
    /// outcome. Removing it here would make a second cancel look
    /// like a finished job and take the cleanup branch that deletes
    /// the checkpoint the start is reusing. Returns false when no
    /// live channel took the cancel, so the caller runs that
    /// cleanup itself; the pending cancel recorded here makes a
    /// start claiming during the cleanup abort instead of reusing
    /// files being deleted.
    pub fn cancel(&mut self, job_id: &str) -> bool {
        self.pending_pauses.remove(job_id);
        if self.is_finishing(job_id) {
            // The task reports the outcome, so the caller must not
            // run cleanup against files the finish may be about
            // to call completed. The pending cancel carries the
            // intent to the finish path even if every receiver
            // has dropped; the finish clears it as it flips.
            if let Some((sender, _)) = self.senders.get(job_id) {
                if !sender.is_closed() {
                    let _ = sender.send(DownloadControl::Cancelled);
                }
            }
            self.pending_cancels.insert(job_id.to_string());
            return true;
        }
        if let Some((sender, _)) = self.senders.get(job_id) {
            if !sender.is_closed() && sender.send(DownloadControl::Cancelled).is_ok() {
                self.pending_cancels.remove(job_id);
                return true;
            }
            self.senders.remove(job_id);
        }
        self.pending_cancels.insert(job_id.to_string());
        false
    }

    /// Records a cancel of a queued job. The caller has checked
    /// under the same lock that the durable row is still Queued
    /// and flips it to Cancelled before releasing the lock, so a
    /// start either claimed and recorded first (the row reads
    /// Downloading and this is refused) or claims after and sees
    /// the pending cancel or the Cancelled row. A live channel,
    /// if one somehow exists, takes the cancel directly.
    pub fn cancel_queued(&mut self, job_id: &str) {
        self.pending_pauses.remove(job_id);
        if self.is_finishing(job_id) {
            if let Some((sender, _)) = self.senders.get(job_id) {
                if !sender.is_closed() {
                    let _ = sender.send(DownloadControl::Cancelled);
                }
            }
            self.pending_cancels.insert(job_id.to_string());
            return;
        }
        if let Some((sender, _)) = self.senders.get(job_id) {
            if !sender.is_closed() && sender.send(DownloadControl::Cancelled).is_ok() {
                return;
            }
            self.senders.remove(job_id);
        }
        self.pending_cancels.insert(job_id.to_string());
    }

    /// Begins removing a job: refuses while a start or task owns
    /// it, otherwise tombstones the id and records a pending
    /// cancel in the same critical section as the check, so a
    /// start claiming while the caller deletes the files and the
    /// row aborts instead of spawning an orphan transfer. The
    /// tombstone outlives the removal itself, because the row it
    /// replaces is gone.
    pub fn begin_remove(&mut self, job_id: &str) -> Result<(), ()> {
        if self.starting_or_live(job_id) {
            return Err(());
        }
        self.pending_pauses.remove(job_id);
        self.pending_cancels.insert(job_id.to_string());
        self.removed.insert(job_id.to_string());
        Ok(())
    }

    /// Rolls a removal back when the durable row could not be
    /// deleted: the job stays, so it may start again.
    pub fn cancel_remove(&mut self, job_id: &str) {
        self.removed.remove(job_id);
        self.pending_cancels.remove(job_id);
    }

    pub fn is_removed(&self, job_id: &str) -> bool {
        self.removed.contains(job_id)
    }

    /// Marks the job cancelling on its live channel, so a pause
    /// landing during the abort or finish that follows is refused
    /// instead of being sent into a transfer that is already
    /// stopping. With no live channel the pending cancel carries
    /// the intent to the next claim.
    pub fn mark_cancelled(&mut self, job_id: &str) {
        self.pending_pauses.remove(job_id);
        if self.is_finishing(job_id) {
            // Keep the sender for the finish path and record the
            // pending cancel beside it, so the finish sees the
            // cancel even if the channel has closed. The finish
            // clears it under the lock it flips with.
            if let Some((sender, _)) = self.senders.get(job_id) {
                if !sender.is_closed() {
                    let _ = sender.send(DownloadControl::Cancelled);
                }
            }
            self.pending_cancels.insert(job_id.to_string());
            return;
        }
        if let Some((sender, _)) = self.senders.get(job_id) {
            if !sender.is_closed() && sender.send(DownloadControl::Cancelled).is_ok() {
                return;
            }
            self.senders.remove(job_id);
        }
        self.pending_cancels.insert(job_id.to_string());
    }

    pub fn control_value(&self, job_id: &str) -> Option<DownloadControl> {
        self.senders
            .get(job_id)
            .map(|(sender, _)| *sender.borrow())
    }

    pub fn clear_pending_cancel(&mut self, job_id: &str) {
        self.pending_cancels.remove(job_id);
    }

    pub fn has_pending_cancel(&self, job_id: &str) -> bool {
        self.pending_cancels.contains(job_id)
    }

    pub fn remove(&mut self, job_id: &str) {
        self.senders.remove(job_id);
    }

    pub fn clear_pending_pause(&mut self, job_id: &str) {
        self.pending_pauses.remove(job_id);
    }

    pub fn has_live(&self, job_id: &str) -> bool {
        self.senders
            .get(job_id)
            .map(|(sender, _)| !sender.is_closed())
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claim(
        controls: &mut JobControls,
        job_id: &str,
    ) -> watch::Receiver<DownloadControl> {
        let (control_tx, control_rx) = watch::channel(DownloadControl::Running);
        controls.claim(job_id, control_tx).unwrap();
        control_rx
    }

    fn ids(values: &[&str]) -> HashSet<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    #[test]
    fn pause_before_claim_applies_at_claim() {
        let mut controls = JobControls::default();
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        let generation = controls.note_starting("job").unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Paused);
        // The queued pause was consumed: the next start runs.
        controls.remove("job");
        drop(control_rx);
        controls.end_starting("job", generation);
        let generation = controls.note_starting("job").unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
        controls.end_starting("job", generation);
    }

    #[test]
    fn pause_without_a_start_coming_records_nothing() {
        let mut controls = JobControls::default();
        assert_eq!(controls.pause("job", false), PauseOutcome::NotActive);
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
    }

    #[test]
    fn pause_for_a_start_that_ends_unclaimed_expires() {
        // The start the pause belonged to failed before claiming
        // (a validation error, say). The intent expires with that
        // generation instead of pausing the next start.
        let mut controls = JobControls::default();
        let generation = controls.note_starting("job").unwrap();
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        controls.end_starting("job", generation);
        let generation = controls.note_starting("job").unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
        controls.end_starting("job", generation);
    }

    #[test]
    fn due_queued_pause_expires_if_that_start_never_claims() {
        let mut controls = JobControls::default();
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        let generation = controls.note_starting("job").unwrap();
        controls.end_starting("job", generation);
        let generation = controls.note_starting("job").unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
        controls.end_starting("job", generation);
    }

    #[test]
    fn stale_pause_intent_is_dropped_at_the_next_start() {
        // A pause tied to a generation that is no longer starting
        // must not apply to a later start, however it survived.
        let mut controls = JobControls::default();
        let generation = controls.note_starting("job").unwrap();
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        // Simulate the entry vanishing without the expiry running.
        controls.starting.remove("job");
        let _ = generation;
        let generation = controls.note_starting("job").unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
        controls.end_starting("job", generation);
    }

    #[test]
    fn cancel_upgrades_pause_and_pause_never_downgrades_cancel() {
        let mut controls = JobControls::default();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(controls.pause("job", false), PauseOutcome::Sent);
        assert_eq!(*control_rx.borrow(), DownloadControl::Paused);
        assert!(controls.cancel("job"));
        assert_eq!(*control_rx.borrow(), DownloadControl::Cancelled);
        // The sender stays registered until the outcome is
        // reported, so a second cancel routes the same way and a
        // late pause cannot resurrect the job as Paused.
        assert!(controls.cancel("job"));
        assert_eq!(controls.pause("job", true), PauseOutcome::AlreadyCancelling);
        assert_eq!(*control_rx.borrow(), DownloadControl::Cancelled);
    }

    #[test]
    fn cancel_before_claim_applies_at_claim() {
        let mut controls = JobControls::default();
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        assert!(!controls.cancel("job"));
        assert!(controls.has_pending_cancel("job"));
        assert_eq!(controls.pause("job", true), PauseOutcome::AlreadyCancelling);
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Cancelled);
        assert!(!controls.has_pending_cancel("job"));
    }

    #[test]
    fn cancel_queued_before_claim_aborts_the_claim() {
        // The dispatcher is preparing the start (starting entry
        // held, channel not yet claimed) when the queued cancel
        // lands: the claim sees the pending cancel.
        let mut controls = JobControls::default();
        let generation = controls.note_starting("job").unwrap();
        controls.cancel_queued("job");
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Cancelled);
        controls.end_starting("job", generation);
    }

    #[test]
    fn cancel_queued_with_a_live_channel_sends_the_cancel() {
        let mut controls = JobControls::default();
        let control_rx = claim(&mut controls, "job");
        controls.cancel_queued("job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Cancelled);
        assert!(!controls.has_pending_cancel("job"));
    }

    #[test]
    fn cleared_pause_does_not_pause_the_resume() {
        let mut controls = JobControls::default();
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        controls.clear_pending_pause("job");
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
    }

    #[test]
    fn second_claim_refused_while_live_and_stale_sender_replaced() {
        let mut controls = JobControls::default();
        let control_rx = claim(&mut controls, "job");
        let (second_tx, _second_rx) = watch::channel(DownloadControl::Running);
        assert!(controls.claim("job", second_tx).is_err());
        assert!(controls.has_live("job"));
        // Task ended without removing its sender: the stale entry
        // neither blocks a resume nor takes a pause.
        drop(control_rx);
        assert!(!controls.has_live("job"));
        assert_eq!(controls.pause("job", false), PauseOutcome::NotActive);
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
    }

    #[test]
    fn remove_refused_while_starting_or_live() {
        let mut controls = JobControls::default();
        let generation = controls.note_starting("job").unwrap();
        assert!(controls.begin_remove("job").is_err());
        assert!(!controls.is_removed("job"));
        controls.end_starting("job", generation);
        let control_rx = claim(&mut controls, "job");
        assert!(controls.begin_remove("job").is_err());
        controls.remove("job");
        drop(control_rx);
        assert!(controls.begin_remove("job").is_ok());
    }

    #[test]
    fn removed_job_claim_aborts_and_stays_removed() {
        // A queued job removed while the dispatcher was preparing
        // its start: the start claims after the row is gone and
        // must abort, and a second prepared start must abort too.
        let mut controls = JobControls::default();
        assert!(controls.begin_remove("job").is_ok());
        controls.clear_pending_cancel("job");
        let generation = controls.note_starting("job").unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Cancelled);
        controls.remove("job");
        drop(control_rx);
        controls.end_starting("job", generation);
        let generation = controls.note_starting("job").unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Cancelled);
        controls.end_starting("job", generation);
        assert_eq!(controls.pause("job", true), PauseOutcome::AlreadyCancelling);
    }

    #[test]
    fn failed_remove_rolls_the_tombstone_back() {
        let mut controls = JobControls::default();
        assert!(controls.begin_remove("job").is_ok());
        controls.cancel_remove("job");
        assert!(!controls.is_removed("job"));
        assert!(!controls.has_pending_cancel("job"));
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
    }

    #[test]
    fn nested_starting_holders_share_one_generation() {
        // A browser slot claim wraps the start command: the inner
        // holder ending must not expire the entry or a pause
        // queued for the start.
        let mut controls = JobControls::default();
        let outer = controls.note_starting("job").unwrap();
        let inner = controls.note_starting("job").unwrap();
        assert_eq!(outer, inner);
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        controls.end_starting("job", inner);
        assert!(controls.is_starting("job"));
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Paused);
        controls.end_starting("job", outer);
        assert!(!controls.is_starting("job"));
    }

    #[test]
    fn browser_claims_stop_at_the_limit() {
        let mut controls = JobControls::default();
        assert!(controls.claim_browser_slot("a", Some(2), &ids(&[]), false).is_some());
        assert!(controls.claim_browser_slot("b", Some(2), &ids(&[]), false).is_some());
        assert!(controls.claim_browser_slot("c", Some(2), &ids(&[]), false).is_none());
    }

    #[test]
    fn live_and_starting_jobs_both_count() {
        let mut controls = JobControls::default();
        let _live_rx = claim(&mut controls, "live");
        controls.note_starting("starting").unwrap();
        assert!(controls.claim_browser_slot("c", Some(2), &ids(&[]), false).is_none());
        // The same job live and starting is one transfer, not two.
        let mut controls = JobControls::default();
        let _live_rx = claim(&mut controls, "starting");
        controls.note_starting("starting").unwrap();
        assert!(controls.claim_browser_slot("c", Some(2), &ids(&[]), false).is_some());
    }

    #[test]
    fn active_jobs_cover_starting_live_and_finishing_once() {
        let mut controls = JobControls::default();
        assert!(controls.active_job_ids().is_empty());
        controls.note_starting("starting").unwrap();
        let _live_rx = claim(&mut controls, "live");
        controls.note_finishing("finishing");
        // One job holding all three entries is still one job.
        controls.note_starting("live").unwrap();
        controls.note_finishing("live");
        assert_eq!(
            controls.active_job_ids(),
            ids(&["starting", "live", "finishing"])
        );
    }

    #[test]
    fn active_jobs_leave_out_queued_paused_and_stale() {
        let mut controls = JobControls::default();
        // A pause queued for a job waiting to start is not a
        // transfer a close would interrupt.
        assert_eq!(controls.pause("queued", true), PauseOutcome::Queued);
        // A settled pause removed its channel at the finish.
        let _paused_rx = claim(&mut controls, "paused");
        controls.finish_task("paused");
        // A sender whose receiver dropped is stale, not live.
        let stale_rx = claim(&mut controls, "stale");
        drop(stale_rx);
        assert!(controls.active_job_ids().is_empty());
    }

    #[test]
    fn closing_refuses_new_starts_but_not_nested_holders() {
        let mut controls = JobControls::default();
        // A pause queued for a job waiting to start survives a
        // refused start: the refusal records nothing.
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        controls.begin_closing();
        assert!(controls.is_closing());
        assert_eq!(controls.note_starting("job"), None);
        assert!(!controls.is_starting("job"));
        // A browser start queues instead of starting, and the
        // refused claim clears no pause.
        assert!(controls
            .claim_browser_slot("job", Some(2), &ids(&[]), true)
            .is_none());
        assert!(!controls.is_starting("job"));
        // Declining the warning allows starts again, and the
        // queued pause still belongs to that start.
        controls.cancel_closing();
        assert!(!controls.is_closing());
        let generation = controls.note_starting("job").unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Paused);
        // Once the close is decided again, a nested holder of
        // the run already counted is not refused: the browser
        // claim wrapping its start command and the command
        // itself hold the same entry.
        controls.begin_closing();
        assert_eq!(controls.note_starting("job"), Some(generation));
        assert_eq!(
            controls.claim_browser_slot("job", Some(2), &ids(&[]), false),
            Some(generation)
        );
        // A different job is still a new start, by note or by
        // a bare channel claim.
        assert_eq!(controls.note_starting("other"), None);
        let (other_tx, _other_rx) = watch::channel(DownloadControl::Running);
        assert!(controls.claim("other", other_tx).is_err());
        assert!(!controls.has_live("other"));
        controls.end_starting("job", generation);
    }

    #[test]
    fn incarnation_is_stable_for_one_run_and_fresh_on_restart() {
        let mut controls = JobControls::default();
        let generation = controls.note_starting("job").unwrap();
        let warned = controls.active_incarnations();
        assert_eq!(warned.get("job"), Some(&generation));
        // Claiming the channel and spawning the task keep the
        // same incarnation, and it survives the start command
        // returning.
        let control_rx = claim(&mut controls, "job");
        assert_eq!(controls.active_incarnations(), warned);
        let finishing = controls.note_finishing("job");
        assert_eq!(controls.active_incarnations(), warned);
        controls.end_starting("job", generation);
        assert_eq!(controls.active_incarnations(), warned);
        // The run ends and the same id starts again while a
        // warning is up: the snapshot must not read as the run
        // that was warned about.
        controls.finish_task("job");
        controls.end_finishing("job", finishing);
        drop(control_rx);
        assert!(controls.active_incarnations().is_empty());
        let restarted = controls.note_starting("job").unwrap();
        assert_ne!(restarted, generation);
        let fresh = controls.active_incarnations();
        assert_eq!(fresh.get("job"), Some(&restarted));
        assert_ne!(fresh, warned);
        controls.end_starting("job", restarted);
    }

    #[test]
    fn incarnations_leave_out_a_stale_sender() {
        let mut controls = JobControls::default();
        let control_rx = claim(&mut controls, "job");
        assert!(controls.active_incarnations().contains_key("job"));
        drop(control_rx);
        assert!(controls.active_incarnations().is_empty());
    }

    #[test]
    fn due_queued_jobs_hold_their_slots() {
        let mut controls = JobControls::default();
        let _live_rx = claim(&mut controls, "live");
        assert!(controls
            .claim_browser_slot("c", Some(2), &ids(&["queued"]), false)
            .is_none());
        // A queued job resuming itself is not waiting behind itself.
        assert!(controls
            .claim_browser_slot("queued", Some(2), &ids(&["queued"]), false)
            .is_some());
    }

    #[test]
    fn unknown_limit_queues_instead_of_guessing() {
        let mut controls = JobControls::default();
        assert!(controls.claim_browser_slot("a", None, &ids(&[]), false).is_none());
        assert!(!controls.is_starting("a"));
    }

    #[test]
    fn resume_claim_clears_the_queued_pause_only_when_it_lands() {
        // A pause queued while the job waited must not pause the
        // resume the user asked for, but a claim refused at the
        // limit clears nothing: the queued flip that follows is
        // what overrides the pause, and only once it lands.
        let mut controls = JobControls::default();
        assert_eq!(controls.pause("job", true), PauseOutcome::Queued);
        assert!(controls
            .claim_browser_slot("job", Some(1), &ids(&["other"]), true)
            .is_none());
        let generation = controls
            .claim_browser_slot("job", Some(2), &ids(&["other"]), true)
            .unwrap();
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
        // A pause landing after the claim is the newer intent and
        // still reaches this start.
        assert_eq!(controls.pause("job", true), PauseOutcome::Sent);
        assert_eq!(*control_rx.borrow(), DownloadControl::Paused);
        controls.end_starting("job", generation);
    }

    #[test]
    fn own_starting_entry_is_not_a_live_task() {
        // The browser start failure path holds its slot while it
        // decides whether the pre-stored session row may flip to
        // Failed: its own starting entry must not read as another
        // task owning the job, or the row stays Downloading.
        let mut controls = JobControls::default();
        let generation = controls.note_starting("job").unwrap();
        assert!(controls.starting_or_live("job"));
        assert!(!controls.live_or_finishing("job"));
        let control_rx = claim(&mut controls, "job");
        assert!(controls.live_or_finishing("job"));
        drop(control_rx);
        controls.remove("job");
        assert!(!controls.live_or_finishing("job"));
        controls.note_finishing("job");
        assert!(controls.live_or_finishing("job"));
        controls.end_starting("job", generation);
    }

    #[test]
    fn remove_and_cancel_cleanup_suppress_a_queued_echo() {
        // Both cleanups leave the durable row reading Queued while
        // files are deleted; the tombstone and the pending cancel
        // are what a queued echo checks before resurrecting it.
        let mut controls = JobControls::default();
        assert!(!controls.is_removed_or_cancelling("job"));
        assert!(controls.begin_remove("job").is_ok());
        assert!(controls.is_removed_or_cancelling("job"));
        let mut controls = JobControls::default();
        assert!(!controls.cancel("job"));
        assert!(controls.is_removed_or_cancelling("job"));
        controls.clear_pending_cancel("job");
        assert!(!controls.is_removed_or_cancelling("job"));
    }

    #[test]
    fn finishing_task_owns_the_job_after_its_receivers_drop() {
        // The transfer returned and its receiver dropped, but the
        // finish report has not landed: the job is still owned.
        // A resume claim, a remove and a browser slot must all
        // see it, and a pause records nothing for a later start.
        let mut controls = JobControls::default();
        let control_rx = claim(&mut controls, "job");
        let generation = controls.note_finishing("job");
        drop(control_rx);
        assert!(!controls.has_live("job"));
        assert!(controls.starting_or_live("job"));
        let (second_tx, _second_rx) = watch::channel(DownloadControl::Running);
        assert!(controls.claim("job", second_tx).is_err());
        assert!(controls.begin_remove("job").is_err());
        assert!(controls
            .claim_browser_slot("other", Some(1), &ids(&[]), false)
            .is_none());
        assert_eq!(controls.pause("job", true), PauseOutcome::Sent);
        controls.finish_task("job");
        controls.end_finishing("job", generation);
        assert!(!controls.is_finishing("job"));
        // The pause during the finish did not leak: the next
        // start runs, and the remove gate is open again.
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
        drop(control_rx);
        controls.remove("job");
        assert!(controls.begin_remove("job").is_ok());
    }

    #[test]
    fn cancel_while_finishing_reaches_the_finish_not_cleanup() {
        // With every receiver dropped the cancel still routes to
        // the task: it returns true so the caller skips the
        // cleanup branch that deletes files, and the pending
        // cancel is what the finish path reads. The finish
        // clears it, so a later resume is not refused forever.
        let mut controls = JobControls::default();
        let control_rx = claim(&mut controls, "job");
        controls.note_finishing("job");
        drop(control_rx);
        assert!(controls.cancel("job"));
        assert!(controls.has_pending_cancel("job"));
        assert_eq!(controls.pause("job", true), PauseOutcome::AlreadyCancelling);
        let (second_tx, _second_rx) = watch::channel(DownloadControl::Running);
        assert!(controls.claim("job", second_tx).is_err());
        controls.finish_task("job");
        assert!(!controls.has_pending_cancel("job"));
        let control_rx = claim(&mut controls, "job");
        assert_eq!(*control_rx.borrow(), DownloadControl::Running);
    }

    #[test]
    fn stale_finishing_guard_cannot_clear_a_later_task() {
        let mut controls = JobControls::default();
        let first = controls.note_finishing("job");
        controls.finish_task("job");
        let second = controls.note_finishing("job");
        controls.end_finishing("job", first);
        assert!(controls.is_finishing("job"));
        controls.end_finishing("job", second);
        assert!(!controls.is_finishing("job"));
    }

    #[test]
    fn finish_action_lets_completed_win_and_cancel_delete() {
        assert_eq!(
            finish_action(Some(DownloadOutcome::Completed), true, false),
            FinishAction::Completed
        );
        assert_eq!(
            finish_action(Some(DownloadOutcome::Paused), true, false),
            FinishAction::CancelledDeleting
        );
        assert_eq!(
            finish_action(None, true, false),
            FinishAction::CancelledDeleting
        );
        // A live recording keeps its partial file either way.
        assert_eq!(
            finish_action(Some(DownloadOutcome::Paused), true, true),
            FinishAction::Cancelled
        );
        assert_eq!(finish_action(None, true, true), FinishAction::Cancelled);
        assert_eq!(
            finish_action(Some(DownloadOutcome::Paused), false, false),
            FinishAction::Paused
        );
        assert_eq!(finish_action(None, false, false), FinishAction::Failed);
        assert_eq!(
            finish_action(Some(DownloadOutcome::Cancelled), false, false),
            FinishAction::Cancelled
        );
    }
}
