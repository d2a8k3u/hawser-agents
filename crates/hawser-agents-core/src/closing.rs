use crate::canonical::{self, Canonical};
use crate::journal::Entry;
use crate::policy::StopReason;
use crate::step::StepBuilder;
use crate::tree::Tree;

pub(crate) const CLOSE_CHILD: &str = "close_child";
pub(crate) const ALREADY_CLOSING: &str = "close: the run is already closing its children";
pub(crate) const ALREADY_FINISHED: &str = "close: the run has already finished";

pub(crate) struct Terminal {
    pub(crate) reason: StopReason,
    pub(crate) tool: Option<String>,
    pub(crate) step: Option<String>,
}

impl Terminal {
    pub(crate) fn of(reason: StopReason) -> Terminal {
        Terminal {
            reason,
            tool: None,
            step: None,
        }
    }

    pub(crate) fn journal(&self, step: &mut StepBuilder) -> StopReason {
        step.entry(Entry::RunStopped {
            reason: self.reason,
            tool: self.tool.as_deref(),
            step: self.step.as_deref(),
        });
        self.reason
    }
}

struct ClosingChild<H> {
    child_run: u64,
    close: u64,
    held: H,
}

pub(crate) struct Closing<H> {
    children: Vec<ClosingChild<H>>,
    then: Terminal,
}

pub(crate) enum ClosingEffect<'a, H> {
    Child(&'a H),
    CloseChild(Canonical),
}

pub(crate) enum Stopping<H> {
    Stopped(StopReason),
    Closing(Closing<H>),
}

impl<H> Closing<H> {
    pub(crate) fn begin(
        step: &mut StepBuilder,
        tree: &Tree,
        then: Terminal,
        children: impl IntoIterator<Item = (u64, H)>,
    ) -> Stopping<H> {
        let children: Vec<ClosingChild<H>> = children
            .into_iter()
            .map(|(child_run, held)| ClosingChild {
                child_run,
                close: step.effect(Entry::CloseChild {
                    effect: child_run,
                    run_id: &tree.child(child_run).run_id,
                }),
                held,
            })
            .collect();
        if children.is_empty() {
            Stopping::Stopped(then.journal(step))
        } else {
            Stopping::Closing(Closing { children, then })
        }
    }

    pub(crate) fn position_of(&self, child_run: u64) -> Option<usize> {
        self.children
            .iter()
            .position(|child| child.child_run == child_run)
    }

    pub(crate) fn settle(&mut self, child_run: u64, step: &mut StepBuilder) -> Option<StopReason> {
        self.children.retain(|child| child.child_run != child_run);
        self.children.is_empty().then(|| self.then.journal(step))
    }

    pub(crate) fn outstanding_effects(&self) -> Vec<u64> {
        self.children
            .iter()
            .map(|child| child.child_run)
            .chain(self.children.iter().map(|child| child.close))
            .collect()
    }

    pub(crate) fn effect(&self, tree: &Tree, seq: u64) -> ClosingEffect<'_, H> {
        let child = self
            .children
            .iter()
            .find(|child| child.close == seq || child.child_run == seq)
            .unwrap_or_else(|| panic!("effect {seq} is not outstanding"));
        if child.child_run == seq {
            return ClosingEffect::Child(&child.held);
        }
        ClosingEffect::CloseChild(canonical::object(&[
            (
                "run_id",
                canonical::string(&tree.child(child.child_run).run_id).as_str(),
            ),
            ("seq", seq.to_string().as_str()),
            ("type", canonical::string(CLOSE_CHILD).as_str()),
        ]))
    }
}
