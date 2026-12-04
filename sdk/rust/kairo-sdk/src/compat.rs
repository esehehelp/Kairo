use crate::report::{phase, Reporter};

pub struct Progress {
    reporter: Reporter,
}

impl Progress {
    pub fn start(unit: &str, total: Option<u64>, message: &str) -> Progress {
        Progress { reporter: phase(unit, total, message) }
    }

    pub fn set(&self, current: u64) {
        self.reporter.set(current);
    }

    pub fn add(&self, n: u64) {
        self.reporter.add(n);
    }

    pub fn set_total(&self, total: u64) {
        self.reporter.set_total(total);
    }
}
