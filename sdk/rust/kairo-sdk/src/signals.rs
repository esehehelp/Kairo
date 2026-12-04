use std::sync::atomic::{AtomicBool, Ordering};

static STOP: AtomicBool = AtomicBool::new(false);

pub fn request_stop() {
    STOP.store(true, Ordering::SeqCst);
}

pub fn stop_requested() -> bool {
    STOP.load(Ordering::SeqCst)
}

#[cfg(feature = "signals")]
pub fn install_stop_handlers() -> std::io::Result<()> {
    os::install()
}

#[cfg(all(feature = "signals", unix))]
mod os {
    extern "C" fn on_signal(_: libc::c_int) {
        super::request_stop();
    }

    pub(super) fn install() -> std::io::Result<()> {
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = on_signal as extern "C" fn(libc::c_int) as libc::sighandler_t;
            action.sa_flags = libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);
            if libc::sigaction(libc::SIGTERM, &action, std::ptr::null_mut()) != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    }
}

#[cfg(all(feature = "signals", not(unix)))]
mod os {
    pub(super) fn install() -> std::io::Result<()> {
        Ok(())
    }
}
