use kairo_sdk::{Attempt, Options, SuspendResult};

type Job = fn() -> Result<(), Box<dyn std::error::Error>>;

fn train_under_kairo() -> Result<(), Box<dyn std::error::Error>> {
    let attempt = Attempt::from_env()?.expect("run me under Kairo");
    let session = attempt.start(Options::default());
    for step in 0..1000u64 {
        session.set_progress(serde_json::json!({"unit": "steps", "current": step, "total": 1000}));
        let stop = session
            .safe_point(|_request| Ok::<_, std::io::Error>(SuspendResult::new(format!("ckpt://step-{step}"))))?;
        if stop {
            break;
        }
    }
    Ok(())
}

fn report_a_phase() -> Result<(), Box<dyn std::error::Error>> {
    let p = kairo_sdk::phase("bytes", Some(1 << 30), "span-synth build");
    p.add(4096);
    drop(p);
    Ok(())
}

#[test]
fn the_session_and_reporter_apis_compile_as_a_job_uses_them() {
    let jobs: [Job; 2] = [train_under_kairo, report_a_phase];
    assert_eq!(jobs.len(), 2);
}
