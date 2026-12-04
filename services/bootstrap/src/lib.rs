//! 默认节点的一次性装配。服务仍用自身的 driver 核对配对、监听和准入。
use ace_server_sdk::{Bootstrap, Status};

fn start(boot: &mut Bootstrap<'_>) -> Result<(), Status> {
    let members = boot.reserve("cluster")?;
    let player = boot.reserve("example.player")?;
    let policy = boot
        .configured("admission")
        .then(|| boot.reserve("admission"))
        .transpose()?;
    let sessions = boot.reserve("watchdog")?;
    let gate = boot.reserve("gateway")?;
    boot.start_service(members)?;
    boot.start_service(player)?;
    if let Some(policy) = policy {
        boot.start_service(policy)?;
    }
    boot.create(sessions)?;
    boot.create(gate)?;
    boot.prepare(gate, &[])?;
    let mut targets = vec![gate, player];
    targets.extend(policy);
    boot.prepare(sessions, &targets)?;
    boot.start(sessions, &[])?;
    boot.start(gate, &[sessions, player])?;
    Ok(())
}

ace_server_sdk::export_bootstrap!(start);
