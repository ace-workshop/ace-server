//! 固定测试夹具的预编译装配。测试选择服务私有配置，不从 TOML 执行动作。
use ace_server_sdk::{Bootstrap, StartupSlot, Status};

const I_REMOTE_A: &[&str] = &["a-members", "a-kv", "a-app", "a-third", "a-admin"];
const I_REMOTE_B: &[&str] = &["b-members", "b-pg"];

fn start(boot: &mut Bootstrap<'_>) -> Result<(), Status> {
    if let Some(slots) = i_remote_slots(|name| boot.configured(name))? {
        return in_order(boot, slots);
    }
    if boot.configured("a-kv") {
        return if boot.configured("a-pg") {
            in_order(boot, &["a-pg", "a-kv", "a-app", "a-third", "a-admin"])
        } else {
            in_order(boot, &["a-kv", "a-app", "a-third", "a-admin"])
        };
    }
    if boot.configured("owner") {
        return in_order(boot, &["owner", "other"]);
    }
    if boot.configured("policy") {
        return in_order(boot, &["policy"]);
    }
    if boot.configured("echo0") {
        return if boot.configured("caller0") {
            in_order(
                boot,
                &[
                    "caller0", "echo0", "caller1", "echo1", "caller2", "echo2", "caller3", "echo3",
                ],
            )
        } else {
            in_order(boot, &["echo0"])
        };
    }
    if boot.configured("boot") {
        return if boot.configured("second") {
            in_order(boot, &["boot", "second"])
        } else {
            in_order(boot, &["boot"])
        };
    }
    if boot.configured("cluster") {
        return node(boot, "cluster");
    }
    if boot.configured("members") {
        return node(boot, "members");
    }
    let echo = boot.reserve("echo")?;
    let caller = boot.reserve("caller")?;
    let handoff = boot.reserve("handoff")?;
    boot.create(echo)?;
    boot.create(caller)?;
    if boot.configured("wrong-order") {
        boot.start(caller, &[])?; // 必须在 Created 拒绝；不能让 driver 隐式 Prepare。
    }
    boot.prepare(caller, &[echo])?;
    boot.prepare(echo, &[])?;
    boot.start(echo, &[])?;
    boot.start(caller, &[])?;
    boot.start_service(handoff)?;
    Ok(())
}
fn i_remote_slots(
    configured: impl Fn(&str) -> bool,
) -> Result<Option<&'static [&'static str]>, Status> {
    let slots = match (
        configured("a-members"),
        I_REMOTE_B.iter().any(|name| configured(name)),
    ) {
        (false, false) => return Ok(None),
        (true, false) => I_REMOTE_A,
        (false, true) if !I_REMOTE_A.iter().any(|name| configured(name)) => I_REMOTE_B,
        _ => return Err(Status::PROTOCOL),
    };
    // 不把缺槽或混装的 i_remote 解释成同机 I；全部原槽须在任何 Create 前确定。
    if configured("a-pg") || !slots.iter().all(|name| configured(name)) {
        return Err(Status::PROTOCOL);
    }
    Ok(Some(slots))
}

fn in_order(boot: &mut Bootstrap<'_>, names: &[&str]) -> Result<(), Status> {
    let slots = names
        .iter()
        .map(|name| boot.reserve(name))
        .collect::<Result<Vec<_>, _>>()?;
    for slot in slots {
        boot.start_service(slot)?;
    }
    Ok(())
}
fn optional(boot: &mut Bootstrap<'_>, name: &str) -> Result<Option<StartupSlot>, Status> {
    boot.configured(name)
        .then(|| boot.reserve(name))
        .transpose()
}
fn node(boot: &mut Bootstrap<'_>, members_key: &str) -> Result<(), Status> {
    let observer = optional(boot, "observer")?;
    let annex = optional(boot, "annex")?;
    let early_gate = optional(boot, "subscription-gate")?;
    let members = boot.reserve(members_key)?;
    let echo = optional(boot, "echo")?;
    let caller = optional(boot, "caller")?;
    let player = optional(boot, "example.player")?;
    let policy = optional(boot, "admission")?;
    let sessions = optional(boot, "watchdog")?;
    let gate = if early_gate.is_some() {
        early_gate
    } else {
        optional(boot, "gateway")?
    };
    let last = optional(boot, "last")?;
    for slot in observer
        .into_iter()
        .chain(annex)
        .chain(early_gate)
        .chain(echo)
        .chain(caller)
    {
        boot.create(slot)?;
        if Some(slot) == observer {
            boot.prepare(slot, &[])?;
            boot.start(slot, &[])?;
        }
    }
    boot.create(members)?;
    let leave: Vec<_> = early_gate.into_iter().chain(echo).collect();
    boot.prepare(members, &leave)?;
    boot.start(members, &[])?;
    for slot in echo.into_iter().chain(caller) {
        boot.prepare(slot, &[])?;
        boot.start(slot, &[])?;
    }
    for slot in player.into_iter().chain(policy) {
        boot.start_service(slot)?;
    }
    if let (Some(gate), Some(sessions)) = (gate, sessions) {
        boot.create(sessions)?;
        if early_gate.is_none() {
            boot.create(gate)?;
        }
        boot.prepare(gate, &[])?;
        let targets: Vec<_> = [gate]
            .into_iter()
            .chain(annex)
            .chain(echo)
            .chain(player)
            .chain(policy)
            .collect();
        boot.prepare(sessions, &targets)?;
        boot.start(sessions, &[])?;
        let targets: Vec<_> = [sessions].into_iter().chain(echo).chain(player).collect();
        boot.start(gate, &targets)?;
        if let Some(annex) = annex {
            boot.prepare(annex, &[])?;
            boot.start(annex, &[sessions])?;
        }
    }
    if let Some(last) = last {
        boot.start_service(last)?;
    }
    Ok(())
}

ace_server_sdk::export_bootstrap!(start);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn i_remote_preselects_complete_disjoint_startup_slots() {
        let select = |slots: &[&str]| i_remote_slots(|name| slots.contains(&name));
        assert_eq!(
            select(&["a-app", "a-admin", "a-members", "a-third", "a-kv"]),
            Ok(Some(
                ["a-members", "a-kv", "a-app", "a-third", "a-admin"].as_slice()
            ))
        );
        assert_eq!(
            select(&["b-pg", "b-members"]),
            Ok(Some(["b-members", "b-pg"].as_slice()))
        );
        assert_eq!(select(&["a-pg", "a-kv"]), Ok(None));
        assert_eq!(select(&["a-members", "a-kv"]), Err(Status::PROTOCOL));
        assert_eq!(
            select(&["b-members", "b-pg", "a-pg"]),
            Err(Status::PROTOCOL)
        );
        assert_eq!(
            select(&["a-members", "b-members", "b-pg"]),
            Err(Status::PROTOCOL)
        );
    }
}
