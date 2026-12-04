//! 本机清单启动期的只读实例关系检查；不经过投递、Select 或订阅登记路径。
use super::*;
use crate::loader::find_method;

pub(super) static API: StartupPeerCheck = StartupPeerCheck {
    version: STARTUP_PEER_CHECK_VERSION,
    check,
};

extern "C" fn check(key: u64, target: u64, required: StartupPeer<'_>) -> Status {
    guard(|| {
        ACTIVE
            .get()
            .and_then(Weak::upgrade)
            .ok_or(Status::STOPPED)
            .and_then(|c| c.check_startup_peer(key, target, required))
            .err()
            .unwrap_or(Status::OK)
    })
}

impl Core {
    fn check_startup_peer(
        &self,
        key: u64,
        target: u64,
        required: StartupPeer<'_>,
    ) -> Result<(), Status> {
        let s = lock(&self.state);
        let phase = s.phase(key)?;
        if s.published || s.closing || !matches!(phase, Phase::Preparing | Phase::Starting) {
            return Err(Status::NOT_READY);
        }
        let caller = s.actor(key)?;
        // 只核本动作传入的原槽；不存在、未指定及本人不泄露其它本机地址。
        let dst = s.key(target).map_err(|_| Status::DENIED)?;
        if !caller.startup_targets.contains(&dst) {
            return Err(Status::DENIED);
        }
        let peer = s.actor(dst)?;
        let target_phase = s.phase(dst)?;
        if let Some(e) = target_phase.ending() {
            return Err(e);
        }
        if target_phase != Phase::Running
            && (phase == Phase::Starting
                || !matches!(target_phase, Phase::Created | Phase::Prepared))
        {
            return Err(Status::NOT_READY);
        }
        let from = caller.spec.implementation;
        let to = peer.spec.implementation;
        let player_entry = peer.spec.grants.player_entry;
        let source = caller.address.ok_or(Status::NOT_READY)?.bits();
        let subscribed = peer
            .subs
            .values()
            .any(|sub| !sub.gone && sub.target == source);
        drop(s); // 此后只比较两份常驻描述表，不在账本锁内扫描方法。
        check_methods(from, to, required.send_methods.as_slice())?;
        check_methods(to, from, required.receive_methods.as_slice())?;
        if required.require_player_entry && !player_entry {
            return Err(Status::DENIED);
        }
        if required.require_subscription && !subscribed {
            return Err(Status::NOT_READY);
        }
        Ok(())
    }
}

fn check_methods(from: &Descriptor, to: &Descriptor, keys: &[u32]) -> Result<(), Status> {
    if keys.len() > from.methods.len().min(to.methods.len()) {
        return Err(Status::PROTOCOL);
    }
    for &key in keys {
        let send = find_method(from, key).map_err(|_| Status::PROTOCOL)?;
        let recv = find_method(to, key).map_err(|_| Status::PROTOCOL)?;
        if send.directions & 2 == 0 || recv.directions & 1 == 0 || send.wire != recv.wire {
            return Err(Status::PROTOCOL);
        }
        if send.peer_control != PeerAccess::None || recv.peer_control != PeerAccess::None {
            return Err(Status::DENIED);
        }
    }
    Ok(())
}
