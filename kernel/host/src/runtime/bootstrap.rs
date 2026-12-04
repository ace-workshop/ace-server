//! 一次同步 Rust 引导，复用原实例账本、driver 和动作期限。
use super::*;
use abi_stable::std_types::RSlice;
use deployment::{PublishedSlot, StartupTable};
use std::collections::BTreeSet;

struct Slot {
    name: String,
    alias: String,
    phase: watch::Receiver<Phase>,
}
struct Start<'a> {
    node: &'a Node,
    stop: watch::Receiver<StopStage>,
    deploy: Option<Deployment>,
    slots: BTreeMap<u64, Slot>,
    sealed: bool,
    failure: Option<Status>,
}
impl Start<'_> {
    fn reserve(&mut self, name: &str) -> Result<u64, Status> {
        if self.sealed || self.slots.values().any(|slot| slot.name == name) {
            return Err(Status::PROTOCOL);
        }
        let c = &self.node.core;
        let mut spec = c.spec(name, true)?;
        let alias = spec.alias.clone().ok_or(Status::PROTOCOL)?;
        spec.startup_input = self.deploy.as_mut().and_then(|d| d.inputs.remove(&alias));
        let mut s = lock(&c.state);
        self.open(&s)?;
        let (key, phase) = c.reserve(&mut s, spec, false)?;
        self.slots.insert(
            key,
            Slot {
                name: name.into(),
                alias,
                phase,
            },
        );
        Ok(key)
    }
    fn open(&self, s: &State) -> Result<(), Status> {
        if s.closing || *self.stop.borrow() != StopStage::Open {
            return Err(Status::STOPPED);
        }
        Ok(())
    }
    fn seal(&mut self) -> Result<(), Status> {
        let c = &self.node.core;
        if self.slots.is_empty()
            || self.deploy.as_ref().is_some_and(|d| !d.inputs.is_empty())
            || c.service_config.iter().any(|(name, cfg)| {
                cfg.protected() && !self.slots.values().any(|slot| &slot.name == name)
            })
            || c.stop_config
                .aliases()
                .any(|name| !self.slots.values().any(|slot| slot.alias == name))
        {
            return Err(Status::PROTOCOL);
        }
        self.sealed = true;
        Ok(())
    }
    fn act(&mut self, key: u64, action: Kind, targets: &[u64]) -> Result<u64, Status> {
        if !self.slots.contains_key(&key) || targets.len() > self.slots.len() {
            return Err(Status::PROTOCOL);
        }
        let (before, after) = match action {
            Kind::Create => (Phase::Reserved, Phase::Created),
            Kind::Prepare => (Phase::Created, Phase::Prepared),
            Kind::Start => (Phase::Prepared, Phase::AwaitingClaim),
        };
        if !self.sealed {
            if action != Kind::Create {
                return Err(Status::PROTOCOL);
            }
            self.seal()?;
        }
        let c = &self.node.core;
        {
            let mut s = lock(&c.state);
            self.open(&s)?;
            let phase = s.phase(key)?;
            if phase != before {
                return Err(phase.ending().unwrap_or(Status::PROTOCOL));
            }
            let mut seen = BTreeSet::new();
            for &target in targets {
                if key == target || !self.slots.contains_key(&target) || !seen.insert(target) {
                    return Err(Status::PROTOCOL);
                }
                let phase = s.phase(target)?;
                if let Some(e) = phase.ending() {
                    return Err(e);
                }
                if phase != Phase::Running
                    && (action == Kind::Start || !matches!(phase, Phase::Created | Phase::Prepared))
                {
                    return Err(Status::NOT_READY);
                }
            }
            // 阶段、原槽、关闭状态和输入先在同一锁内裁决，错序不写 goal、不开始时钟。
            let actor = s.actor_mut(key)?;
            actor.startup_targets.extend_from_slice(targets);
            actor.goal = Some(action);
            actor.deadline = Some(Instant::now() + Duration::from_millis(c.b.timeout_ms.get()));
            actor.signal.notify_one();
        }
        let rx = &mut self.slots.get_mut(&key).ok_or(Status::PROTOCOL)?.phase;
        let phase = c.rt.block_on(async {
            tokio::select! {
                biased;
                _ = self.stop.wait_for(|p| *p != StopStage::Open) => Err(Status::STOPPED),
                r = rx.wait_for(|p| *p == after || p.ending().is_some()) => r.map(|p| *p).map_err(|_| Status::STOPPED),
            }
        })?;
        if let Some(e) = phase.ending() {
            return Err(e);
        }
        if action == Kind::Start {
            let mut s = lock(&c.state);
            self.open(&s)?;
            return s.publish(key);
        }
        Ok(0)
    }
    fn publish(self) -> Result<Option<(Deployment, StartupTable)>, Status> {
        if !self.sealed {
            return Err(Status::PROTOCOL);
        }
        let c = &self.node.core;
        let mut s = lock(&c.state);
        self.open(&s)?;
        let mut slots = Vec::new();
        for (&key, slot) in &self.slots {
            s.running(key)?;
            let a = s.actor(key)?;
            if !a.startup_slot || a.spec.startup_input.is_some() {
                return Err(Status::PROTOCOL);
            }
            if self.deploy.is_some() {
                slots.push(PublishedSlot {
                    alias: slot.alias.clone(),
                    implementation: a.spec.implementation.implementation.as_str().into(),
                    address: a.address.ok_or(Status::NOT_READY)?,
                });
            }
        }
        s.published = true;
        s.net.streams.published();
        s.publish_peers();
        s.net.resume_accept();
        Ok(self.deploy.map(|d| {
            (
                d,
                StartupTable {
                    pid: std::process::id(),
                    node: c.node,
                    boot: c.boot,
                    slots,
                },
            )
        }))
    }
}

fn operate(
    raw: *mut (),
    out: &mut u64,
    action: impl FnOnce(&mut Start<'_>) -> Result<u64, Status>,
) -> Status {
    guard(|| {
        // SAFETY: 私有操作表仅借给同映像受信入口；该入口按同步、不重入、不跨线程契约回调。
        let control = unsafe { &mut *raw.cast::<Start<'_>>() };
        if let Some(e) = control.failure {
            return e;
        }
        match action(control) {
            Ok(value) => {
                *out = value;
                Status::OK
            }
            Err(e) => {
                control.failure = Some(e);
                e
            }
        }
    })
}
unsafe extern "C" fn configured(raw: *mut (), name: RStr<'_>) -> bool {
    guard(|| {
        // SAFETY: 与 operate 相同；此查询不修改启动控制或账本。
        let control = unsafe { &*raw.cast::<Start<'_>>() };
        control.node.core.service_config.contains_key(name.as_str())
    })
}
unsafe extern "C" fn reserve(raw: *mut (), name: RStr<'_>, out: &mut u64) -> Status {
    operate(raw, out, |c| c.reserve(name.as_str()))
}
unsafe extern "C" fn create(raw: *mut (), key: u64) -> Status {
    operate(raw, &mut 0, |c| c.act(key, Kind::Create, &[]))
}
unsafe extern "C" fn prepare(raw: *mut (), key: u64, targets: RSlice<'_, u64>) -> Status {
    operate(raw, &mut 0, |c| {
        c.act(key, Kind::Prepare, targets.as_slice())
    })
}
unsafe extern "C" fn start(
    raw: *mut (),
    key: u64,
    targets: RSlice<'_, u64>,
    out: &mut u64,
) -> Status {
    operate(raw, out, |c| c.act(key, Kind::Start, targets.as_slice()))
}
static OPS: BootstrapOps = BootstrapOps {
    configured,
    reserve,
    create,
    prepare,
    start,
};

impl Node {
    pub(super) fn start_manifest(
        &self,
        m: &Manifest,
        deploy: Option<Deployment>,
    ) -> Result<Option<(Deployment, StartupTable)>, Status> {
        let entry = m.entry(&self.core.registry).map_err(|_| Status::PROTOCOL)?;
        let mut control = Start {
            node: self,
            stop: self.shutdown.stage.subscribe(),
            deploy,
            slots: BTreeMap::new(),
            sealed: false,
            failure: None,
        };
        {
            let s = lock(&self.core.state);
            control.open(&s)?;
        }
        self.core
            .log
            .control(format_args!("startup bootstrap={}", m.bootstrap_library()));
        // SAFETY: 装载已核对同代布局和入口映像；control 在本栈独占至同步返回。
        let status = unsafe {
            (entry.run)(BootstrapArgs {
                context: std::ptr::from_mut(&mut control).cast(),
                ops: &OPS,
            })
        };
        if let Some(first) = control.failure {
            return Err(first);
        }
        match status {
            Status::OK => control.publish(),
            e if e.is_failure() => Err(e),
            _ => Err(Status::PROTOCOL),
        }
    }
}

impl State {
    pub(super) fn startup_targets(
        &self,
        key: u64,
    ) -> Result<Vec<(String, ServiceAddress, bool)>, Status> {
        self.actor(key)?
            .startup_targets
            .iter()
            .map(|&target| {
                let a = self.actor(target)?;
                let phase = *a.phase.borrow();
                if let Some(e) = phase.ending() {
                    return Err(e);
                }
                Ok((
                    a.spec.alias.clone().ok_or(Status::PROTOCOL)?,
                    a.address.ok_or(Status::NOT_READY)?,
                    phase == Phase::Running,
                ))
            })
            .collect()
    }
}
