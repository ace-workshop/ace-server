//! 仅 opt-in I 试件的原 PG 观测。不增加任务、超时、借户或 SQL。
use crate::{
    connect::{Checkout, PgPool},
    log,
};
use ace_api::pgsql::PgSlot;
use ace_server_sdk::{Context, Incoming, Status, native::Entry};
use deadpool::managed::ObjectId;
use std::{
    future::{Future, poll_fn},
    pin::pin,
    time::Instant,
};

pub(crate) const fn observes_slot(slot: PgSlot) -> bool {
    match slot {
        PgSlot::Local => true,
        // 仅原两机 I 的 Linux x86_64 b-pg；安装与入站仍各自先核 V1 和确址。
        PgSlot::Remote => cfg!(all(target_os = "linux", target_arch = "x86_64")),
    }
}

pub(crate) fn installed(ctx: &Context) {
    let build = if cfg!(feature = "mac-witness-replacement") {
        "replacement"
    } else {
        "base"
    };
    log(ctx, &format!("p2-mac-pg build={build}"));
}

pub(crate) struct Request {
    ctx: Context,
    method: u32,
    accepted: Instant,
    deadline: Instant,
    waiting_for_lease: bool,
}

impl Request {
    pub(crate) fn accepted(
        ctx: &Context,
        msg: &Incoming,
        accepted: Instant,
        host_deadline: Instant,
    ) -> Self {
        let wire = msg.wire();
        let host_us = host_deadline
            .saturating_duration_since(accepted)
            .as_micros();
        let entry = match msg.entry() {
            Entry::Service => "service",
            Entry::Player { .. } => "player",
        };
        log(
            ctx,
            &format!(
                "p2-mac-pg received source={} entry={entry} wire={wire:?} host_us={host_us} at={accepted:?}",
                msg.source().bits()
            ),
        );
        Self {
            ctx: ctx.clone(),
            method: wire.key,
            accepted,
            deadline: host_deadline,
            waiting_for_lease: false,
        }
    }

    pub(crate) fn with_budget(mut self, budget_ms: u32, deadline: Instant) -> Self {
        self.deadline = deadline;
        self.event(&format!("budget payload_ms={budget_ms}"));
        self
    }

    pub(crate) async fn borrow(&mut self, pool: &PgPool) -> Result<Checkout, Status> {
        let mut call = pin!(Checkout::borrow(pool));
        let lease = poll_fn(|cx| {
            let before = (!self.waiting_for_lease).then(|| pool.status().waiting);
            let stage = call.as_mut().poll(cx);
            if let Some(before) = before
                && stage.is_pending()
            {
                let book = pool.status();
                // 锁定 deadpool 未配置等待时间/回收 hook；仅实际原借户占满且等位计数增加才记。
                if book.size == book.max_size && book.available == 0 && book.waiting > before {
                    self.waiting_for_lease = true;
                    self.event(&format!(
                        "lease-wait size={} max={} available={} waiting={}",
                        book.size, book.max_size, book.available, book.waiting
                    ));
                }
            }
            stage
        })
        .await?;
        self.waiting_for_lease = false;
        Ok(lease)
    }

    pub(crate) fn session(&self, id: ObjectId) {
        // 此 ID 标识成功取得的原池对象；强制同一对象复用无重建会话的路径。
        self.event(&format!("session lease={id}"));
    }

    pub(crate) fn commit_close(&self, lease: ObjectId) -> CommitClose {
        CommitClose {
            ctx: self.ctx.clone(),
            lease,
            accepted: self.accepted,
        }
    }

    pub(crate) fn finished<T>(&self, outcome: &Result<T, Status>) {
        let status = outcome.as_ref().err().copied().unwrap_or(Status::OK);
        if self.waiting_for_lease && status == Status::TIMEOUT {
            // 沿同一正常 Future：借户未交付，不能到 Session/SQL；不从 HTTP timeout 推断。
            self.event("lease-expired-before-sql");
        }
        self.event(&format!("finished status={}", status.0));
    }

    fn event(&self, event: &str) {
        let now = Instant::now();
        log(
            &self.ctx,
            &format!(
                "p2-mac-pg method={} elapsed_us={} remaining_us={} at={now:?} {event}",
                self.method,
                now.saturating_duration_since(self.accepted).as_micros(),
                self.deadline.saturating_duration_since(now).as_micros()
            ),
        );
    }
}

pub(crate) struct CommitClose {
    ctx: Context,
    lease: ObjectId,
    accepted: Instant,
}
impl CommitClose {
    pub(crate) fn closed(
        &self,
        pid: i32,
        absent: bool,
        before: Instant,
        result: Result<(), Status>,
    ) {
        let receipt = if absent { "absent" } else { "sync-or-invalid" };
        let status = result.err().unwrap_or(Status::OK);
        log(
            &self.ctx,
            &format!(
                "p2-mac-pg commit-close lease={} backend={pid} status={} receipt={receipt} close_start_elapsed_ns={} at={:?}",
                self.lease,
                status.0,
                before.saturating_duration_since(self.accepted).as_nanos(),
                self.accepted,
            ),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_witness_keeps_a_pg_and_observes_b_pg_on_linux_x86_64() {
        assert!(observes_slot(PgSlot::Local));
        assert_eq!(
            observes_slot(PgSlot::Remote),
            cfg!(all(target_os = "linux", target_arch = "x86_64")),
            "b-pg observation must be confined to the designated Linux build"
        );
    }
}
