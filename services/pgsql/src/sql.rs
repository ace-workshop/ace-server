use crate::connect::{CommitCompletion, Session};
use ace_role_pgsql::ValueVersion;
use ace_server_sdk::Status;
use futures_core::Stream;
use std::{
    future::{Future, poll_fn},
    pin::pin,
    time::Instant,
};
use tokio_postgres::{
    Client, Error,
    types::{ToSql, Type},
};

const KEY: &str = "p2-int-1";
// 类型不符的行不参与读写；显式投影把 RowDescription 固定为驱动内建的两个 OID，
// 不会在本地 try_get 拒绝之前为不认识的 OID 发出类型查询。
const READ_ONE: &str = "\
    SELECT value::pg_catalog.int4, version::pg_catalog.int8 \
    FROM p2_fixture.keyed_int WHERE key = $1 \
    AND pg_catalog.pg_typeof(value) OPERATOR(pg_catalog.=) 'pg_catalog.int4'::pg_catalog.regtype \
    AND pg_catalog.pg_typeof(version) OPERATOR(pg_catalog.=) 'pg_catalog.int8'::pg_catalog.regtype";
const PUT_ONE: &str = "\
    UPDATE p2_fixture.keyed_int SET value = $2, version = version + 1 WHERE key = $1 \
    AND pg_catalog.pg_typeof(value) OPERATOR(pg_catalog.=) 'pg_catalog.int4'::pg_catalog.regtype \
    AND pg_catalog.pg_typeof(version) OPERATOR(pg_catalog.=) 'pg_catalog.int8'::pg_catalog.regtype \
    RETURNING value::pg_catalog.int4, version::pg_catalog.int8";

pub(crate) struct CommitAttempt<F: Fn()> {
    record_unknown: F,
    unconfirmed: bool,
}
impl<F: Fn()> CommitAttempt<F> {
    pub(crate) fn new(record_unknown: F) -> Self {
        Self {
            record_unknown,
            unconfirmed: false,
        }
    }

    pub(crate) fn is_unconfirmed(&self) -> bool {
        self.unconfirmed
    }

    async fn confirm(
        &mut self,
        command: impl Future<Output = Result<(), Status>>,
        completion: impl FnOnce() -> Option<CommitCompletion>,
    ) -> Result<(), Status> {
        // 直到 COMMIT 的首次 poll 才可能发出。未知不代表已发送或已执行。
        self.unconfirmed = true;
        command.await?;
        let completion = completion().ok_or(Status::UNREACHABLE)?;
        self.unconfirmed = false;
        match completion {
            CommitCompletion::Committed => Ok(()),
            CommitCompletion::RolledBack => Err(Status::PROTOCOL),
        }
    }
}
impl<F: Fn()> Drop for CommitAttempt<F> {
    fn drop(&mut self) {
        if self.unconfirmed {
            (self.record_unknown)();
        }
    }
}

pub(crate) enum Work {
    Read,
    Put(i32),
}

pub(crate) async fn execute(
    session: &Session,
    work: Work,
    deadline: Instant,
    commit: &mut CommitAttempt<impl Fn()>,
) -> Result<ValueVersion, Status> {
    super::remaining_ms(deadline)?;
    let client = session.client();
    let key = (&KEY as &(dyn ToSql + Sync), Type::TEXT);
    match work {
        Work::Read => one_row(client, READ_ONE, [key]).await,
        Work::Put(value) => {
            client.batch_execute("BEGIN").await.map_err(pg_status)?;
            super::remaining_ms(deadline)?;
            let value = one_row(client, PUT_ONE, [key, (&value, Type::INT4)]).await?;
            super::remaining_ms(deadline)?;
            session.arm_commit()?;
            commit
                .confirm(
                    async { client.batch_execute("COMMIT").await.map_err(pg_status) },
                    || session.take_commit_completion(),
                )
                .await?;
            Ok(value)
        }
    }
}

async fn one_row<'a>(
    client: &Client,
    sql: &str,
    params: impl IntoIterator<Item = (&'a (dyn ToSql + Sync), Type)>,
) -> Result<ValueVersion, Status> {
    // typed_raw 只使用固定 SQL 和参数类型，不用会记录参数值的 prepare/execute 路径。
    let rows = client
        .query_typed_raw(sql, params)
        .await
        .map_err(pg_status)?;
    let mut rows = pin!(rows);
    let row = poll_fn(|cx| rows.as_mut().poll_next(cx))
        .await
        .ok_or(Status::PROTOCOL)?
        .map_err(pg_status)?;
    if row.len() != 2 || poll_fn(|cx| rows.as_mut().poll_next(cx)).await.is_some() {
        return Err(Status::PROTOCOL);
    }
    // 第二次 None 说明已读到 ReadyForQuery；i32 / 非负 i64 按类型解码，不截断或回绕。
    Ok(ValueVersion {
        value: row.try_get(0).map_err(pg_status)?,
        version: u64::try_from(row.try_get::<_, i64>(1).map_err(pg_status)?)
            .map_err(|_| Status::PROTOCOL)?,
    })
}

fn pg_status(error: Error) -> Status {
    if error.is_closed() {
        Status::UNREACHABLE
    } else {
        Status::PROTOCOL
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        future::{pending, ready},
        task::{Context, Poll, Waker},
    };

    #[test]
    fn commit_attempt_records_unknown_once_when_pending_handler_is_dropped() {
        let logged = Cell::new(0);
        let handler = || async {
            let mut attempt = CommitAttempt::new(|| logged.set(logged.get() + 1));
            attempt.confirm(pending(), || None).await
        };
        drop(handler());
        assert_eq!(logged.get(), 0);

        let mut active = Box::pin(handler());
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(active.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(logged.get(), 0);
        drop(active);
        assert_eq!(logged.get(), 1);
    }

    #[test]
    fn commit_attempt_requires_driver_success_and_distinct_wire_completion() {
        let run = |driver, completion, outcome, unknown_count| {
            let logged = Cell::new(0);
            let mut attempt = CommitAttempt::new(|| logged.set(logged.get() + 1));
            {
                let mut result = pin!(attempt.confirm(ready(driver), || completion));
                let mut cx = Context::from_waker(Waker::noop());
                assert_eq!(result.as_mut().poll(&mut cx), Poll::Ready(outcome));
            }
            drop(attempt);
            assert_eq!(logged.get(), unknown_count);
        };
        run(Ok(()), Some(CommitCompletion::Committed), Ok(()), 0);
        run(
            Ok(()),
            Some(CommitCompletion::RolledBack),
            Err(Status::PROTOCOL),
            0,
        );
        run(Ok(()), None, Err(Status::UNREACHABLE), 1);
        run(
            Err(Status::UNREACHABLE),
            Some(CommitCompletion::Committed),
            Err(Status::UNREACHABLE),
            1,
        );
    }

    #[test]
    fn fixed_key_queries_filter_exact_types_and_project_builtin_oids() {
        let filter = " WHERE key = $1 \
            AND pg_catalog.pg_typeof(value) OPERATOR(pg_catalog.=) 'pg_catalog.int4'::pg_catalog.regtype \
            AND pg_catalog.pg_typeof(version) OPERATOR(pg_catalog.=) 'pg_catalog.int8'::pg_catalog.regtype";
        let projection = "value::pg_catalog.int4, version::pg_catalog.int8";
        assert_eq!(
            READ_ONE,
            format!("SELECT {projection} FROM p2_fixture.keyed_int{filter}")
        );
        assert_eq!(
            PUT_ONE,
            format!(
                "UPDATE p2_fixture.keyed_int SET value = $2, version = version + 1{filter} RETURNING {projection}"
            )
        );
        assert_eq!(Type::from_oid(23), Some(Type::INT4));
        assert_eq!(Type::from_oid(20), Some(Type::INT8));
    }
}
