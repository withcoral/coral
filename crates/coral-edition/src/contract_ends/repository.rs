//! Persistence for `edition_contract_ends`.

use coral_db::{Database, Transaction, UnixNanos};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

#[derive(Iden)]
enum EditionContractEnds {
    Table,
    Contract,
    EndsAt,
}

#[derive(Iden)]
enum EditionContractChecks {
    Table,
    Contract,
    NextCheckAt,
}

#[derive(sqlx::FromRow)]
struct EndRow {
    ends_at: UnixNanos,
}

pub(super) async fn read(
    tx: &mut Transaction<'_>,
    contract: &str,
) -> Result<Option<UnixNanos>, coral_db::Error> {
    let row: Option<EndRow> = tx
        .fetch_optional(
            Query::select()
                .column(EditionContractEnds::EndsAt)
                .from(EditionContractEnds::Table)
                .and_where(Expr::col(EditionContractEnds::Contract).eq(contract))
                .to_owned(),
        )
        .await?;
    Ok(row.map(|row| row.ends_at))
}

pub(super) async fn save(
    tx: &mut Transaction<'_>,
    contract: &str,
    end: UnixNanos,
) -> Result<(), coral_db::Error> {
    tx.execute_change(
        Query::insert()
            .into_table(EditionContractEnds::Table)
            .columns([EditionContractEnds::Contract, EditionContractEnds::EndsAt])
            .values_panic([Expr::val(contract), Expr::val(end)])
            .on_conflict(
                OnConflict::column(EditionContractEnds::Contract)
                    .update_column(EditionContractEnds::EndsAt)
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Moves the next check of `contract` to `next` while it is due at `now`:
/// no row yet, or a time on or before `now`. `true` when the write landed.
/// A claim is a lease, so it wakes no observer.
pub(super) async fn claim_check(
    database: &Database,
    contract: &str,
    now: UnixNanos,
    next: UnixNanos,
) -> Result<bool, coral_db::Error> {
    let mut on_conflict = OnConflict::column(EditionContractChecks::Contract);
    on_conflict.update_column(EditionContractChecks::NextCheckAt);
    on_conflict.action_and_where(
        Expr::col((
            EditionContractChecks::Table,
            EditionContractChecks::NextCheckAt,
        ))
        .lte(now),
    );
    let upsert = Query::insert()
        .into_table(EditionContractChecks::Table)
        .columns([
            EditionContractChecks::Contract,
            EditionContractChecks::NextCheckAt,
        ])
        .values_panic([Expr::val(contract), Expr::val(next)])
        .on_conflict(on_conflict)
        .to_owned();
    Ok(database.execute(upsert).await? == 1)
}
