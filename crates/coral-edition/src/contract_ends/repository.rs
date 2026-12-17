//! Persistence for `edition_contract_ends`.

use coral_db::{Transaction, UnixNanos};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

#[derive(Iden)]
enum EditionContractEnds {
    Table,
    Contract,
    EndsAt,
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
