//! Persistence for `edition_contract_ends`.

use coral_db::{Transaction, UnixNanos};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

#[derive(Iden)]
enum EditionContractEnds {
    Table,
    Contract,
    EndsAt,
    CheckedAt,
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
    checked_at: UnixNanos,
) -> Result<(), coral_db::Error> {
    tx.execute(
        Query::insert()
            .into_table(EditionContractEnds::Table)
            .columns([
                EditionContractEnds::Contract,
                EditionContractEnds::EndsAt,
                EditionContractEnds::CheckedAt,
            ])
            .values_panic([Expr::val(contract), Expr::val(end), Expr::val(checked_at)])
            .on_conflict(
                OnConflict::column(EditionContractEnds::Contract)
                    .update_columns([EditionContractEnds::EndsAt, EditionContractEnds::CheckedAt])
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}
