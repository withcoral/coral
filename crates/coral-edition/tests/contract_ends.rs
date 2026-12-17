//! Every Coral Instance reads the end of a Marketplace Agreement that one of
//! them saved.

use coral_db::UnixNanos;
use coral_edition::{ContractEnds, ContractKey};
use coral_test_support::TestDatabase;

// Catches: an end date that another Coral Instance cannot read, a renewal
// that does not replace the end it extends, or one contract's end read as
// another's.
#[tokio::test]
async fn a_saved_end_is_read_back_by_another_instance_and_replaced_by_the_next() {
    let aws = ContractKey::new("aws-marketplace", "prod-q653n3a26keu6");
    let other = ContractKey::new("gcp-marketplace", "other");
    let db = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let saver = ContractEnds::new(db.database());
    let peer = ContractEnds::new(std::sync::Arc::new(db.connect_peer().await.unwrap()));
    assert_eq!(peer.read(&aws).await.unwrap(), None);

    saver.save(&aws, UnixNanos::new(2_000)).await.unwrap();
    assert_eq!(peer.read(&aws).await.unwrap(), Some(UnixNanos::new(2_000)));

    // An earlier end replaces a later one too: the check's answer wins.
    saver.save(&aws, UnixNanos::new(1_000)).await.unwrap();
    assert_eq!(peer.read(&aws).await.unwrap(), Some(UnixNanos::new(1_000)));
    assert_eq!(peer.read(&other).await.unwrap(), None);
}
