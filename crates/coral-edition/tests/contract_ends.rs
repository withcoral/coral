//! Every Coral Instance reads the end of a Marketplace Agreement that one of
//! them saved.

use coral_db::UnixNanos;
use coral_edition::ContractEnds;
use coral_test_support::TestDatabase;

const AWS: &str = "aws-marketplace:prod-q653n3a26keu6";

// Catches: an end date that another Coral Instance cannot read, a renewal
// that does not replace the end it extends, or one contract's end read as
// another's.
#[tokio::test]
async fn a_saved_end_is_read_back_by_another_instance_and_replaced_by_the_next() {
    let db = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let saver = ContractEnds::new(db.database());
    let peer = ContractEnds::new(std::sync::Arc::new(db.connect_peer().await.unwrap()));
    assert_eq!(peer.read(AWS).await.unwrap(), None);

    saver
        .save(AWS, UnixNanos::new(2_000), UnixNanos::new(10))
        .await
        .unwrap();
    assert_eq!(peer.read(AWS).await.unwrap(), Some(UnixNanos::new(2_000)));

    saver
        .save(AWS, UnixNanos::new(3_000), UnixNanos::new(20))
        .await
        .unwrap();
    assert_eq!(peer.read(AWS).await.unwrap(), Some(UnixNanos::new(3_000)));
    assert_eq!(peer.read("gcp-marketplace:other").await.unwrap(), None);
}
