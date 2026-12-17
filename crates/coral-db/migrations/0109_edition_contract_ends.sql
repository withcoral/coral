-- The end of each Marketplace Agreement that sets the Edition, such as an AWS
-- Marketplace Agreement, as the marketplace last reported it. Every Coral
-- Instance reads it, so one that cannot reach the marketplace still starts.
CREATE TABLE edition_contract_ends (
    contract TEXT NOT NULL PRIMARY KEY,
    ends_at BIGINT NOT NULL,
    checked_at BIGINT NOT NULL
);
