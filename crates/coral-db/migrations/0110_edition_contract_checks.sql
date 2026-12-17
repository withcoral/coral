-- When a Coral Instance may next check each Marketplace Agreement, such as
-- an AWS Marketplace Agreement, in Unix nanoseconds. A Coral Instance
-- claims a check by moving the time on, and only the one whose write lands
-- calls the marketplace; the others read the end it saves. The first claim
-- writes the row.
CREATE TABLE edition_contract_checks (
    contract TEXT NOT NULL PRIMARY KEY,
    next_check_at BIGINT NOT NULL
);
