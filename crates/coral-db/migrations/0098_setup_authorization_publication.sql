-- What a ready Setup's authorization publishes once its credential settles:
-- the request id, Provider Namespace and Credential Route that Reef committed
-- when the owner answered "Whose account does it use?" with a sign-in or save.
-- Discovery sign-ins, Update replacements and earlier rows keep NULL in all three.
ALTER TABLE provider_setup_credentials ADD COLUMN publish_request_id TEXT;
ALTER TABLE provider_setup_credentials ADD COLUMN publish_namespace TEXT;
ALTER TABLE provider_setup_credentials ADD COLUMN publish_route TEXT
    CONSTRAINT provider_setup_credentials_publish_complete
    CHECK (COALESCE(
        (publish_request_id IS NULL
            AND publish_namespace IS NULL
            AND publish_route IS NULL)
        OR
        (LENGTH(publish_request_id) = 36
            AND LENGTH(publish_namespace) > 0
            AND publish_route IN ('fixed', 'caller')),
        FALSE
    ));
