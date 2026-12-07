CREATE TABLE raddle_listener_registry (
    namespace TEXT COLLATE "C" NOT NULL CHECK(octet_length(namespace) BETWEEN 1 AND 128),
    uri TEXT COLLATE "C" NOT NULL CHECK(octet_length(uri) BETWEEN 1 AND 500),
    PRIMARY KEY(namespace, uri)
);
