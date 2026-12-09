CREATE TABLE raddle_mysql_listener_registry (
    namespace VARBINARY(128) NOT NULL,
    uri VARBINARY(500) NOT NULL,
    PRIMARY KEY(namespace, uri)
) ENGINE=InnoDB;
