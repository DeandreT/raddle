CREATE TABLE raddle_tenant_store_bindings (
    tenant TEXT NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 128),
    module TEXT NOT NULL CHECK (octet_length(module) <= 128),
    store_name TEXT NOT NULL CHECK (octet_length(store_name) BETWEEN 1 AND 128),
    PRIMARY KEY (tenant, module)
);
