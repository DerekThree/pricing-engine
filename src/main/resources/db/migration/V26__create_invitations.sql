create table invitations (
    id uuid primary key,
    reference text not null,
    token_hash varchar(64) not null unique,
    expires_at timestamp with time zone not null,
    revoked boolean not null,
    last_accessed_at timestamp with time zone
);
