create table message_contents_hot
(
    mc_seqno integer not null,
    hash     tonhash not null,
    body     tonbytes not null,
    primary key (mc_seqno, hash)
) partition by range (mc_seqno);
create table message_contents_hot_default partition of message_contents_hot default;

create table _ton_hot_cold_split
(
    id    smallint primary key check (id = 1),
    lt    bigint not null,
    -- The split is a boundary and may reach finalized_mc_seqno + 1.
    seqno bigint not null,
    utime bigint not null
);
