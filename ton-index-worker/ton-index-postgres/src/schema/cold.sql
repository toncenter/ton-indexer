create table message_contents
(
    hash tonhash not null primary key,
    body tonbytes not null
);
