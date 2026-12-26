-- How long qits-events keeps an owed event ("forever" or days, "10d"), so a
-- retry sends the same bytes as the inline attempt. Null: not declared, which
-- is also every row stored before this migration.
alter table outbox_event add column keep text;
