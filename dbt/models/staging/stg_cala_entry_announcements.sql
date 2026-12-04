-- grain: one row per entry_created outbox event (one per entry)
--
-- Where each entry sits in cala's posting order. cala announces every entry
-- on the outbox in the transaction that posts it, and the outbox sequence is
-- the one monotonic cursor in its schema; an entry's recorded_at is not (it
-- is caller-supplied and can be backdated, and so is the outbox row's own
-- recorded_at, which takes the same operation clock).
--
-- A posting rolls into the account sets its account belongs to when it is
-- posted. cala's attach fence serialises a posting against every membership
-- change of the same account, so on this sequence the two are in the order
-- cala applied them. That is the axis the as-of set reconciliation uses to
-- decide which sets an entry rolled into.
with source as (

    select * from {{ source('cala', 'cala_persistent_outbox_events') }}

),

renamed as (

    select
        sequence                                                as outbox_sequence,
        {{ json_string('payload', 'entry.id') }}                as entry_id,
        recorded_at
    from source
    where {{ json_string('payload', 'type') }} = 'entry_created'

)

select * from renamed
