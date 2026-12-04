-- grain: one row per (account_set_id, member_id, path, valid_from_sequence) — the closure over time
--
-- dim_account_set_members with history: every path the membership graph has
-- ever held, with the stretch of cala's outbox during which every edge on it
-- was in place. The rows still open (is_current) are dim_account_set_members;
-- assert_membership_history_matches_current_closure proves it.
--
-- Step 1 turns the outbox changes of each (set, member) into intervals. In
-- outbox order a membership is a two-state machine; a change that does not
-- flip it (an add while in, a remove while out) is dropped, so what remains
-- alternates add, remove, add... An add opens an interval, the next remove
-- closes it, a re-add opens a new one.
-- Step 2 walks set->set edges as dim_account_set_members does (a DAG, `path`
-- in the grain, the same cycle guard), joining an edge only where its
-- interval overlaps the path's; a path's interval is the intersection.
--
-- The axis is the outbox sequence, not recorded_at. The sequence is strictly
-- increasing, so no interval ends before it starts, and it orders a
-- membership change against the postings of the same account the way cala
-- applied them (cala's attach fence serialises the two). recorded_at is the
-- operation clock at the start of the writing transaction: 3 of the 98
-- fixture changes are dated earlier than the change before them. It is kept
-- as valid_from / valid_to, the recorded_at of the opening and closing
-- change, for reading; where those two are inverted the row is valid at no
-- instant on that axis and is still placed exactly on the sequence.
with recursive changes as (

    select * from {{ ref('stg_cala_account_set_members') }}

),

with_previous as (

    select
        outbox_sequence,
        account_set_id,
        member_id,
        member_kind,
        membership_change,
        recorded_at,
        lag(membership_change) over (
            partition by account_set_id, member_id
            order by outbox_sequence
        )                                                       as previous_change
    from changes

),

-- only the changes that flip the state; a member starts outside the set
flips as (

    select
        outbox_sequence,
        account_set_id,
        member_id,
        member_kind,
        membership_change,
        recorded_at,
        lead(outbox_sequence) over (
            partition by account_set_id, member_id
            order by outbox_sequence
        )                                                       as next_sequence,
        lead(recorded_at) over (
            partition by account_set_id, member_id
            order by outbox_sequence
        )                                                       as next_recorded_at
    from with_previous
    where membership_change <> coalesce(previous_change, 'removed')

),

edges as (

    select
        account_set_id,
        member_id,
        member_kind,
        outbox_sequence                                         as valid_from_sequence,
        next_sequence                                           as valid_to_sequence,
        recorded_at                                             as valid_from,
        next_recorded_at                                        as valid_to
    from flips
    where membership_change = 'added'

),

closure as (

    -- depth 1: direct members, one row per interval
    select
        account_set_id,
        member_id,
        member_kind,
        1                                                       as depth,
        account_set_id || '>' || member_id                      as path,
        valid_from_sequence,
        valid_to_sequence,
        valid_from,
        valid_to
    from edges

    union all

    -- depth n+1: members of member sets, while both intervals hold
    select
        c.account_set_id,
        e.member_id,
        e.member_kind,
        c.depth + 1                                             as depth,
        c.path || '>' || e.member_id                            as path,
        greatest(c.valid_from_sequence, e.valid_from_sequence)  as valid_from_sequence,
        case
            when c.valid_to_sequence is null then e.valid_to_sequence
            when e.valid_to_sequence is null then c.valid_to_sequence
            when e.valid_to_sequence < c.valid_to_sequence then e.valid_to_sequence
            else c.valid_to_sequence
        end                                                     as valid_to_sequence,
        case
            when e.valid_from_sequence > c.valid_from_sequence then e.valid_from
            else c.valid_from
        end                                                     as valid_from,
        case
            when c.valid_to_sequence is null then e.valid_to
            when e.valid_to_sequence is null then c.valid_to
            when e.valid_to_sequence < c.valid_to_sequence then e.valid_to
            else c.valid_to
        end                                                     as valid_to
    from closure as c
    inner join edges as e
        on  e.account_set_id = c.member_id
        and c.member_kind = 'account_set'
        -- the two intervals overlap
        and (c.valid_to_sequence is null or e.valid_from_sequence < c.valid_to_sequence)
        and (e.valid_to_sequence is null or c.valid_from_sequence < e.valid_to_sequence)
    where strpos(c.path, e.member_id) = 0   -- cycle guard

),

final as (

    select
        account_set_id,
        member_id,
        member_kind,
        depth,
        path,
        valid_from_sequence,
        valid_to_sequence,
        valid_from,
        valid_to,
        valid_to_sequence is null                               as is_current
    from closure

)

select * from final
