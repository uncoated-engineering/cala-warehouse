-- Consistency control: the slice of the membership history that holds now
-- (open intervals) is exactly the current closure.
--
-- dim_account_set_members replays the outbox to "last change per (set,
-- member) wins" and walks the current edges. dim_account_set_members_history
-- replays the same changes into intervals and walks edges that overlap in
-- time. Two computations of the same graph from the same changes: at the end
-- of the outbox they must agree path for path, with the same member kind and
-- depth, and no path may have two open intervals.
--
-- A row here means the interval replay disagrees with the replay everything
-- else trusts: a remove read as closing the wrong add, a duplicate change
-- counted as a flip, or an overlap rule that drops or invents a path. The
-- as-of set reconciliation in the MCP server rolls balances up through the
-- history, so it would then disagree with assert_account_set_balances_reconcile
-- even at the end of the timeline.
with history_now as (

    select
        account_set_id,
        member_id,
        member_kind,
        depth,
        path,
        count(*) over (
            partition by account_set_id, member_id, path
        )                                                       as open_intervals
    from {{ ref('dim_account_set_members_history') }}
    where is_current

),

closure as (

    select
        account_set_id,
        member_id,
        member_kind,
        depth,
        path
    from {{ ref('dim_account_set_members') }}

),

compared as (

    select
        coalesce(h.account_set_id, c.account_set_id)            as account_set_id,
        coalesce(h.member_id, c.member_id)                      as member_id,
        coalesce(h.path, c.path)                                as path,
        h.member_kind                                           as history_member_kind,
        c.member_kind                                           as closure_member_kind,
        h.depth                                                 as history_depth,
        c.depth                                                 as closure_depth,
        case
            when c.path is null then 'only_in_history'
            when h.path is null then 'only_in_current_closure'
            when h.open_intervals > 1 then 'several_open_intervals'
            when h.member_kind <> c.member_kind
              or h.depth <> c.depth then 'attribute_mismatch'
        end                                                     as status
    from history_now as h
    full outer join closure as c
        on  c.account_set_id = h.account_set_id
        and c.member_id = h.member_id
        and c.path = h.path

)

select *
from compared
where status is not null
