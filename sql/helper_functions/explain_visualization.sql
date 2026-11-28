/*****************************************************************************
 *
 * DistributedMobilityDB - Large-Scale Spatial, Temporal, and Spatiotemporal Data Management on PostgreSQL and MobilityDB
 * https://github.com/MobilityDB/DistributedMobilityDB
 *
 * Originally developed by Mohamed Bakli at https://github.com/mbakli/DistributedMobilityDB
 *
 * DistributedMobilityDB is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 2 of the License, or
 * (at your option) any later version.
 *
 * Copyright (c) 2020-2026 Mohamed Bakli <mohamed_bakli@hotmail.com>, <mohamed.bakli@ulb.be>
 *
 *****************************************************************************/

----------------------------------------------------------------------------------------------------------------------
-- RenderLocalPlanTree renders a single EXPLAIN (FORMAT JSON) "Plan" node (and
-- its own nested "Plans" children, recursively) as an indented,
-- Postgres-EXPLAIN-TEXT-style tree -- used by ExplainOnHostingWorker
-- (distributed_mobilitydb_explain.c) as an alternative to printing the raw
-- JSON plan it already fetches from the local tile's hosting worker. This
-- tree is the default; SET dmdb.explain_raw_local_plan = on to
-- show the raw JSON plan instead.
----------------------------------------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION RenderLocalPlanTree(plan jsonb, depth integer DEFAULT 0)
    RETURNS text AS $$
DECLARE
    node_type text := plan->>'Node Type';
    join_type text := plan->>'Join Type';
    rel_name text := plan->>'Relation Name';
    idx_name text := plan->>'Index Name';
    alias text := plan->>'Alias';
    startup_cost text := plan->>'Startup Cost';
    total_cost text := plan->>'Total Cost';
    plan_rows text := plan->>'Plan Rows';
    plan_width text := plan->>'Plan Width';
    indent_str text := repeat('  ', depth);
    header text;
    line text;
    result text := '';
    condition_labels text[] := ARRAY['Index Cond', 'Filter', 'Recheck Cond',
                                     'Hash Cond', 'Merge Cond', 'Join Filter'];
    condition_label text;
    condition_value text;
    children jsonb := plan->'Plans';
    child jsonb;
BEGIN
    IF plan IS NULL OR node_type IS NULL THEN
        RETURN '';
    END IF;

    header := node_type;
    IF join_type IS NOT NULL THEN
        header := header || ' ' || join_type || ' Join';
    END IF;
    IF idx_name IS NOT NULL THEN
        header := header || ' using ' || idx_name;
    END IF;
    IF rel_name IS NOT NULL THEN
        header := header || ' on ' || rel_name;
        IF alias IS NOT NULL AND alias <> rel_name THEN
            header := header || ' ' || alias;
        END IF;
    END IF;
    header := header || format(' (cost=%s..%s rows=%s width=%s)',
        COALESCE(startup_cost, '?'), COALESCE(total_cost, '?'),
        COALESCE(plan_rows, '?'), COALESCE(plan_width, '?'));

    line := indent_str || CASE WHEN depth = 0 THEN '' ELSE '-> ' END || header || E'\n';
    result := result || line;

    /* One tree-level deeper (repeat('  ', depth+1)), the SAME per-level unit
     * a real child node's own indent_str uses -- not a flat, depth-
     * independent literal offset (an earlier version used indent_str || 6
     * literal spaces). That flat offset could put a shallow node's own
     * condition line (e.g. depth=1's Filter, at indent_str(2) + 6 = 8) to
     * the RIGHT of an actually-deeper child node's own header (e.g. a
     * depth=2 child, at indent_str(4) + "-> " = 4) -- a child rendering
     * LESS indented than its own parent's condition line, backwards from
     * any reasonable reading of the tree's real nesting. Reproduced
     * directly on a Bitmap Heap Scan -> Bitmap Index Scan plan (a distance
     * self-join's Neighbor Scan task). Matching children's own per-level
     * unit keeps ordering monotonic regardless of how many condition lines
     * or children a node has: node depth d < (its own conditions AND its
     * real children, both now at d+1) < grandchildren at d+2, and so on. */
    FOREACH condition_label IN ARRAY condition_labels
    LOOP
        condition_value := plan->>condition_label;
        IF condition_value IS NOT NULL THEN
            result := result || repeat('  ', depth + 1) || condition_label || ': ' || condition_value || E'\n';
        END IF;
    END LOOP;

    IF children IS NOT NULL THEN
        FOR child IN SELECT * FROM jsonb_array_elements(children)
        LOOP
            result := result || RenderLocalPlanTree(child, depth + 1);
        END LOOP;
    END IF;

    RETURN result;
END;
$$ LANGUAGE 'plpgsql';
