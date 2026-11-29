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

#include "planner/distributed_mobilitydb_explain.h"

#include "commands/explain.h"
#include <utils/lsyscache.h>
#include <distributed/multi_explain.h>
#include "distributed/listutils.h"
#include "distributed/distributed_planner.h"
#include "utils/helper_functions.h"
#include "utils/planner_utils.h"
#include "catalog/nodes.h"
#include "planner/planner_strategies.h"
#include "catalog/table_ops.h"
#include <tcop/tcopprot.h>
#include <executor/spi.h>
#include <utils/builtins.h>
#include <utils/guc.h>
#include <distributed/citus_custom_scan.h>
#include <distributed/multi_physical_planner.h>
#include <distributed/deparse_shard_query.h>

/* Var_Explain_Passthrough_Marker and Var_Same_Tile_Dispatch_Marker are
 * defined in distributed_mobilitydb_planner.h (included via this file's own
 * header) -- see the comment there for why both hooks need to share one
 * definition of each. */

/*
 * WrapPassthroughExplainCommand prefixes command with
 * Var_Explain_Passthrough_Marker. Single choke point for every EXPLAIN
 * command this extension itself dispatches (locally via SPI or remotely via
 * run_command_on_workers/dblink) so that when it re-enters
 * distributed_mobilitydb_explain -- on this same connection or a worker's --
 * the marker is always there; a call site can no longer forget to add it by
 * hand.
 */
extern char *
WrapPassthroughExplainCommand(const char *command)
{
    return psprintf("%s %s", Var_Explain_Passthrough_Marker, command);
}

static Node *SpatiotemporalExecutorCreateScan(CustomScan *scan);
static void SpatiotemporalPreExecutionScan(SpatiotemporalScanState *scanState);
static void SpatiotemporalExplainScan(CustomScanState *node, List *ancestors, struct ExplainState *es);
static void ExplainWorkerPlan(PlannedStmt *plannedstmt, DestReceiver *dest, ExplainState *es,
                              const char *queryString, ParamListInfo params, QueryEnvironment *queryEnv,
                              const instr_time *planduration);
static void InitializeDistributedQueryExplain(DistributedQueryExplain *distributedQueryExplain,
                                              ExplainState *es, const char *queryString);
static void ExplainQueryType(DistributedSpatiotemporalQueryPlan *distPlan, ExplainState *es);
static char * getQueryType(List *strategies, bool hasWhereClause, bool hasReferenceTableJoin);
static void ExplainSegmentedRewrite(DistributedSpatiotemporalQueryPlan *distPlan, ExplainState *es,
                                    int cursorOptions, IntoClause *into, ParamListInfo params,
                                    QueryEnvironment *queryEnv);

static void ExplainQueryPlan(DistributedSpatiotemporalQueryPlan *distPlan, ExplainState *es,
                             int indent_group, Query *query, int cursorOptions, IntoClause *into,
                             const char *queryString, ParamListInfo params, QueryEnvironment *queryEnv);
static void ExplainPlanStrategies(DistributedSpatiotemporalQueryPlan *distPlan, ExplainState *es, int indent_group,
                                  int headerSpaces);
static void ExplainOneTask(ExecutorTask *task, STMultirelation *base, ExplainState *es, int indent_group);
static char * NormalizeWhitespace(const char *text);
static void AppendFormattedQueryText(StringInfo str, int baseIndent, const char *label,
                                     const char *query);
static char * GetLocalQuery(char *query_string, Oid base, ExecTaskType taskType, int rand_tile);
static char * GetPhysicalTileQuery(char *query_string, ExecTaskType taskType, int rand_tile,
                                   TaskNode *taskNode);
static char * ExplainOnHostingWorker(char *physicalQuery, TaskNode *taskNode);
static void distributed_mobilitydb_explain_internal(Query *query, int cursorOptions, IntoClause *into,
                       ExplainState *es, const char *queryString, ParamListInfo params,
                       QueryEnvironment *queryEnv);

/*
 * True while this backend is already inside distributed_mobilitydb_explain.
 * Generic, same-process reentrancy guard: catches ANY nested EXPLAIN reached
 * while our own hook is already running -- not just the one dispatch
 * function (ExplainOnHostingWorker) the marker below was written for -- so a
 * future dispatch site that forgets to prepend the marker still can't
 * recurse. Reset in PG_FINALLY so an elog(ERROR) partway through can't leave
 * it stuck true for the rest of the session.
 */
static bool dmdb_explain_in_progress = false;

/* create custom scan method for the spatiotemporal executor */
CustomScanMethods SpatiotemporalExecutorMethod = {
        "DistributedSpatiotemporalQueryPlanner",
        SpatiotemporalExecutorCreateScan
};

/*
 * Define executor methods for the different executor types.
 */
static CustomExecMethods SpatiotemporalExecutorMethods = {
        .CustomName = "SpatiotemporalExecutorScan",
        .ExplainCustomScan = SpatiotemporalExplainScan
};

/*
 * spatiotemporal_explain is the executor hook that is called when
 * postgres wants to explain a query.
 */
extern void
distributed_mobilitydb_explain(Query *query, int cursorOptions, IntoClause *into,
                       ExplainState *es, const char *queryString, ParamListInfo params,
                       QueryEnvironment *queryEnv)
{
    /* dmdb_explain_in_progress: see its own comment. Covers same-process
     * recursion generically; the marker check inside _internal still
     * separately covers the cross-process case (a worker backend receiving
     * a dispatched EXPLAIN has never entered this function before, so this
     * flag is false there too). */
    if (dmdb_explain_in_progress)
    {
        CitusExplainOneQuery(query, cursorOptions, into, es, queryString, params, queryEnv);
        return;
    }

    dmdb_explain_in_progress = true;
    PG_TRY();
    {
        distributed_mobilitydb_explain_internal(query, cursorOptions, into, es, queryString, params, queryEnv);
    }
    PG_FINALLY();
    {
        dmdb_explain_in_progress = false;
    }
    PG_END_TRY();
}

static void
distributed_mobilitydb_explain_internal(Query *query, int cursorOptions, IntoClause *into,
                       ExplainState *es, const char *queryString, ParamListInfo params,
                       QueryEnvironment *queryEnv)
{
    /* Var_Explain_Passthrough_Marker (internal): ExplainOnHostingWorker below
     * dispatches a literal "EXPLAIN (FORMAT JSON) <physical shard query>" to
     * the owning worker via run_command_on_workers() to get a real physical
     * plan for one shard. Since this extension's ExplainOneQuery_hook is
     * loaded on every node, that dispatched EXPLAIN re-enters this very
     * function on the worker -- and because the physical query still carries
     * the self-join tile_key/eDwithin shape this planner looks for, it
     * matches again and recurses into the full custom "Distributed
     * Spatiotemporal Planner" section a second time. A session GUC can't
     * signal this instead -- run_command_on_workers() opens a fresh
     * connection per call, so a SET on one dispatch never carries over to
     * another, and packing "SET ...; EXPLAIN ..." into one dispatched string
     * doesn't work either, since run_command_on_workers() returns only the
     * FIRST statement's result (confirmed empirically: 'SELECT 1; SELECT 2'
     * returns 1). Instead, ExplainOnHostingWorker prepends this literal
     * marker as a SQL comment directly in the dispatched query text --
     * self-contained in the one query string over one one-shot connection,
     * so detecting it here requires no session/connection state at all.
     * Also checks Var_Same_Tile_Dispatch_Marker: see its comment in
     * distributed_mobilitydb_planner.h for why both hooks need to recognize
     * both markers. */
    if (strstr(queryString, Var_Explain_Passthrough_Marker) != NULL ||
        strstr(queryString, Var_Same_Tile_Dispatch_Marker) != NULL)
    {
        CitusExplainOneQuery(query, cursorOptions, into, es, queryString, params, queryEnv);
        return;
    }

    DistributedSpatiotemporalQueryPlan *distPlan = (DistributedSpatiotemporalQueryPlan *)
            palloc0(sizeof(DistributedSpatiotemporalQueryPlan));
    DistributedQueryExplain *curDistributedQueryExplain = (DistributedQueryExplain *)
            palloc0(sizeof(DistributedQueryExplain));
    InitializeDistributedQueryExplain(curDistributedQueryExplain, es, queryString);
    /* Plan a copy: planning mutates the Query tree in place, and `query`
     * itself must stay pristine in case we fall back to CitusExplainOneQuery
     * below, which plans it again from scratch. */
    PlannedStmt *result = distributed_mobilitydb_planner_internal(copyObject(query),
                                                          curDistributedQueryExplain->query_string,
                                                          cursorOptions, params,
                                                          distPlan, true);

    /* If our custom planning bailed out, the query was already handled by
     * Citus/Postgres directly and distPlan was never fully populated -
     * delegate the explain output to Citus and skip our custom section.
     *
     * RewriteSegmentedDistFuncCalls is one such bail-out (a bare
     * distributed-function call over a segmented table, rewritten into an
     * explicit grouped aggregate and handed to Citus directly) -- but
     * unlike a genuine bail-out, distPlan->tablesList *was* populated (that
     * happens before the rewrite runs), so there's enough to show a proper
     * "Distributed Spatiotemporal Planner" section instead of falling all
     * the way through to a bare Citus explain: ExplainSegmentedRewrite
     * prints the usual query-type/table-info header this extension's other
     * strategies show, then embeds Citus' own explain of the rewritten
     * query (which is real and accurate -- it's what actually runs) as the
     * "Query Plan" detail, rather than reimplementing Citus' own
     * distributed-aggregate plan display from scratch. */
    if (result != NULL)
    {
        if (distPlan->segmentedRewriteQuery != NULL)
        {
            ExplainSegmentedRewrite(distPlan, es, cursorOptions, into, params, queryEnv);
            return;
        }
        CitusExplainOneQuery(query,cursorOptions,into,es,queryString,params,queryEnv);
        return;
    }

    /* Explain using Distributed MobilityDB  */
    ExplainOpenGroup("DistributedQueryExplain", "Distributed Query", true, es);
    ExplainQueryType(distPlan,es);
    ExplainQueryParameters(distPlan, es, 2);
    ExplainQueryPlan(distPlan, es, 2, query, cursorOptions, into, queryString, params, queryEnv);
    ExplainCloseGroup("DistributedQueryExplain", "Distributed Query", true, es);

}
/*
 * Let PostgreSQL know about the custom scan nodes.
 */
void
RegisterSpatiotemporalPlanMethods(void)
{
    RegisterCustomScanMethods(&SpatiotemporalExecutorMethod);
}

/* SpatiotemporalExecutorCreateScan is the CustomScanMethods callback that builds the scan's execution state. */
static Node *
SpatiotemporalExecutorCreateScan(CustomScan *scan)
{
    SpatiotemporalScanState *scanState = palloc0(sizeof(SpatiotemporalScanState));

    scanState->customScanState.ss.ps.type = T_CustomScanState;
    scanState->distributedSpatiotemporalPlan = GetSpatiotemporalDistributedPlan(scan);
    scanState->customScanState.methods = &SpatiotemporalExecutorMethods;
    scanState->finishedPreScan = false;
    scanState->finishedRemoteScan = false;

    return (Node *) scanState;
}

/*
 * Initialize the distributed query explain
 */
static void
InitializeDistributedQueryExplain(DistributedQueryExplain *distributedQueryExplain,
                                  ExplainState *es, const char *queryString)
{
    /*
     * replaceWord(..., "explain ", "") only matched a literal space right
     * after "explain" -- a query with any other whitespace there (a
     * newline right after EXPLAIN, a common multi-line formatting style,
     * or even just leading
     * whitespace before "EXPLAIN" itself, e.g. a query string starting
     * with a blank line) left the literal word "explain" embedded at the
     * front of the "stripped" query string. That string is later
     * re-parsed (ParseQueryString) as if it were the real query -- parsing
     * it as a *nested* EXPLAIN statement instead, and handing that Query
     * (wrapping an ExplainStmt, not a plain SELECT) to Citus'
     * distributed_planner() segfaulted the backend (reproduced on a query
     * spanning multiple lines with EXPLAIN on its own line, and again via a
     * query string with a leading blank line before EXPLAIN). Skip *any*
     * leading whitespace first,
     * then strip "explain" plus *any* following whitespace, instead of
     * assuming the string starts with "explain" followed by exactly one
     * space.
     */
    char *lowered = toLower((char *) queryString);
    char *stripped = lowered;
    while (*stripped == ' ' || *stripped == '\t' || *stripped == '\n' || *stripped == '\r')
        stripped++;
    if (strncmp(stripped, "explain", 7) == 0)
    {
        stripped += 7;
        while (*stripped == ' ' || *stripped == '\t' || *stripped == '\n' || *stripped == '\r')
            stripped++;
    }
    StringInfo tmp = makeStringInfo();
    appendStringInfo(tmp, "%s", stripped);
    distributedQueryExplain->query_string = tmp->data;
}

/*
 * Explain the query type that can be one of the following: noncolocated, colocated, range, knn, full scan, filtered scan
 */
static void ExplainQueryType(DistributedSpatiotemporalQueryPlan *distPlan, ExplainState *es)
{
    StringInfo temp = makeStringInfo();
    bool hasReferenceTableJoin = distPlan->tablesList != NULL && distPlan->tablesList->refCount > 0;
    appendStringInfo(temp, "(Query Type: %s)",
                     getQueryType(distPlan->strategies, distPlan->hasWhereClause, hasReferenceTableJoin));
    ExplainPropertyText("Distributed Spatiotemporal Planner", temp->data, es);
}

/*
 * getQueryType renders the combination of chosen strategies as a short
 * human-readable label.
 *
 * hasReferenceTableJoin distinguishes PredicatePushDown's two distinct
 * shapes (distributed_mobilitydb_planner.c's ProcessPredicateClause adds
 * this same strategy for both): a genuine single-table spatiotemporal
 * range/window query (e.g. "WHERE t.trip && stbox(<bbox>, <tstzspan>)",
 * no join at all) vs. a single spatiotemporal table joined against a
 * reference table on an intersection/distance predicate (e.g. BerlinMOD
 * Q4's "trips t, vehicles_ref v, points_ref p WHERE ... AND
 * ST_Intersects(...)") -- the former is labeled "Range Query", the latter
 * "Broadcast Join" (both per explicit request): a reference table is
 * fully replicated ("broadcast") to every node, so this predicate is
 * pushed down and evaluated locally against each tile's own copy with no
 * reshuffle needed -- the standard distributed-systems name for exactly
 * this join pattern. Not the same thing as the existing "Range" label
 * above (TileScanRebalancer -- an actual tile-rebalance, a different
 * strategy entirely).
 */
static char * getQueryType(List *strategies, bool hasWhereClause, bool hasReferenceTableJoin)
{
    ListCell *cell = NULL;
    bool colocated = false;
    bool range = false;
    bool knn = false;
    bool predicatePushDown = false;
    foreach(cell, strategies)
    {
        StrategyType strategy = (StrategyType)lfirst_int(cell);
        if (strategy == NonColocation)
            return "Non Colocated";
        else if (strategy == Colocation)
            colocated = true;
        else if (strategy == TileScanRebalancer)
            range = true;
        else if (strategy == KNN)
            knn = true;
        else if (strategy == PredicatePushDown)
            predicatePushDown = true;
    }
    if (colocated && range)
        return "Colocated - Range";
    else if (range && knn)
        return "Range - Knn";
    else if (colocated)
        return "Colocated";
    else if (range)
        return "Range";
    else if (knn)
        return "Knn";
    else if (predicatePushDown && !hasReferenceTableJoin)
        return "Range Query";
    else if (predicatePushDown && hasReferenceTableJoin)
        return "Broadcast Join";
    else if (hasWhereClause)
        return "Filtered Scan";
    else
        return "Full Scan";
}

/*
 * GetRepresentativeWorkerQuery plans rewrittenQuery through Citus' own
 * distributed_planner() (the same function this extension's own planner
 * hook hands a segmented rewrite to for real execution -- see
 * distributed_mobilitydb_planner.c) and returns the literal,
 * shard-qualified SQL text of its FIRST task (TaskQueryString,
 * deparse_shard_query.h) -- the actual query Citus sends to one worker,
 * not an approximation reconstructed by this extension via text
 * substitution. Every tile's own task differs only in which shard(s) it
 * targets, not in shape, so one is representative of all -- matching the
 * "Tasks Shown: One of N" convention Citus' own EXPLAIN already uses in
 * the Query Plan section just below this. Returns NULL if the plan doesn't
 * resolve to a genuine distributed CustomScan (shouldn't happen for a
 * query that already reached this function, but this is EXPLAIN-only
 * display -- falling back to omitting the line costs nothing, unlike
 * risking a wrong guess).
 *
 * Deliberately plans a FRESH copy of rewrittenQuery rather than the same
 * Query object CitusExplainOneQuery goes on to plan again just below --
 * distributed_planner() (like most Postgres planner entry points)
 * mutates its input Query in place, so sharing one Query object across
 * two separate planning calls risks the second call seeing an
 * already-mutated tree.
 */
static char *
GetRepresentativeWorkerQuery(const char *rewrittenQueryString, int cursorOptions, ParamListInfo params)
{
    Query *queryForPlanning = ParseQueryString(rewrittenQueryString, NULL, 0);
    PlannedStmt *plannedStmt = distributed_planner(queryForPlanning, rewrittenQueryString,
                                                    cursorOptions, params);
    CustomScan *customScan = FetchCitusCustomScanIfExists(plannedStmt->planTree);
    if (customScan == NULL)
        return NULL;

    DistributedPlan *distributedPlan = GetDistributedPlan(customScan);
    if (distributedPlan == NULL || distributedPlan->workerJob == NULL ||
        distributedPlan->workerJob->taskList == NIL)
        return NULL;

    Task *firstTask = (Task *) linitial(distributedPlan->workerJob->taskList);
    return TaskQueryString(firstTask);
}

/*
 * ExplainSegmentedRewrite prints a custom explain section for a query that
 * RewriteSegmentedDistFuncCalls turned into an explicit grouped aggregate
 * (see its own doc comment in query_semantics.c for why a bare
 * distributed-function call needs this): the usual "Distributed
 * Spatiotemporal Planner" header/table-info this extension's other
 * strategies show, the rewritten query text itself (so it's clear *what*
 * changed and why), and Citus' own explain of that rewritten query
 * embedded as the "Query Plan" detail. The embedded plan is the real,
 * accurate one -- it's what actually runs -- so it's shown directly rather
 * than re-derived by hand; only the header/parameters section here is
 * this extension's own.
 */
static void
ExplainSegmentedRewrite(DistributedSpatiotemporalQueryPlan *distPlan, ExplainState *es,
                        int cursorOptions, IntoClause *into, ParamListInfo params,
                        QueryEnvironment *queryEnv)
{
    /*
     * Find the STRte entry explicitly rather than assuming linitial() is
     * it -- true as long as RewriteSegmentedDistFuncCalls only ever saw a
     * single-table tablesList, but that assumption broke once it started
     * accepting a segmented table joined against reference table(s) too
     * (query_semantics.c): a query that lists its reference table(s)
     * before the segmented one in FROM (e.g. "FROM vehicles_ref v,
     * trips_6t t") puts a CitusRteNode at tablesList->tables' own head
     * instead, which linitial()+blind-cast would have silently
     * type-punned as an STMultirelation.
     */
    STMultirelation *table = NULL;
    ListCell *rteCell;
    foreach(rteCell, distPlan->tablesList->tables)
    {
        Rte *rteNode = (Rte *) lfirst(rteCell);
        if (rteNode->RteType == STRte)
        {
            table = (STMultirelation *) rteNode->rte;
            break;
        }
    }
    int indent_group = 2;

    ExplainOpenGroup("DistributedQueryExplain", "Distributed Query", true, es);
    /*
     * "Broadcast Join" label only when a reference table is actually
     * joined in (tablesList->length > 1 -- the segmented table plus at
     * least one reference table, see RewriteSegmentedDistFuncCalls's own
     * comment) -- same term and same reasoning as getQueryType's own
     * PredicatePushDown-with-a-reference-table case above (BerlinMOD Q4):
     * a reference table is fully replicated ("broadcast") to every node,
     * so the rewritten query's own FROM/WHERE/join text is carried through
     * unchanged and evaluated locally against each tile's own copy, no
     * reshuffle needed. Previously read "Push Down Scan"; renamed to match
     * per explicit request, for consistency with the same join pattern's
     * label elsewhere in this file. The plain single-table case (no join
     * at all) keeps its own separate, unchanged label -- there's no join
     * to name there at all, it's just the one recombination.
     */
    const char *queryTypeLabel = distPlan->tablesList->length > 1
        ? "(Query Type: Broadcast Join)"
        : "(Query Type: Segmented Distributed Function)";
    ExplainPropertyText("Distributed Spatiotemporal Planner", queryTypeLabel, es);

    ExplainOpenGroup("QueryParameters", "Query Parameters", true, es);
    appendStringInfoSpaces(es->str, es->indent * indent_group);
    es->indent += indent_group;
    appendStringInfo(es->str, "-> Query Parameters: \n");
    appendStringInfoSpaces(es->str, es->indent * indent_group);
    appendStringInfo(es->str, "-> Table: %s\n", get_rel_name(table->catalogTableInfo.table_oid));
    es->indent += indent_group;
    appendStringInfoSpaces(es->str, es->indent * indent_group);
    appendStringInfo(es->str, "Global Index: %s\n", table->catalogTableInfo.tiling_method);
    appendStringInfoSpaces(es->str, es->indent * indent_group);
    appendStringInfo(es->str, "Local Index: %s\n", table->localIndex ? table->localIndex : "none");
    appendStringInfoSpaces(es->str, es->indent * indent_group);
    appendStringInfo(es->str, "Number of tiles: %d\n", table->catalogTableInfo.numTiles);
    appendStringInfoSpaces(es->str, es->indent * indent_group);
    appendStringInfo(es->str, "Group by (trip identifier): %s\n", table->catalogTableInfo.groupCol);
    if (distPlan->segmentedRewriteExplainNotes != NULL)
    {
        appendStringInfoSpaces(es->str, es->indent * indent_group);
        appendStringInfo(es->str, "Distributed functions:\n");
        es->indent += indent_group;
        char *notes = pstrdup(distPlan->segmentedRewriteExplainNotes);
        char *line = strtok(notes, "\n");
        while (line != NULL)
        {
            appendStringInfoSpaces(es->str, es->indent * indent_group);
            appendStringInfo(es->str, "%s\n", line);
            line = strtok(NULL, "\n");
        }
        es->indent -= indent_group;
    }
    if (distPlan->segmentedRewritePostProcessingNotes != NULL)
    {
        appendStringInfoSpaces(es->str, es->indent * indent_group);
        appendStringInfo(es->str, "Post processing functions: %s\n",
                         distPlan->segmentedRewritePostProcessingNotes);
    }
    char *workerQueryText = GetRepresentativeWorkerQuery(distPlan->segmentedRewriteQuery, cursorOptions, params);
    appendStringInfoSpaces(es->str, es->indent * indent_group);
    if (workerQueryText != NULL)
        appendStringInfo(es->str, "Worker query (representative, one of %d tile%s): %s\n",
                         table->catalogTableInfo.numTiles, table->catalogTableInfo.numTiles == 1 ? "" : "s",
                         workerQueryText);
    else
        appendStringInfo(es->str, "Worker query: (unavailable)\n");
    es->indent -= indent_group * 2;
    ExplainCloseGroup("QueryParameters", "Query Parameters", true, es);

    appendStringInfoSpaces(es->str, es->indent * indent_group);
    appendStringInfo(es->str, "-> Query Plan:\n");
    es->indent += indent_group;
    appendStringInfoSpaces(es->str, es->indent * indent_group);
    /*
     * Always GROUP BY now -- both RewriteSegmentedDistFuncCalls and
     * RewriteWhereClauseDistFuncCalls dropped their isMobilityDB-conditioned
     * DISTINCT ON path (it assumed a segmented MobilityDB table's tiles
     * hold full duplicate copies of each trip, which turned out to be false
     * for a genuinely-clipped table -- see those functions' own comments).
     * This label used to branch the same way and had gone
     * stale, printing "DISTINCT ON" over a plan that was actually a
     * HashAggregate/GROUP BY the whole time.
     */
    appendStringInfoString(es->str, "Combine per-tile fragments:\n");
    es->indent += indent_group;

    /*
     * Restates each recombined function's own worker/combiner/final
     * configuration right here, next to the actual combine step in the
     * Query Plan itself -- not just up in the Query Parameters summary
     * above (segmentedRewriteExplainNotes is the same data both places
     * read from). Someone reading top-to-bottom through the *plan*
     * shouldn't have to scroll back up to the parameters section to see
     * which op is doing the combining they're looking at right here.
     */
    if (distPlan->segmentedRewriteExplainNotes != NULL)
    {
        appendStringInfoSpaces(es->str, es->indent * indent_group);
        appendStringInfo(es->str, "Using:\n");
        es->indent += indent_group;
        char *planNotes = pstrdup(distPlan->segmentedRewriteExplainNotes);
        char *planNoteLine = strtok(planNotes, "\n");
        while (planNoteLine != NULL)
        {
            appendStringInfoSpaces(es->str, es->indent * indent_group);
            appendStringInfo(es->str, "%s\n", planNoteLine);
            planNoteLine = strtok(NULL, "\n");
        }
        es->indent -= indent_group;
    }

    /*
     * Capture Citus' own explain into a throwaway ExplainState (copying
     * over the caller's format/verbosity options, but starting fresh at
     * indent 0) rather than writing directly into `es`, so the
     * "Custom Scan (Citus Adaptive)" line -- an internal Citus plan-node
     * label, not something this rewrite's own steps need surfaced -- can
     * be stripped before the (still real, accurate) rest of the plan is
     * appended into the actual output at the right indentation.
     */
    ExplainState *capturedEs = NewExplainState();
    capturedEs->format = es->format;
    capturedEs->costs = es->costs;
    capturedEs->verbose = es->verbose;
    capturedEs->analyze = es->analyze;
    capturedEs->timing = es->timing;
    capturedEs->buffers = es->buffers;
    capturedEs->summary = es->summary;
    capturedEs->settings = es->settings;
    capturedEs->wal = es->wal;

    Query *rewrittenQuery = ParseQueryString(distPlan->segmentedRewriteQuery, NULL, 0);
    CitusExplainOneQuery(rewrittenQuery, cursorOptions, into, capturedEs,
                         distPlan->segmentedRewriteQuery, params, queryEnv);

    char *capturedPlanText = pstrdup(capturedEs->str->data);
    char *planLine = strtok(capturedPlanText, "\n");
    while (planLine != NULL)
    {
        char *trimmed = planLine;
        while (*trimmed == ' ')
            trimmed++;
        if (strncmp(trimmed, "->  Custom Scan (Citus Adaptive)", strlen("->  Custom Scan (Citus Adaptive)")) != 0 &&
            strncmp(trimmed, "Custom Scan (Citus Adaptive)", strlen("Custom Scan (Citus Adaptive)")) != 0)
        {
            appendStringInfoSpaces(es->str, es->indent * indent_group);
            appendStringInfo(es->str, "%s\n", planLine);
        }
        planLine = strtok(NULL, "\n");
    }
    es->indent -= indent_group * 2;

    ExplainCloseGroup("DistributedQueryExplain", "Distributed Query", true, es);
}


extern bool IsReshufflingRequired(List *strategies)
{
    ListCell *cell = NULL;
    foreach(cell, strategies)
    {
        StrategyType strategy = (StrategyType) lfirst_int(cell);
        if (strategy == NonColocation)
            return true;
    }
    return false;
}

/*
 * SpatiotemporalExplainScan is a custom scan explain callback function which is used to
 * print explain information
 */
void
SpatiotemporalExplainScan(CustomScanState *node, List *ancestors, struct ExplainState *es)
{
    SpatiotemporalScanState *scanState = (SpatiotemporalScanState *) node;
    DistributedSpatiotemporalQueryPlan *distributedSpatiotemporalPlan = scanState->distributedSpatiotemporalPlan;
    ExplainOpenGroup("Distributed Query", "Distributed Query", true, es);
    ExplainPropertyText("Distributed Spatiotemporal Query Plan", "Distributed Spatiotemporal Query Plan", es);
    ExplainCloseGroup("Distributed Query", "Distributed Query", true, es);
}

static void ExplainQueryPlan(DistributedSpatiotemporalQueryPlan *distPlan, ExplainState *es,
                             int indent_group, Query *query, int cursorOptions, IntoClause *into,
                             const char *queryString, ParamListInfo params, QueryEnvironment *queryEnv)
{
    appendStringInfo(es->str, "-> Query Plan:\n");
    es->indent = indent_group;
    if (distPlan->postProcessing->coordinatorLevelOperator->dupRemOperator->active)
    {
        appendStringInfoSpaces(es->str, es->indent * indent_group);
        appendStringInfo(es->str, "Remove Duplicates:\n");
    }

    if (distPlan->postProcessing->coordinatorLevelOperator->mergeOperator->active)
    {
        appendStringInfoSpaces(es->str, es->indent * indent_group);
        appendStringInfo(es->str, "Merge:\n");
    }

    if (distPlan->postProcessing->workerLevelOperator->collectOperator->active)
    {
        appendStringInfoSpaces(es->str, es->indent * indent_group);
        appendStringInfo(es->str, "Collect:\n");
    }

    if (list_length(distPlan->strategies) > 0)
    {
        /* Passed down rather than written out here: it belongs in front of
         * every task header, not only the first one. */
        int headerSpaces = es->indent * indent_group;
        es->indent -= indent_group;
        ExplainPlanStrategies(distPlan, es, indent_group + 2, headerSpaces);
    }
    else
    {
        /*
         * Full Scan / Filtered Scan: no strategy was chosen, so
         * ExplainPlanStrategies (which relies on this extension's own
         * multi-phase executor tasks) has nothing to build a plan from --
         * this query type just runs as a normal Citus distributed query,
         * no custom reshuffling involved. Embed Citus' own EXPLAIN of it
         * instead of leaving the section blank, same technique
         * ExplainSegmentedRewrite already uses for its own no-custom-
         * strategy case: it's the real plan that actually runs on the
         * workers, so shown directly rather than reimplemented by hand.
         */
        ExplainState *capturedEs = NewExplainState();
        capturedEs->format = es->format;
        capturedEs->costs = es->costs;
        capturedEs->verbose = es->verbose;
        capturedEs->analyze = es->analyze;
        capturedEs->timing = es->timing;
        capturedEs->buffers = es->buffers;
        capturedEs->summary = es->summary;
        capturedEs->settings = es->settings;
        capturedEs->wal = es->wal;

        CitusExplainOneQuery(copyObject(query), cursorOptions, into, capturedEs, queryString, params, queryEnv);

        char *capturedPlanText = pstrdup(capturedEs->str->data);
        char *planLine = strtok(capturedPlanText, "\n");
        while (planLine != NULL)
        {
            char *trimmed = planLine;
            while (*trimmed == ' ')
                trimmed++;
            if (strncmp(trimmed, "->  Custom Scan (Citus Adaptive)", strlen("->  Custom Scan (Citus Adaptive)")) != 0 &&
                strncmp(trimmed, "Custom Scan (Citus Adaptive)", strlen("Custom Scan (Citus Adaptive)")) != 0)
            {
                appendStringInfoSpaces(es->str, es->indent * indent_group);
                appendStringInfo(es->str, "%s\n", planLine);
            }
            planLine = strtok(NULL, "\n");
        }
    }
}

/*
 * ExplainPlanStrategies re-runs the executor in explain-only mode
 * (RunQueryExecutor with explain=true, so no data-modifying SPI calls
 * happen) to obtain the per-strategy tasks, then prints one representative
 * task per task type via ExplainOneTask — showing the plan for a single
 * tile stands in for all `candidates` tiles that would actually run.
 */
static void
ExplainPlanStrategies(DistributedSpatiotemporalQueryPlan *distPlan, ExplainState *es, int indent_group,
                      int headerSpaces)
{
    MultiPhaseExecutor *multiPhaseExecutor = RunQueryExecutor(distPlan, true);
    ListCell *cell = NULL;
    foreach(cell, multiPhaseExecutor->tasks)
    {
        ExecutorTask *task = (ExecutorTask *) lfirst(cell);
        /* Save/restore es->indent around each task, rather than trusting a
         * fixed delta at the bottom of this loop (the previous "es->indent
         * -= 5") to exactly cancel out whatever ExplainOneTask did to it --
         * it doesn't: ExplainOneTask's successful (localPlanText != NULL)
         * path no longer mutates es->indent at all (see its own comment),
         * and its fallback path (ExplainWorkerPlan, used when the live
         * per-tile dispatch fails) does "es->indent += 6" with no matching
         * decrement, so the net drift after one task varies by which branch
         * it took -- for a SINGLE-task query, the very next thing to happen
         * is ExplainCloseGroup, whose own indent math never cared, so this
         * went unnoticed; for a genuinely two-task query (Self Tiling Scan
         * + Neighbor Scan both present, e.g. a self-join eDwithin query
         * that needs both same-tile and reshuffled-neighbor matches --
         * reproduced directly), the second task's own indent had already
         * been driven so far off (originally negative, since appendStringInfoSpaces
         * silently prints nothing for a negative count) that its entire
         * "-> Neighbor Scan:" section rendered completely flush-left,
         * looking structurally disconnected from the first task's own,
         * correctly-indented "-> Self Tiling Scan:" section just above it.
         * Saving/restoring here guarantees every task in the loop starts
         * from the identical baseline regardless of how many tasks came
         * before it or which internal branch each one took. */
        int savedIndent = es->indent;
        appendStringInfoSpaces(es->str, headerSpaces + es->indent * indent_group + 2);
        appendStringInfo(es->str, "-> %s:\n", DatumGetCString(GetTaskType(task)));
        appendStringInfoSpaces(es->str, es->indent * indent_group + 8);
        appendStringInfo(es->str, "Task Count: %d\n", task->catalog_filtered->candidates);
        appendStringInfoSpaces(es->str, es->indent * indent_group + 8);
        appendStringInfo(es->str, "Tasks Shown: One of %d\n", task->catalog_filtered->candidates);
        appendStringInfoSpaces(es->str, es->indent * indent_group + 10);
        appendStringInfo(es->str, "-> Task:\n");
        ExplainOneTask(task, distPlan->reshuffled_table_base, es, indent_group);
        es->indent = savedIndent;
    }
}

/*
 * NormalizeWhitespace returns a palloc'd copy of text with every run of
 * whitespace (space/tab/newline/CR) collapsed to a single space, and
 * leading/trailing whitespace trimmed. AppendFormattedQueryText's own
 * clause-splitting needs this done FIRST: the query text it receives isn't
 * always a clean single line this extension generated whole-cloth -- it's
 * routinely built by splicing in verbatim substrings of whatever the user's
 * OWN original query text looked like (see BuildSelfTilingScanQueryText and
 * friends, which append the caller's own WHERE-clause text as-is), and a
 * user who typed their query across multiple lines with their own leading
 * indentation (e.g. this project's own BerlinMOD Query 6, one "AND ..."
 * per line) leaves those embedded newlines and multi-space runs sitting
 * verbatim inside the string AppendFormattedQueryText has to work with.
 * Without normalizing first, those embedded raw newlines/extra spaces leak
 * straight into the printed segments -- reproduced directly on Query 6: a
 * segment ending in the ORIGINAL text's own embedded "\n" got this
 * function's own appended "\n" tacked on right after it, printing a blank
 * line with no content at all; and a later segment starting right after a
 * user "AND ..." line's own 2-space indentation carried that raw 2-space
 * prefix straight into the output instead of this function's own
 * baseIndent, landing far to the left of every properly-indented line
 * around it.
 */
static char *
NormalizeWhitespace(const char *text)
{
    StringInfo out = makeStringInfo();
    bool lastWasSpace = true; /* starts true so leading whitespace is dropped */
    for (const char *p = text; *p != '\0'; p++)
    {
        if (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')
        {
            if (!lastWasSpace)
                appendStringInfoChar(out, ' ');
            lastWasSpace = true;
        }
        else
        {
            appendStringInfoChar(out, *p);
            lastWasSpace = false;
        }
    }
    while (out->len > 0 && out->data[out->len - 1] == ' ')
        out->data[--out->len] = '\0'; /* drop a single trailing space left by trailing input whitespace */
    return out->data;
}

/*
 * AppendFormattedQueryText appends query to str as a conventionally
 * SQL-formatted statement (each top-level clause -- FROM/JOIN/WHERE/AND --
 * starting its own line, all at the SAME baseIndent, matching standard SQL
 * style-guide layout) instead of a single unbroken line -- used for the
 * "Query:" line specifically (see ExplainOneTask), where AppendWrappedIndentedText's
 * plain character-column word-wrap turned out to still read as awkward/
 * broken: it breaks wherever the column count happens to land, including
 * mid-predicate (e.g. "... on t1.tripid <" / "t2.tripid WHERE ..."),
 * which LOOKS like an indentation problem even though the leading
 * whitespace itself is technically consistent. Breaking at real clause
 * boundaries instead reads as an intentionally laid-out query, not a
 * mid-sentence line wrap.
 *
 * Repeatedly finds the EARLIEST remaining occurrence of any of FROM/JOIN/
 * WHERE/AND in a lowercased copy of the current cursor position (reusing
 * FindKeywordToken, already used elsewhere in this codebase's own query-
 * text rewriting for the identical whitespace-bounded, case-insensitive
 * keyword-matching need), breaks the line there, and continues from that
 * keyword. Since FindKeywordToken always returns the FIRST occurrence in
 * whatever string it's handed, and cursor gets advanced to point exactly
 * AT the keyword it just broke at, a naive "just search cursor again next
 * iteration" would find that SAME keyword at position 0 forever, never
 * reaching any LATER occurrence -- reproduced directly on this project's
 * own BerlinMOD Query 6 (a chain of six "AND ..." conditions): only the
 * FIRST "and" ever broke onto its own line, every one after it silently
 * merged onto that same line since the search kept re-finding the first
 * "and" it was already sitting on. Fixed by first checking whether cursor
 * itself currently starts with one of these keywords and, if so, searching
 * for the NEXT breakpoint only in the text AFTER that keyword's own
 * length -- the segment actually printed still starts from the true
 * cursor (so the keyword itself isn't dropped), only the SEARCH skips past
 * it. "ON" is deliberately NOT a break keyword: a JOIN's own condition
 * ("join x t2 on t1.a = t2.a") reads better staying on the JOIN's own line
 * than split onto its own.
 */
static void
AppendFormattedQueryText(StringInfo str, int baseIndent, const char *label, const char *query)
{
    static const char *breakKeywords[] = {"from", "join", "where", "and", NULL};
    const char *cursor = NormalizeWhitespace(query);
    bool firstSegment = true;

    while (*cursor != '\0')
    {
        char *lowered = toLower((char *) cursor);

        int skipLen = 0;
        for (int i = 0; breakKeywords[i] != NULL; i++)
        {
            size_t kwLen = strlen(breakKeywords[i]);
            if (strncmp(lowered, breakKeywords[i], kwLen) == 0 &&
                (lowered[kwLen] == '\0' || lowered[kwLen] == ' '))
            {
                skipLen = (int) kwLen;
                break;
            }
        }

        char *earliest = NULL;
        for (int i = 0; breakKeywords[i] != NULL; i++)
        {
            char *found = FindKeywordToken(lowered + skipLen, breakKeywords[i]);
            if (found != NULL && (earliest == NULL || found < earliest))
                earliest = found;
        }

        size_t segmentLen = (earliest != NULL) ? (size_t) (earliest - lowered) : strlen(cursor);
        while (segmentLen > 0 && cursor[segmentLen - 1] == ' ')
            segmentLen--; /* trim trailing space so each printed line ends cleanly */

        appendStringInfoSpaces(str, baseIndent);
        if (firstSegment && label != NULL)
            appendStringInfoString(str, label);
        appendBinaryStringInfo(str, cursor, segmentLen);
        appendStringInfoChar(str, '\n');

        if (earliest == NULL)
            break;
        cursor += (earliest - lowered);
        firstSegment = false;
    }
}

/*
 * ExplainOneTask prints the plan for a single, randomly-chosen tile of
 * `task`. Since colocate_shards() (see create_reshuffled_multirelation)
 * physically moves each reshuffled shard onto the same worker as its
 * matching-tile shard of the base table, a tile's join is ordinarily a
 * genuine single-node operation -- so we first try GetPhysicalTileQuery(),
 * which substitutes each logical table name for its concrete shard name at
 * the chosen tile, then ExplainOnHostingWorker() dispatches a real local
 * EXPLAIN of that physical query to the one worker hosting it, returning
 * Postgres' own plan with no Citus wrapper at all. If the tiles turn out not
 * to be co-located (a stale/partial reshuffle, or a straggler placement),
 * GetPhysicalTileQuery() returns NULL and we fall back to planning the
 * logical query (pinned to the tile via a tile_key filter, GetLocalQuery())
 * through Citus' distributed_planner() directly (bypassing this extension's
 * own planner_hook, since these tables are already-registered distributed
 * spatiotemporal tables and would otherwise recurse back into our own
 * planning here), which shows the real cross-node repartition instead of a
 * misleading local-only plan.
 */
static void
ExplainOneTask(ExecutorTask *task, STMultirelation *base,ExplainState *es, int indent_group)
{
    int rand_tile = GetRandTileNum(base);
    TaskNode *taskNode = GetShardHostNode(base->catalogTableInfo.table_oid, rand_tile);

    appendStringInfoSpaces(es->str, es->indent * indent_group + 12);
    appendStringInfo(es->str, "Node: host=%s ", DatumToString(taskNode->node, TEXTOID));
    appendStringInfo(es->str, "port=%d ", taskNode->port);
    appendStringInfo(es->str, "dbname=%s\n", DatumGetCString(GetDBName()));

    /*
     * Prefer the physical, tile-substituted query (real shard table names)
     * so "Query:" shows one concrete tile example instead of the logical
     * table name. Only available when every referenced table's rand_tile
     * shard is actually co-located on taskNode; GetPhysicalTileQuery
     * returns NULL otherwise (no single physical tile name to show when the
     * tables aren't co-located), in which case we fall back to the logical
     * query pinned by a tile_key filter (GetLocalQuery) for display.
     *
     * What's printed is deliberately independent of whether
     * ExplainOnHostingWorker's *live* local EXPLAIN round-trip below
     * succeeds: that dispatch can fail for reasons unrelated to
     * co-location (e.g. connection/transaction state while already
     * mid-EXPLAIN of a repartition query), and discarding a correctly
     * substituted physicalQuery just because the live probe happened to
     * fail would defeat the point of showing it at all. When the live
     * probe does fail, we still need *some* query to hand to Citus'
     * distributed_planner() for the fallback plan below -- that must be
     * the logical query (physical shard tables aren't known to the
     * planner), so GetLocalQuery's output is always computed too.
     */
    char *physicalQuery = GetPhysicalTileQuery(task->taskQuery->data, task->taskType,
                                               rand_tile, taskNode);
    char *logicalQuery = GetLocalQuery(task->taskQuery->data, base->catalogTableInfo.table_oid,
                                       task->taskType, rand_tile);
    char *displayQuery = physicalQuery != NULL ? physicalQuery : logicalQuery;

    /* A physical shard query easily runs 150-300+ characters on one line --
     * AppendFormattedQueryText breaks it at real SQL clause boundaries
     * (FROM/JOIN/WHERE/AND) instead of an arbitrary character column, so it
     * reads as a deliberately laid-out query rather than a line wrapped
     * mid-predicate. See that function's own comment. */
    AppendFormattedQueryText(es->str, es->indent * indent_group + 12, "Query: ", displayQuery);

    char *localPlanText = physicalQuery != NULL ?
        ExplainOnHostingWorker(physicalQuery, taskNode) : NULL;
    /*
     * Output-level safety net: if the marker somehow failed to protect this
     * one dispatch (a nested "Distributed Spatiotemporal Planner" section
     * inside localPlanText means the receiving worker re-ran full custom
     * planning instead of falling through to a plain explain -- see
     * Var_Explain_Passthrough_Marker's comment for the mechanism this
     * guards; this catches it regardless of root cause, current or future),
     * treat it the same as a failed dispatch rather than embedding
     * contaminated, duplicated text in the user-visible plan.
     */
    if (localPlanText != NULL && strstr(localPlanText, "Distributed Spatiotemporal Planner") != NULL)
        localPlanText = NULL;
    if (localPlanText != NULL)
    {
        /* localPlanText is multi-line (either jsonb_pretty()'s own
         * indentation, or RenderLocalPlanTree's own per-depth indentation --
         * see dmdb.explain_raw_local_plan). Every line gets the
         * SAME base indent "Node:"/"Query:" themselves use just above
         * (es->indent * indent_group + 12) -- two earlier versions of this
         * both got it wrong in opposite directions: printing that base
         * indent only once before the whole (already multi-line) block let
         * every line after its own first embedded '\n' land flush at
         * column 0, visually detached from the task it belongs to; a next
         * attempt fixed that but computed a SEPARATE, deeper base
         * (es->indent += 6 before multiplying) that put the plan's first
         * line a disproportionate distance to the right of "Query:" instead
         * of directly under it. Reusing the identical formula anchors the
         * plan's first line right under "Query:", with the tree's own
         * internal per-depth indentation (the "->"/two-space nesting)
         * showing its actual shape from there. */
        int baseIndent = es->indent * indent_group + 12;
        appendStringInfoSpaces(es->str, baseIndent);
        appendStringInfoString(es->str, "Local Plan:\n");
        char *lineStart = localPlanText;
        /* *lineStart != '\0' guard: RenderLocalPlanTree's own output always
         * ends with a trailing '\n' (every recursive line, including the
         * last, appends one) -- without this guard, the final split after
         * that trailing newline is an empty tail string, which would still
         * print one extra, content-less indented line before the loop
         * naturally ends. */
        while (lineStart != NULL && *lineStart != '\0')
        {
            char *lineEnd = strchr(lineStart, '\n');
            size_t lineLen = (lineEnd != NULL) ? (size_t) (lineEnd - lineStart) : strlen(lineStart);
            appendStringInfoSpaces(es->str, baseIndent);
            appendBinaryStringInfo(es->str, lineStart, lineLen);
            appendStringInfoChar(es->str, '\n');
            lineStart = (lineEnd != NULL) ? lineEnd + 1 : NULL;
        }
        return;
    }

    Query *parse = ParseQueryString(logicalQuery, NULL, 0);
    PlannedStmt *plan = distributed_planner(parse, logicalQuery, 0, NULL);
    instr_time planduration;
    INSTR_TIME_SET_ZERO(planduration);

    /*
     * Captured into a separate ExplainState first (same pattern as
     * ExplainSegmentedRewrite), not written directly into es -- this
     * fallback only runs when GetPhysicalTileQuery couldn't find a single
     * physical tile to show (see this function's own top comment: the query
     * needs a cross-node repartition). Capturing first lets the output below
     * keep the plan's own nodes, structure and cost estimates while leaving
     * out the executor bookkeeping entries (job and task-count lines) that
     * don't describe the plan itself.
     */
    ExplainState *capturedEs = NewExplainState();
    capturedEs->format = es->format;
    capturedEs->costs = es->costs;
    capturedEs->verbose = es->verbose;
    capturedEs->analyze = es->analyze;
    capturedEs->timing = es->timing;
    capturedEs->buffers = es->buffers;
    capturedEs->summary = es->summary;
    capturedEs->settings = es->settings;
    capturedEs->wal = es->wal;

    DestReceiver *tupleStoreDest = CreateTuplestoreDestReceiver();
    ExplainWorkerPlan(plan, tupleStoreDest, capturedEs, logicalQuery, NULL, NULL,
                      &planduration);
    ExplainEndOutput(capturedEs);

    /* Same base indent "Node:"/"Query:" themselves use just above (this
     * function's own established formula) -- keeps this fallback's output
     * visually anchored under the task it belongs to, matching the
     * localPlanText branch above. No matching "es->indent -=" needed (this
     * is the last statement in the function): ExplainPlanStrategies' own
     * loop already saves/restores es->indent around this whole call
     * regardless of which branch ran. */
    int fallbackBaseIndent = es->indent * indent_group + 12;
    char *capturedPlanText = pstrdup(capturedEs->str->data);
    char *planLine = strtok(capturedPlanText, "\n");
    while (planLine != NULL)
    {
        char *trimmed = planLine;
        while (*trimmed == ' ')
            trimmed++;
        /* Skip a leading "->  " (a plan-tree connector, not part of the
         * node's own name) before matching -- these entries appear either
         * as a bare node name or preceded by a connector, depending on tree
         * depth/position. */
        char *afterArrow = trimmed;
        if (strncmp(afterArrow, "->", 2) == 0)
        {
            afterArrow += 2;
            while (*afterArrow == ' ')
                afterArrow++;
        }
        bool isBookkeepingLine =
            strncmp(afterArrow, "Custom Scan (Citus Adaptive)", strlen("Custom Scan (Citus Adaptive)")) == 0 ||
            strncmp(afterArrow, "MapMergeJob", strlen("MapMergeJob")) == 0 ||
            strncmp(trimmed, "Map Task Count:", strlen("Map Task Count:")) == 0 ||
            strncmp(trimmed, "Merge Task Count:", strlen("Merge Task Count:")) == 0 ||
            strncmp(trimmed, "Task Count: 1", strlen("Task Count: 1")) == 0 ||
            strncmp(trimmed, "Tasks Shown: None, not supported for re-partition queries",
                   strlen("Tasks Shown: None, not supported for re-partition queries")) == 0;
        if (!isBookkeepingLine)
        {
            appendStringInfoSpaces(es->str, fallbackBaseIndent);
            appendStringInfo(es->str, "%s\n", planLine);
        }
        planLine = strtok(NULL, "\n");
    }
}

/*
 * GetLocalQuery pins query_string to one representative tile by adding a
 * literal `<alias>.tile_key = rand_tile` predicate for every range table
 * entry that actually has a tile_key column, so Citus' shard pruning
 * narrows each such table down to the single matching shard instead of
 * planning across all of them.
 */
static char *
GetLocalQuery(char *query_string, Oid base, ExecTaskType taskType, int rand_tile)
{
    if (query_string == NULL)
        return NULL;

    Query *query = ParseQueryString(query_string, NULL, 0);
    List *rangeTableList = ExtractRangeTableEntryList(query);
    StringInfo tileKeyConditions = makeStringInfo();

    ListCell *rangeTableCell = NULL;
    foreach(rangeTableCell, rangeTableList)
    {
        RangeTblEntry *rangeTableEntry = (RangeTblEntry *) lfirst(rangeTableCell);
        /*
         * ExtractRangeTableEntryList recurses into CTEs/subqueries, so this
         * list can include non-relation entries (RTE_CTE for a self-joined
         * CTE reference, etc.) with no real relid at all -- skip those
         * before doing any relid-based lookup (see the matching guard and
         * comment in GetPhysicalTileQuery, which segfaulted without it).
         */
        if (rangeTableEntry->rtekind != RTE_RELATION)
            continue;
        /* Only tables tiled by this extension's own machinery (a
         * distributed spatiotemporal table, or a plain table reshuffled
         * to be colocated with one) actually have a tile_key column --
         * unconditionally pinning every range table entry (as this used
         * to) added "alias.tile_key = N" for reference tables too, which
         * have no such column at all, producing "column v.tile_key does
         * not exist" instead of a plan. */
        if (!IsDistributedSpatiotemporalTable(rangeTableEntry->relid) &&
            !IsReshuffledTable(rangeTableEntry->relid))
            continue;
        appendStringInfo(tileKeyConditions, "%s.%s = %d AND ", rangeTableEntry->eref->aliasname,
                         Var_Catalog_Tile_Key, rand_tile);
    }

    if (tileKeyConditions->len == 0)
        return query_string;

    /*
     * Inserted right after the query's own WHERE keyword rather than
     * appended at the very end -- appending unconditionally landed these
     * AND-joined conditions after a trailing ORDER BY whenever the task
     * query had one, silently folding them into the ORDER BY expression
     * list instead of the WHERE clause:
     * "ORDER BY ..., l2.licence AND t1.tile_key = 5 AND ..." parses as one
     * AND-expression whose left operand is l2.licence (text), producing
     * "argument of AND must be type boolean, not type text" instead of
     * pinning the query to one tile.
     */
    StringInfo key = makeStringInfo();
    appendStringInfo(key, "WHERE %s", tileKeyConditions->data);

    /*
     * A case-sensitive search for the literal lowercase "where" (as
     * replaceWord did here previously) breaks once an earlier stage (e.g.
     * AddTilingKey's own self-join tile-key equality predicate, tile_tasks.c)
     * has already injected its own capitalized "WHERE ... AND" clause into
     * query_string: the search skips right past that clause and matches the
     * *next* lowercase "where" instead, which can be out of scope for the
     * conditions being inserted -- reproduced on a self-joined CTE whose own
     * WHERE had already been capitalized this way: the outer query had a
     * second, later WHERE outside the CTE, so this used to match that one
     * instead, splicing in "t1.tile_key = ..." where t1/t2 aren't in scope
     * ("missing FROM-clause entry for table t1"). Locate the keyword
     * case-insensitively via FindKeywordToken on a
     * lowercased copy (same byte length as the original, so the returned
     * offset is valid against it) and splice the new conditions in at that
     * exact position instead.
     */
    char *lowered = toLower(query_string);
    char *whereToken = FindKeywordToken(lowered, "where");
    if (whereToken == NULL)
        return query_string;

    size_t offset = whereToken - lowered;
    StringInfo result = makeStringInfo();
    appendBinaryStringInfo(result, query_string, offset);
    appendStringInfo(result, "%s", key->data);
    appendStringInfo(result, "%s", query_string + offset + strlen("where"));
    return result->data;
}

/*
 * GetPhysicalTileQuery checks that every table referenced by query_string
 * has its rand_tile shard physically co-located on taskNode; if so, it
 * substitutes each logical table name for its concrete shard-qualified name
 * (one tile example, e.g. trips_passenger_6t -> trips_passenger_6t_102008)
 * and returns the resulting query text. Returns NULL if any table's
 * matching tile lives elsewhere, signalling the caller to fall back to a
 * Citus-routed explain instead, since there's then no single physical tile
 * name that represents the whole query.
 */
static char *
GetPhysicalTileQuery(char *query_string, ExecTaskType taskType, int rand_tile, TaskNode *taskNode)
{
    char *targetNode = DatumToString(taskNode->node, TEXTOID);
    Query *query = ParseQueryString(query_string, NULL, 0);
    List *rangeTableList = ExtractRangeTableEntryList(query);
    StringInfo physicalQuery = makeStringInfo();
    appendStringInfo(physicalQuery, "%s", query_string);

    ListCell *rangeTableCell = NULL;
    foreach(rangeTableCell, rangeTableList)
    {
        RangeTblEntry *rangeTableEntry = (RangeTblEntry *) lfirst(rangeTableCell);

        /*
         * ExtractRangeTableEntryList recurses into CTEs/subqueries (see the
         * comment on its other call site in distributed_mobilitydb_planner.c),
         * so this list can include non-relation entries (e.g. RTE_CTE for a
         * self-joined CTE reference like "Temp t1, Temp t2") that have no
         * real relid at all. IsCitusTableType/GetShardHostNode are raw Oid
         * lookups, not defensive SPI-wrapped catalog scans -- calling them
         * with an RTE_CTE's garbage/invalid relid segfaulted the backend
         * (reproduced on a self-joined CTE). Skip anything that isn't a
         * real table reference before touching relid.
         */
        if (rangeTableEntry->rtekind != RTE_RELATION)
            continue;

        /*
         * A Citus reference table is replicated to every node under the
         * same shard id/name everywhere -- it has no per-tile shard to
         * match against rand_tile, so the ordinary shardminvalue=rand_tile
         * lookup below always finds nothing for it and made this whole
         * function bail out to NULL for any query joining a distributed
         * spatiotemporal table against so much as one reference table --
         * even though a reference table is trivially co-located with taskNode
         * by definition (it's on every node), and even though the
         * genuinely tiled table(s) in the same query COULD have been
         * substituted correctly. Skip the co-location check for it
         * entirely and look its one shard name up directly instead.
         */
        if (IsCitusTableType(rangeTableEntry->relid, REFERENCE_TABLE))
        {
            char *shardName = GetReferenceTableShardName(rangeTableEntry->relid);
            if (shardName == NULL)
                return NULL;

            StringInfo tableName = makeStringInfo();
            appendStringInfo(tableName, "%s ", get_rel_name(rangeTableEntry->relid));
            char *rewritten = replaceWord(physicalQuery->data, tableName->data, shardName);
            resetStringInfo(physicalQuery);
            appendStringInfo(physicalQuery, "%s", rewritten);
            continue;
        }

        TaskNode *rteNode = GetShardHostNode(rangeTableEntry->relid, rand_tile);
        if (rteNode->node == (Datum) 0 || rteNode->port != taskNode->port ||
            strcmp(DatumToString(rteNode->node, TEXTOID), targetNode) != 0)
        {
            return NULL;
        }

        StringInfo tableName = makeStringInfo();
        if (IsReshuffledTable(rangeTableEntry->relid))
            appendStringInfo(tableName, "%s.%s", Var_Schema, get_rel_name(rangeTableEntry->relid));
        else
            appendStringInfo(tableName, "%s ", get_rel_name(rangeTableEntry->relid));

        char *shardName = GetRandomTileId(rangeTableEntry->relid, taskType, rand_tile);
        char *rewritten = replaceWord(physicalQuery->data, tableName->data, shardName);
        resetStringInfo(physicalQuery);
        appendStringInfo(physicalQuery, "%s", rewritten);
    }

    return physicalQuery->data;
}

/*
 * ExplainOnHostingWorker runs `EXPLAIN (FORMAT JSON)` for physicalQuery
 * (already tile-substituted by GetPhysicalTileQuery) directly on taskNode
 * via run_command_on_workers() (JSON format always returns exactly one row,
 * which run_command_on_workers() requires), returning the pretty-printed
 * plan. Returns NULL if the dispatch itself fails.
 */
static char *
ExplainOnHostingWorker(char *physicalQuery, TaskNode *taskNode)
{
    /* Saved so planText can be copied back into the caller's own context
     * below, before SPI_finish() tears down the context SPI_connect()
     * switched CurrentMemoryContext to. SPI_getvalue's return value lives in
     * that context and doesn't survive SPI_finish() -- returning it
     * unabridged left a dangling pointer that the NEXT allocation in the
     * same (now-freed) memory happens to overwrite before the caller ever
     * reads it, corrupting the "JSON plan" text into a copy of whatever got
     * allocated there instead. In practice that next allocation is es->str's
     * own buffer growing (via repalloc) as ExplainOneTask keeps appending to
     * it right after this call returns -- so the printed "plan" ends up
     * being a stray copy of the *outer* explain's own already-written
     * header text, byte for byte, landing right where the real JSON plan
     * should have gone (reproduced directly: an elog() call placed right
     * after this function returned showed the plan text containing that
     * elog's own formatted message instead of JSON, proving the pointer was
     * already dangling and getting overwritten by whatever allocated next).
     */
    MemoryContext callerContext = CurrentMemoryContext;

    char *targetNode = DatumToString(taskNode->node, TEXTOID);

    /* Marker-wrapped (see WrapPassthroughExplainCommand) so the hook on the
     * receiving worker falls through to a plain explain instead of
     * recursing into the custom distributed planner (see the comment on
     * Var_Explain_Passthrough_Marker in distributed_mobilitydb_explain
     * above). */
    StringInfo innerCommand = makeStringInfo();
    appendStringInfo(innerCommand, "EXPLAIN (FORMAT JSON) %s", physicalQuery);
    char *explainCommandText = WrapPassthroughExplainCommand(innerCommand->data);

    int spi_result = SPI_connect();
    if (spi_result != SPI_OK_CONNECT)
    {
        elog(ERROR, "Could not connect to database using SPI");
    }

    /* dmdb.explain_raw_local_plan (off by default): the indented,
     * Postgres-EXPLAIN-TEXT-style tree (RenderLocalPlanTree,
     * sql/helper_functions/explain_visualization.sql) is what shows by
     * default (flag unset or explicitly "off"); SET ... = on switches to
     * the raw jsonb_pretty() JSON dump instead. (result::jsonb)->0->'Plan':
     * result is EXPLAIN (FORMAT JSON)'s own output text, "[{\"Plan\":
     * {...}}]" -- ->0 unwraps the single-element array FORMAT JSON always
     * produces, ->'Plan' reaches the actual plan node RenderLocalPlanTree
     * expects. */
    const char *rawPlanFlag = GetConfigOption("dmdb.explain_raw_local_plan", true, false);
    bool showRawJson = (rawPlanFlag != NULL && strcmp(rawPlanFlag, "on") == 0);

    StringInfo dispatchQuery = makeStringInfo();
    if (showRawJson)
        appendStringInfo(dispatchQuery,
                         "SELECT jsonb_pretty(result::jsonb) FROM run_command_on_workers(%s) "
                         "WHERE nodename = %s AND nodeport = %d AND success",
                         quote_literal_cstr(explainCommandText),
                         quote_literal_cstr(targetNode), taskNode->port);
    else
        appendStringInfo(dispatchQuery,
                         "SELECT RenderLocalPlanTree((result::jsonb)->0->'Plan') FROM run_command_on_workers(%s) "
                         "WHERE nodename = %s AND nodeport = %d AND success",
                         quote_literal_cstr(explainCommandText),
                         quote_literal_cstr(targetNode), taskNode->port);
    spi_result = SPI_execute(dispatchQuery->data, true, 1);

    char *planText = NULL;
    if (spi_result == SPI_OK_SELECT && SPI_processed > 0)
    {
        char *spiValue = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
        MemoryContext spiContext = MemoryContextSwitchTo(callerContext);
        planText = pstrdup(spiValue);
        MemoryContextSwitchTo(spiContext);
    }

    spi_result = SPI_finish();
    if (spi_result != SPI_OK_FINISH)
    {
        elog(ERROR, "Could not disconnect from database using SPI");
    }

    return planText;
}

static void
ExplainWorkerPlan(PlannedStmt *plannedstmt, DestReceiver *dest, ExplainState *es,
                  const char *queryString, ParamListInfo params, QueryEnvironment *queryEnv,
                  const instr_time *planduration)
{
    QueryDesc  *queryDesc;
    instr_time	starttime;
    double		totaltime = 0;
    int			eflags;
    int			instrument_option = 0;

    Assert(plannedstmt->commandType != CMD_UTILITY);

    if (es->analyze && es->timing)
        instrument_option |= INSTRUMENT_TIMER;
    else if (es->analyze)
        instrument_option |= INSTRUMENT_ROWS;

    if (es->buffers)
        instrument_option |= INSTRUMENT_BUFFERS;
#if PG_VERSION_NUM >= PG_VERSION_13
    if (es->wal)
        instrument_option |= INSTRUMENT_WAL;
#endif
    /*
     * We always collect timing for the entire statement, even when node-level
     * timing is off, so we don't look at es->timing here.  (We could skip
     * this if !es->summary, but it's hardly worth the complication.)
     */
    INSTR_TIME_SET_CURRENT(starttime);

    /*
     * Use a snapshot with an updated command ID to ensure this query sees
     * results of any previously executed queries.
     */
    PushActiveSnapshot(GetTransactionSnapshot());
    UpdateActiveSnapshotCommandId();

    /* Create a QueryDesc for the query */
    queryDesc = CreateQueryDesc(plannedstmt, queryString,
                                GetActiveSnapshot(), InvalidSnapshot,
                                dest, params, queryEnv, instrument_option);

    /* Select execution options */
    if (es->analyze)
        eflags = 0;				/* default run-to-completion flags */
    else
        eflags = EXEC_FLAG_EXPLAIN_ONLY;

    /* call ExecutorStart to prepare the plan for execution */
    ExecutorStart(queryDesc, eflags);

    /* Execute the plan for statistics if asked for */
    if (es->analyze)
    {
        ScanDirection dir = ForwardScanDirection;

        /* run the plan */
        ExecutorRun(queryDesc, dir, 0L, true);

        /* run cleanup too */
        ExecutorFinish(queryDesc);
    }

    ExplainOpenGroup("Query", NULL, true, es);

    /* Create textual dump of plan tree */
    ExplainPrintPlan(es, queryDesc);

    if (es->summary && planduration)
    {
        double		plantime = INSTR_TIME_GET_DOUBLE(*planduration);

        ExplainPropertyFloat("Planning Time", "ms", 1000.0 * plantime, 3, es);
    }

    /* Print info about runtime of triggers */
    if (es->analyze)
        ExplainPrintTriggers(es, queryDesc);

    /*
     * Print info about JITing. Tied to es->costs because we don't want to
     * display this in regression tests, as it'd cause output differences
     * depending on build options.  Might want to separate that out from COSTS
     * at a later stage.
     */
    if (es->costs)
        ExplainPrintJITSummary(es, queryDesc);

    /*
     * Close down the query and free resources.  Include time for this in the
     * total execution time (although it should be pretty minimal).
     */
    INSTR_TIME_SET_CURRENT(starttime);

    ExecutorEnd(queryDesc);

    FreeQueryDesc(queryDesc);

    PopActiveSnapshot();
    /* We need a CCI just in case query expanded to multiple plans */
    if (es->analyze)
        CommandCounterIncrement();

    //totaltime += elapsed_time(&starttime);

    /*
     * We only report execution time if we actually ran the query (that is,
     * the user specified ANALYZE), and if summary reporting is enabled (the
     * user can set SUMMARY OFF to not have the timing information included in
     * the output).  By default, ANALYZE sets SUMMARY to true.
     */
    if (es->summary && es->analyze)
        ExplainPropertyFloat("Execution Time", "ms", 1000.0 * totaltime, 3,
                             es);

    //*executionDurationMillisec = totaltime * 1000;

    ExplainCloseGroup("Query", NULL, true, es);
}
