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

#include "catalog/table_ops.h"
#include <distributed/multi_logical_planner.h>
#include "utils/planner_utils.h"
#include "utils/helper_functions.h"
#include "catalog/pg_dist_spatiotemporal_dist_functions.h"
#include <executor/spi.h>
#include <utils/builtins.h>
#include <utils/guc.h>

/*
 * GetTilingSchemeInfo loads relationId's pg_dist_spatiotemporal_tables row
 * into an in-memory STMultirelationCatalog: its tiling method/type/
 * granularity, tile count, distribution column, and related metadata.
 */
extern STMultirelationCatalog
GetTilingSchemeInfo(Oid relationId)
{
    /* groupCol/internalType/reshuffledTable aren't read from
     * pg_dist_spatiotemporal_tables here (they're filled in by other code
     * paths later) -- zero-initializing means they default to a safe NULL
     * instead of whatever garbage was already on the stack, which
     * previously clobbered the zeroed STMultirelation this gets copied
     * into (see GetMultirelationInfo, which palloc0's its multirelation
     * before this overwrites catalogTableInfo wholesale). */
    STMultirelationCatalog catalog = {0};
    Datum datumArray[Natts_MTS];
    bool isNullArray[Natts_MTS];
    ScanKeyData scanKey[1];
    bool indexOK = false;
    Relation pgMTS = table_open(MTSRelationId(), RowExclusiveLock);
    ScanKeyInit(&scanKey[0], Anum_MTS_oid + 1,
                BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(relationId));

    SysScanDesc scanDescriptor = systable_beginscan(pgMTS,
                                                    DistPlacementPlacementidIndexId(),
                                                    indexOK,
                                                    NULL, 1, scanKey);

    HeapTuple heapTuple = systable_getnext(scanDescriptor);
    heap_deform_tuple(heapTuple, RelationGetDescr(pgMTS), datumArray,
                      isNullArray);
    catalog.table_oid = DatumGetInt32(datumArray[Anum_MTS_oid]);
    catalog.numTiles = DatumGetInt32(datumArray[Anum_MTS_numTiles]);
    catalog.tiling_method = DatumToString(PointerGetDatum(datumArray[Anum_MTS_method]), TEXTOID);
    catalog.tiling_type = DatumToString(PointerGetDatum(datumArray[Anum_MTS_type]), TEXTOID);
    /* TODO: Store it as enum*/
    catalog.granularity = (strcasecmp(DatumToString(PointerGetDatum(datumArray[Anum_MTS_granularity]), TEXTOID), "shape-based") == 0) ?
            SHAPE_BASED : POINT_BASED;
    catalog.disjointTiles = DatumGetBool(datumArray[Anum_MTS_disjointTiles]);
    catalog.isMobilityDB = DatumGetBool(datumArray[Anum_MTS_isMobilityDB]);
    catalog.distCol = DatumToString(PointerGetDatum(datumArray[Anum_MTS_distCol]), TEXTOID);
    catalog.distColType = DatumToString(PointerGetDatum(datumArray[Anum_MTS_distColType]), TEXTOID);
    /* tilekey is a varchar column: DatumGetCString would misread its varlena
     * length header as leading string bytes (this previously corrupted
     * every generated tile-key join predicate with stray control bytes). */
    catalog.tileKey = DatumToString(PointerGetDatum(datumArray[Anum_MTS_tileKey]), TEXTOID);
    catalog.segmentation = DatumGetBool(datumArray[Anum_MTS_segmentation]);
    catalog.srid = DatumGetInt32(datumArray[Anum_MTS_srid]);
    /* groupcol is NULL for rows written before this column existed (or for
     * a source table with no usable primary key -- see getGroupCol) --
     * leave catalog.groupCol as NULL rather than misreading the varlena
     * header as string data (the same hazard tileKey's comment above
     * warns about). */
    catalog.groupCol = isNullArray[Anum_MTS_groupCol] ? NULL :
        DatumToString(PointerGetDatum(datumArray[Anum_MTS_groupCol]), TEXTOID);
    systable_endscan(scanDescriptor);
    table_close(pgMTS, NoLock);
    return catalog;
}

/* return oid of the MTS */
extern Oid
MTSRelationId()
{
    return RelationId(Var_Dist_Tables);
}

/* return oid of the worker nodes */
extern Oid
DistNodeId()
{
    return RelationId("pg_dist_node");
}

/* return oid of the MTS tiles */
extern Oid
MTSTilesRelationId()
{
    return RelationId(Var_Table_Tiles);
}


/* return oid of the distributed functions */
extern Oid
DisFuncRelationId()
{
    return RelationId(Tbl_Dist_Functions);
}

/*
 * AddCatalogFilterInfo records into catalogFilter which of tbl's tiles a
 * predicate node of predType could match. A NULL node (no analysable
 * predicate) conservatively assumes every tile is a candidate. Narrowing
 * the candidate count below numTiles (e.g. via a real bounding-box lookup)
 * is left as future work — see the Tile Scan Rebalancer TODO below.
 */
extern void
AddCatalogFilterInfo(STMultirelationCatalog tbl, CatalogFilter *catalogFilter, Node *node,
                     PredicateType predType, bool IsConst)
{
    if (node == NULL)
    {
        catalogFilter->candidates = tbl.numTiles;
        catalogFilter->tileExpand = false;
    }
    else
    {
        /* To be added after testing the other strategies: Tile Scan Rebalancer Job */
        if (predType == DISTANCE)
            catalogFilter->tileExpand = true;
        else
            catalogFilter->tileExpand = false;
        catalogFilter->candidates = tbl.numTiles;
        catalogFilter->predicate = (Datum) predType;

        /* dmdb.use_query_designator (off by default): callers only ever pass
         * RANGE+IsConst for a node that's already been checked IsA(node,
         * Const) (see AnalyseCatalog, query_semantics.c) -- ask the tiles
         * catalog for a real candidate count via the same lookup
         * QueryDesignator itself uses to actually restrict the pushed-down
         * query (multi_phase_executor.c), instead of leaving the
         * conservative tbl.numTiles default set just above. Gated behind
         * the identical GUC so this EXPLAIN-facing number stays truthful to
         * what real execution does: with the GUC off, every tile really is
         * touched (today's existing, actually-correct-in-that-case
         * numTiles default) -- showing a narrowed count here without also
         * narrowing execution would be misleading in the other direction. */
        if (predType == RANGE && IsConst)
        {
            const char *flag = GetConfigOption("dmdb.use_query_designator", true, false);
            if (flag != NULL && strcmp(flag, "on") == 0)
            {
                char *tileKeyColumn = NULL;
                int totalTiles = 0;
                bool found = false;
                List *tileKeys = QueryDesignatorCandidateTiles(tbl.table_oid, (Const *) node,
                                                                &tileKeyColumn, &totalTiles, &found);
                /* Same "real narrowing" test QueryDesignator applies before it
                 * rewrites anything (1..totalTiles-1 candidates): an empty or
                 * full candidate list leaves execution untouched on every
                 * tile, so the displayed count keeps the tbl.numTiles default
                 * too, rather than reporting 0 tasks for a box that overlaps
                 * no tile. */
                int candidateCount = list_length(tileKeys);
                if (found && candidateCount > 0 && candidateCount < totalTiles)
                    catalogFilter->candidates = candidateCount;
            }
        }
    }
}

/*
 * QueryDesignatorCandidateTiles asks pg_dist_spatiotemporal_tiles which of
 * relationId's tiles literal (an stbox Const -- the constant side of a
 * predicate like "t.trip && stbox(...)") could actually overlap, by running
 * each tile's own stored mobdb_bbox through the identical && operator the
 * tiles were built with in the first place (see BinarySearch in
 * search_in_dimensions.sql) rather than reimplementing overlap math here --
 * that keeps this in lockstep with however tile boundaries are actually
 * defined, whatever that turns out to be.
 *
 * Two SPI queries against the same connection: the first resolves
 * relationId's own pg_dist_spatiotemporal_tables row (its tile-key column
 * name and total tile count -- also doubling as the "is this even a
 * registered spatiotemporal table" check, since GetTilingSchemeInfo has no
 * not-found guard of its own and would crash on a plain heap_deform_tuple(
 * NULL, ...) here); only if that succeeds does the second query touch
 * pg_dist_spatiotemporal_tiles at all. tileKeyColumn is copied out of
 * SPI-owned memory into the caller's context before that second query runs
 * -- otherwise the second SPI_execute() call is free to reuse/overwrite the
 * first one's result memory, the same hazard GetSpatiotemporalCol's own
 * comment (catalog/table_ops.c) documents for this same
 * two-query-one-connection shape.
 *
 * Returns a palloc'd (caller-context) List of tile_key ints. *found is set
 * to true only once a real answer was obtained (a genuinely empty list is a
 * legitimate answer -- a predicate entirely outside the table's extent);
 * left false means "couldn't determine anything here" (not an stbox
 * constant, or relationId isn't a registered spatiotemporal table at all)
 * -- callers should only act on the returned list when *found is true.
 */
extern List *
QueryDesignatorCandidateTiles(Oid relationId, Const *literal, char **tileKeyColumn,
                              int *totalTiles, bool *found)
{
    List *tileKeys = NIL;
    MemoryContext callerContext = CurrentMemoryContext;
    *found = false;
    *tileKeyColumn = NULL;
    *totalTiles = 0;

    if (literal == NULL || literal->constisnull)
        return NIL;

    /* format_type_be over resolving "stbox"'s Oid through the parser -- a
     * plain name comparison avoids depending on parser internals from this
     * nested planner_hook/query-analysis position. */
    if (strcmp(format_type_be(literal->consttype), "stbox") != 0)
        return NIL;

    char *literalText = DatumToString(literal->constvalue, literal->consttype);

    int spi_result = SPI_connect();
    if (spi_result != SPI_OK_CONNECT)
        elog(ERROR, "Could not connect to database using SPI");

    StringInfo tableQuery = makeStringInfo();
    appendStringInfo(tableQuery, "SELECT id, tilekey, numtiles FROM %s WHERE tbloid = %u",
                     Var_Dist_Tables, relationId);
    spi_result = SPI_execute(tableQuery->data, true, 1);

    int32 tableId = -1;
    int32 numTilesVal = 0;
    char *tileKeyColumnCopy = NULL;

    if (spi_result == SPI_OK_SELECT && SPI_processed > 0)
    {
        bool isnull;
        tableId = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
        char *tileKeyText = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
        numTilesVal = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3, &isnull));

        if (tileKeyText != NULL)
        {
            MemoryContext spiContext = MemoryContextSwitchTo(callerContext);
            tileKeyColumnCopy = pstrdup(tileKeyText);
            MemoryContextSwitchTo(spiContext);
        }
    }

    if (tileKeyColumnCopy != NULL)
    {
        StringInfo tilesQuery = makeStringInfo();
        appendStringInfo(tilesQuery,
            "SELECT %s FROM %s WHERE table_id = %d AND %s && %s::stbox",
            Var_Catalog_Tile_Key, Var_Table_Tiles, tableId,
            Var_MobilityDB_BBOX, quote_literal_cstr(literalText));
        spi_result = SPI_execute(tilesQuery->data, true, 0);

        if (spi_result == SPI_OK_SELECT)
        {
            uint64 i;
            MemoryContext spiContext = MemoryContextSwitchTo(callerContext);
            for (i = 0; i < SPI_processed; i++)
            {
                bool tkIsNull;
                Datum tkDatum = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &tkIsNull);
                if (!tkIsNull)
                    tileKeys = lappend_int(tileKeys, DatumGetInt32(tkDatum));
            }
            MemoryContextSwitchTo(spiContext);
            *tileKeyColumn = tileKeyColumnCopy;
            *totalTiles = numTilesVal;
            *found = true;
        }
    }

    spi_result = SPI_finish();
    if (spi_result != SPI_OK_FINISH)
        elog(ERROR, "Could not disconnect from database using SPI");

    return tileKeys;
}