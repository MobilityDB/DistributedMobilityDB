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

#include "postgres.h"
#include "planner/predicate_management.h"
#include "optimizer/planner.h"
#include "liblwgeom.h"
#include "general/spatiotemporal_processing.h"
#include <utils/timestamp.h>
#include <utils/builtins.h>
#include <catalog/pg_type_d.h>
#include <optimizer/optimizer.h>


static float GetDistanceVal(Node *node);

/*
 * GetPredicateOidAndArgs normalizes an OpExpr or FuncExpr WHERE-clause node
 * into a (callable oid, args) pair. MobilityDB/PostGIS predicates such as
 * eDwithin(...)/ST_Intersects(...) parse as FuncExpr, not OpExpr -- treating
 * every predicate as an OpExpr (as earlier revisions of this function did)
 * silently misidentified them (and risked undefined behavior reading
 * OpExpr-shaped fields out of a FuncExpr node).
 */
extern bool
GetPredicateOidAndArgs(Node *clause, Oid *oid, List **args)
{
    if (IsA(clause, OpExpr))
    {
        OpExpr *opExpr = (OpExpr *) clause;
        *oid = opExpr->opno;
        *args = opExpr->args;
        return true;
    }
    else if (IsA(clause, FuncExpr))
    {
        FuncExpr *funcExpr = (FuncExpr *) clause;
        *oid = funcExpr->funcid;
        *args = funcExpr->args;
        return true;
    }
    return false;
}

/*
 * analyseDistancePredicate analyses the distance predicate.
 */
extern DistancePredicate *analyseDistancePredicate(Node *clause)
{
    DistancePredicate *distancePredicate = (DistancePredicate *)palloc0(sizeof(DistancePredicate));

    distancePredicate->distance = GetDistanceVal(clause);
    return distancePredicate;
}

/*
 * IsIntersectionOperation returns whether the given operation is an
 * intersection operation or not.
 *
 * It does so by searching pg_spatiotemporal_join_operations.
 */
bool
IsIntersectionOperation(Oid operationId)
{
    HeapTuple heapTuple = PgSpatiotemporalJoinOperationTupleViaCatalog(operationId, false);

    bool heapTupleIsValid = HeapTupleIsValid(heapTuple);

    if (heapTupleIsValid)
    {
        heap_freetuple(heapTuple);
    }
    return heapTupleIsValid;
}

/*
 * NumericConstValue reads node as a number when it is a non-null constant of
 * a numeric type, converting it properly from its own type. Any other
 * constant (e.g. a geometry, an stbox) is not a distance threshold and is
 * rejected rather than reinterpreted as a float.
 */
static bool
NumericConstValue(Node *node, float8 *value)
{
    if (!IsA(node, Const) || ((Const *) node)->constisnull)
        return false;
    Const *c = (Const *) node;
    switch (c->consttype)
    {
        case FLOAT8OID: *value = DatumGetFloat8(c->constvalue); return true;
        case FLOAT4OID: *value = (float8) DatumGetFloat4(c->constvalue); return true;
        case INT2OID:   *value = (float8) DatumGetInt16(c->constvalue); return true;
        case INT4OID:   *value = (float8) DatumGetInt32(c->constvalue); return true;
        case INT8OID:   *value = (float8) DatumGetInt64(c->constvalue); return true;
        case NUMERICOID:
            *value = DatumGetFloat8(DirectFunctionCall1(numeric_float8, c->constvalue));
            return true;
        default:
            return false;
    }
}

static float
GetDistanceVal(Node *node)
{
    Oid oid;
    List *args;
    ListCell *arg;
    float8 value;

    if (!GetPredicateOidAndArgs(node, &oid, &args))
        return 0;
    foreach(arg, args)
    {
        if (NumericConstValue((Node *) lfirst(arg), &value))
            return (float) value;
    }
    return 0;
}

/*
 * IsDistanceValueToConstant reports whether clause has no numeric threshold
 * argument and at least one argument that references no column -- see the
 * header comment.
 */
extern bool
IsDistanceValueToConstant(Node *clause)
{
    Oid oid;
    List *args;
    ListCell *arg;
    float8 value;
    bool hasConstantOperand = false;

    if (!GetPredicateOidAndArgs(clause, &oid, &args))
        return false;
    foreach(arg, args)
    {
        Node *node = (Node *) lfirst(arg);
        if (NumericConstValue(node, &value))
            return false;
        if (!contain_var_clause(node))
            hasConstantOperand = true;
    }
    return hasConstantOperand;
}

/*
 * IsDistanceOperation returns whether the given operation is a
 * distance operation or not.
 *
 * It does so by searching pg_spatiotemporal_join_operations.
 */
extern bool
IsDistanceOperation(Oid operationId)
{
    HeapTuple heapTuple = PgSpatiotemporalJoinOperationTupleViaCatalog(operationId, true);

    bool heapTupleIsValid = HeapTupleIsValid(heapTuple);

    if (heapTupleIsValid)
    {
        heap_freetuple(heapTuple);
    }
    return heapTupleIsValid;
}

/* get_query_range extracts the constant bounding-box argument from clause, if any, as its search range. */
extern Datum
get_query_range(STMultirelations *tbls, Node *clause)
{
    Oid oid;
    List *args;
    ListCell *arg;

    if (!GetPredicateOidAndArgs(clause, &oid, &args))
        return 0;
    foreach(arg, args)
    {
        Node *dist_node = (Node *) lfirst(arg);
        if (IsA(dist_node, Const))
        {
            /* TODO: replace the GBOX with STBOX when I fix the conflicts caused by meos.h */
            GBOX * gbox = S_BOX_PTR(((Const *)dist_node)->constvalue);
            return BOX_GET_DATUM(gbox);
        }
    }
    return 0;
}

/*
 * CheckTileRebalancerActivation would decide whether box spans enough of
 * tbls' tiles to be worth rebalancing before the scan.
 * Currently disabled (always returns false) to work around a Citus issue;
 * see TileScanRebalanceStrategyPlan() in planner_strategies.c.
 */
extern bool
CheckTileRebalancerActivation(STMultirelations *tbls, Node *clause, Datum box)
{
    /* Currently I removed the rebalacer to fix the citus issue */
    return false;
}