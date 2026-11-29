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

#ifndef SPATIOTEMPORAL_PROCESSING_H
#define SPATIOTEMPORAL_PROCESSING_H
#include "postgres.h"

/* Casts a Datum holding a pointer to MobilityDB's spatiotemporal bounding box (STBOX). */
#define ST_BOX_PTR(c)  ( (STBOX *) DatumGetPointer(c) )
#define DATUM_GET_STBOX(c)  ( ST_BOX_PTR(c) )
#endif /* SPATIOTEMPORAL_PROCESSING_H */
