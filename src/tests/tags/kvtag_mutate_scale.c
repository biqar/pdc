/*
* Copyright Notice for
* Proactive Data Containers (PDC) Software Library and Utilities
* -----------------------------------------------------------------------------

*** Copyright Notice ***

* Proactive Data Containers (PDC) Copyright (c) 2017, The Regents of the
* University of California, through Lawrence Berkeley National Laboratory,
* UChicago Argonne, LLC, operator of Argonne National Laboratory, and The HDF
* Group (subject to receipt of any required approvals from the U.S. Dept. of
* Energy).  All rights reserved.

* If you have questions about your rights to use or distribute this software,
* please contact Berkeley Lab's Innovation & Partnerships Office at  IPO@lbl.gov.

* NOTICE.  This Software was developed under funding from the U.S. Department of
* Energy and the U.S. Government consequently retains certain rights. As such, the
* U.S. Government has been granted for itself and others acting on its behalf a
* paid-up, nonexclusive, irrevocable, worldwide license in the Software to
* reproduce, distribute copies to the public, prepare derivative works, and
* perform publicly and display publicly, and to permit other to do so.
*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "pdc.h"
#include "pdc_client_connect.h"

/*
 * After a restart: delete the last n_delete of n_obj_orig objects,
 * then create n_add new objects named obj[n_obj_orig .. n_obj_orig+n_add)
 * with optional tags.
 *
 * Usage:
 *   kvtag_mutate_scale n_obj_orig n_tag_orig n_delete n_add n_tag_add
 *
 * Tag convention matches kvtag_add_scale: "Group" = global object index (int).
 * New objects with tags use indices [n_obj_orig, n_obj_orig + n_tag_add).
 */

int
assign_work_to_rank(int rank, int size, int nwork, int *my_count, int *my_start)
{
    if (rank > size || my_count == NULL || my_start == NULL) {
        LOG_INFO("assign_work_to_rank(): Error with input\n");
        return -1;
    }
    if (nwork < size) {
        if (rank < nwork)
            *my_count = 1;
        else
            *my_count = 0;
        (*my_start) = rank * (*my_count);
    }
    else {
        (*my_count) = nwork / size;
        (*my_start) = rank * (*my_count);
        if (rank >= size - nwork % size) {
            (*my_count)++;
            (*my_start) += (rank - (size - nwork % size));
        }
    }
    return 1;
}

void
print_usage(char *name)
{
    LOG_JUST_PRINT("%s n_obj_orig n_tag_orig n_delete n_add n_tag_add\n", name);
}

int
main(int argc, char *argv[])
{
    pdcid_t     pdc, cont, obj_prop;
    int         n_obj_orig, n_tag_orig, n_delete, n_add, n_tag_add;
    int         del_start, my_del, my_del_s, my_add, my_add_s;
    int         proc_num, my_rank, i, v, gidx;
    char        obj_name[128];
    pdcid_t     obj_id;
    pdc_kvtag_t kvtag;
    int         ret_value  = SUCCEED;
    double      stime      = 0.0;
    double      total_time = 0.0;

#ifdef ENABLE_MPI
    MPI_Init(&argc, &argv);
    MPI_Comm_size(MPI_COMM_WORLD, &proc_num);
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
#else
    proc_num = 1;
    my_rank  = 0;
#endif

    if (argc < 6) {
        if (my_rank == 0)
            print_usage(argv[0]);
        PGOTO_DONE(FAIL);
    }

    n_obj_orig = atoi(argv[1]);
    n_tag_orig = atoi(argv[2]);
    n_delete   = atoi(argv[3]);
    n_add      = atoi(argv[4]);
    n_tag_add  = atoi(argv[5]);

    if (n_obj_orig <= 0 || n_delete < 0 || n_add < 0 || n_tag_orig < 0 || n_tag_add < 0) {
        if (my_rank == 0)
            LOG_ERROR("Invalid arguments\n");
        PGOTO_DONE(FAIL);
    }
    if (n_delete > n_obj_orig) {
        if (my_rank == 0)
            LOG_ERROR("n_delete larger than n_obj_orig\n");
        PGOTO_DONE(FAIL);
    }
    if (n_tag_orig > n_obj_orig) {
        if (my_rank == 0)
            LOG_ERROR("n_tag_orig larger than n_obj_orig\n");
        PGOTO_DONE(FAIL);
    }
    if (n_tag_add > n_add) {
        if (my_rank == 0)
            LOG_ERROR("n_tag_add larger than n_add\n");
        PGOTO_DONE(FAIL);
    }
    /* Keep original tagged prefix intact so verify can still check those tags. */
    if (n_delete > 0 && (n_obj_orig - n_delete) < n_tag_orig) {
        if (my_rank == 0)
            LOG_ERROR("n_delete would remove originally tagged objects; "
                      "require (n_obj_orig - n_delete) >= n_tag_orig\n");
        PGOTO_DONE(FAIL);
    }

    del_start = n_obj_orig - n_delete;
    assign_work_to_rank(my_rank, proc_num, n_delete, &my_del, &my_del_s);
    assign_work_to_rank(my_rank, proc_num, n_add, &my_add, &my_add_s);

    if (my_rank == 0)
        LOG_INFO("Mutate: delete %d objs starting at %d; add %d objs starting at %d "
                 "(%d new tags)\n",
                 n_delete, del_start, n_add, n_obj_orig, n_tag_add);

    pdc  = PDCinit("pdc");
    cont = PDCcont_open("c1", pdc);
    if (cont <= 0)
        PGOTO_ERROR(FAIL, "Failed to open container c1");

    obj_prop = PDCprop_create(PDC_OBJ_CREATE, pdc);
    if (obj_prop <= 0)
        PGOTO_ERROR(FAIL, "Failed to create object property");

#ifdef ENABLE_MPI
    MPI_Barrier(MPI_COMM_WORLD);
    stime = MPI_Wtime();
#endif

    for (i = 0; i < my_del; i++) {
        gidx = del_start + my_del_s + i;
        sprintf(obj_name, "obj%d", gidx);
        obj_id = PDCobj_open(obj_name, pdc);
        if (obj_id <= 0)
            PGOTO_ERROR(FAIL, "Failed to open object %s for delete", obj_name);
        if (PDCobj_del(obj_id) < 0)
            PGOTO_ERROR(FAIL, "Failed to delete object %s", obj_name);
        if (PDCobj_close(obj_id) < 0)
            PGOTO_ERROR(FAIL, "Failed to close object %s after delete", obj_name);
    }

#ifdef ENABLE_MPI
    MPI_Barrier(MPI_COMM_WORLD);
    total_time = MPI_Wtime() - stime;
#endif
    if (my_rank == 0)
        LOG_INFO("Deleted %d objects in %.2f s\n", n_delete, total_time);

#ifdef ENABLE_MPI
    MPI_Barrier(MPI_COMM_WORLD);
    stime = MPI_Wtime();
#endif

    kvtag.name  = "Group";
    kvtag.value = (void *)&v;
    kvtag.type  = PDC_INT;
    kvtag.size  = sizeof(int);

    for (i = 0; i < my_add; i++) {
        gidx = n_obj_orig + my_add_s + i;
        sprintf(obj_name, "obj%d", gidx);
        obj_id = PDCobj_create(cont, obj_name, obj_prop);
        if (obj_id <= 0)
            PGOTO_ERROR(FAIL, "Failed to create object %s", obj_name);

        if (my_add_s + i < n_tag_add) {
            v = gidx;
            if (PDCobj_put_tag(obj_id, kvtag.name, kvtag.value, kvtag.type, kvtag.size) < 0)
                PGOTO_ERROR(FAIL, "Failed to tag object %s", obj_name);
        }
        if (PDCobj_close(obj_id) < 0)
            PGOTO_ERROR(FAIL, "Failed to close new object %s", obj_name);
    }

#ifdef ENABLE_MPI
    MPI_Barrier(MPI_COMM_WORLD);
    total_time = MPI_Wtime() - stime;
#endif
    if (my_rank == 0)
        LOG_INFO("Created %d objects (%d tagged) in %.2f s\n", n_add, n_tag_add, total_time);

    if (my_rank == 0)
        LOG_INFO("Done mutate\n");

done:
#ifdef ENABLE_MPI
    MPI_Finalize();
#endif
    return ret_value;
}
