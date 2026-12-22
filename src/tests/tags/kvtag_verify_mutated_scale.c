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
 * Verify state after kvtag_mutate_scale:
 *   kept:    obj[0 .. n_obj_orig-n_delete) must open; tags on [0 .. n_tag_orig)
 *   deleted: obj[n_obj_orig-n_delete .. n_obj_orig) must fail to open
 *   added:   obj[n_obj_orig .. n_obj_orig+n_add) must open; tags on first n_tag_add
 *
 * Usage:
 *   kvtag_verify_mutated_scale n_obj_orig n_tag_orig n_delete n_add n_tag_add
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
    pdcid_t        pdc, cont, obj_id;
    int            n_obj_orig, n_tag_orig, n_delete, n_add, n_tag_add;
    int            n_kept, del_start;
    int            my_kept, my_kept_s, my_del, my_del_s, my_add, my_add_s;
    int            proc_num, my_rank, i, gidx, expected;
    char           obj_name[128];
    pdc_kvtag_t    kvtag;
    void *         value;
    pdc_var_type_t value_type;
    size_t         value_size;
    int            ret_value = SUCCEED;
    double         stime = 0.0, total_time = 0.0;
    int            verified_success = 0, verified_fail = 0;
    int            all_verified_success = 0, all_verified_fail = 0;
    int            open_ok = 0, open_fail = 0, del_ok = 0, del_fail = 0;
    int            all_open_ok = 0, all_open_fail = 0, all_del_ok = 0, all_del_fail = 0;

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
    if (n_delete > n_obj_orig || n_tag_orig > n_obj_orig || n_tag_add > n_add) {
        if (my_rank == 0)
            LOG_ERROR("Argument range error\n");
        PGOTO_DONE(FAIL);
    }
    if (n_delete > 0 && (n_obj_orig - n_delete) < n_tag_orig) {
        if (my_rank == 0)
            LOG_ERROR("n_delete would remove originally tagged objects\n");
        PGOTO_DONE(FAIL);
    }

    n_kept    = n_obj_orig - n_delete;
    del_start = n_kept;

    assign_work_to_rank(my_rank, proc_num, n_kept, &my_kept, &my_kept_s);
    assign_work_to_rank(my_rank, proc_num, n_delete, &my_del, &my_del_s);
    assign_work_to_rank(my_rank, proc_num, n_add, &my_add, &my_add_s);

    if (my_rank == 0)
        LOG_INFO("Verify mutated: kept=%d deleted=%d added=%d (tags kept=%d new=%d)\n", n_kept, n_delete,
                 n_add, n_tag_orig, n_tag_add);

    pdc = PDCinit("pdc");
    cont = PDCcont_open("c1", pdc);
    if (cont <= 0)
        PGOTO_ERROR(FAIL, "Failed to open container c1");

    kvtag.name = "Group";

#ifdef ENABLE_MPI
    MPI_Barrier(MPI_COMM_WORLD);
    stime = MPI_Wtime();
#endif

    /* Kept objects must open; verify tags on the original tagged prefix. */
    for (i = 0; i < my_kept; i++) {
        gidx = my_kept_s + i;
        sprintf(obj_name, "obj%d", gidx);
        obj_id = PDCobj_open(obj_name, pdc);
        if (obj_id <= 0) {
            open_fail++;
            if (open_fail <= 10)
                LOG_ERROR("Expected kept object %s to open\n", obj_name);
            continue;
        }
        open_ok++;

        if (gidx < n_tag_orig) {
            value = NULL;
            if (PDCobj_get_tag(obj_id, kvtag.name, (void *)&value, (void *)&value_type,
                               (void *)&value_size) < 0) {
                verified_fail++;
                if (verified_fail <= 10)
                    LOG_ERROR("Failed to get tag from kept %s\n", obj_name);
            }
            else {
                expected = gidx;
                if (value && *(int *)value == expected)
                    verified_success++;
                else {
                    verified_fail++;
                    if (verified_fail <= 10)
                        LOG_ERROR("Tag mismatch for %s: expected %d, got %d\n", obj_name, expected,
                                  value ? *(int *)value : -1);
                }
                if (value)
                    free(value);
            }
        }

        if (PDCobj_close(obj_id) < 0)
            PGOTO_ERROR(FAIL, "Failed to close kept object %s", obj_name);
    }

    /* Deleted objects must fail to open. */
    for (i = 0; i < my_del; i++) {
        gidx = del_start + my_del_s + i;
        sprintf(obj_name, "obj%d", gidx);
        obj_id = PDCobj_open(obj_name, pdc);
        if (obj_id > 0) {
            del_fail++;
            if (del_fail <= 10)
                LOG_ERROR("Deleted object %s unexpectedly opened\n", obj_name);
            PDCobj_close(obj_id);
        }
        else {
            del_ok++;
        }
    }

    /* Added objects must open; verify tags on first n_tag_add of the new set. */
    for (i = 0; i < my_add; i++) {
        gidx = n_obj_orig + my_add_s + i;
        sprintf(obj_name, "obj%d", gidx);
        obj_id = PDCobj_open(obj_name, pdc);
        if (obj_id <= 0) {
            open_fail++;
            if (open_fail <= 10)
                LOG_ERROR("Expected added object %s to open\n", obj_name);
            continue;
        }
        open_ok++;

        if (my_add_s + i < n_tag_add) {
            value = NULL;
            if (PDCobj_get_tag(obj_id, kvtag.name, (void *)&value, (void *)&value_type,
                               (void *)&value_size) < 0) {
                verified_fail++;
                if (verified_fail <= 10)
                    LOG_ERROR("Failed to get tag from added %s\n", obj_name);
            }
            else {
                expected = gidx;
                if (value && *(int *)value == expected)
                    verified_success++;
                else {
                    verified_fail++;
                    if (verified_fail <= 10)
                        LOG_ERROR("Tag mismatch for %s: expected %d, got %d\n", obj_name, expected,
                                  value ? *(int *)value : -1);
                }
                if (value)
                    free(value);
            }
        }

        if (PDCobj_close(obj_id) < 0)
            PGOTO_ERROR(FAIL, "Failed to close added object %s", obj_name);
    }

#ifdef ENABLE_MPI
    MPI_Barrier(MPI_COMM_WORLD);
    total_time = MPI_Wtime() - stime;
    MPI_Reduce(&verified_success, &all_verified_success, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&verified_fail, &all_verified_fail, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&open_ok, &all_open_ok, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&open_fail, &all_open_fail, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&del_ok, &all_del_ok, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
    MPI_Reduce(&del_fail, &all_del_fail, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
#else
    all_verified_success = verified_success;
    all_verified_fail    = verified_fail;
    all_open_ok          = open_ok;
    all_open_fail        = open_fail;
    all_del_ok           = del_ok;
    all_del_fail         = del_fail;
#endif

    if (my_rank == 0) {
        LOG_INFO("==============================================================\n");
        LOG_INFO("Mutated Verification Summary (%.2f s):\n", total_time);
        LOG_INFO("  Kept+added opens OK:   %11d\n", all_open_ok);
        LOG_INFO("  Kept+added opens FAIL: %11d\n", all_open_fail);
        LOG_INFO("  Deleted absent OK:     %11d\n", all_del_ok);
        LOG_INFO("  Deleted still present: %11d\n", all_del_fail);
        LOG_INFO("  Tag verified OK:       %11d\n", all_verified_success);
        LOG_INFO("  Tag verified FAIL:     %11d\n", all_verified_fail);
        LOG_INFO("==============================================================\n");
        if (all_open_fail == 0 && all_del_fail == 0 && all_verified_fail == 0)
            LOG_INFO("SUCCESS: Mutated state verified!\n");
        else
            LOG_ERROR("WARNING: Mutated verification had failures!\n");
    }

    if (open_fail > 0 || del_fail > 0 || verified_fail > 0)
        ret_value = FAIL;

done:
#ifdef ENABLE_MPI
    MPI_Finalize();
#endif
    return ret_value;
}
