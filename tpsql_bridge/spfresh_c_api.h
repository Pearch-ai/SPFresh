#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct tpsql_spfresh_index tpsql_spfresh_index;

typedef struct tpsql_spfresh_hit {
    uint32_t vector_id;
    float distance;
    float reference_distance;
} tpsql_spfresh_hit;

typedef enum tpsql_spfresh_status {
    TPSQL_SPFRESH_OK = 0,
    TPSQL_SPFRESH_INVALID_ARGUMENT = 1,
    TPSQL_SPFRESH_BUILD_FAILED = 2,
    TPSQL_SPFRESH_SEARCH_FAILED = 3,
    TPSQL_SPFRESH_EXCEPTION = 4
} tpsql_spfresh_status;

typedef enum tpsql_spfresh_value_type {
    TPSQL_SPFRESH_FLOAT32 = 0,
    TPSQL_SPFRESH_INT8 = 1
} tpsql_spfresh_value_type;

typedef enum tpsql_spfresh_distance {
    TPSQL_SPFRESH_L2 = 0,
    TPSQL_SPFRESH_DOT_PRODUCT = 1
} tpsql_spfresh_distance;

tpsql_spfresh_index* tpsql_spfresh_create(
    uint32_t dimension,
    tpsql_spfresh_value_type value_type,
    tpsql_spfresh_distance distance,
    const char* index_dir,
    uint32_t build_threads,
    uint32_t ssd_batches,
    uint32_t head_vector_count,
    uint32_t search_internal_result_num,
    int load_all_vectors);
void tpsql_spfresh_destroy(tpsql_spfresh_index* index);

tpsql_spfresh_status tpsql_spfresh_build(
    tpsql_spfresh_index* index,
    const void* vectors,
    uint32_t vector_count);

tpsql_spfresh_status tpsql_spfresh_rebuild_ssd(
    tpsql_spfresh_index* index,
    const void* vectors,
    uint32_t vector_count);

tpsql_spfresh_status tpsql_spfresh_build_from_files(
    tpsql_spfresh_index* index,
    const char* vector_paths,
    uint32_t vector_count);

tpsql_spfresh_status tpsql_spfresh_rebuild_ssd_from_files(
    tpsql_spfresh_index* index,
    const char* vector_paths,
    uint32_t vector_count);

/* Build a live (RocksDB-backed) index in index_dir directly from the vectors, without a
 * static SSD index. Checkpoint it with tpsql_spfresh_checkpoint_mutable[_config]. */
tpsql_spfresh_status tpsql_spfresh_build_mutable(
    tpsql_spfresh_index* index,
    const void* vectors,
    uint32_t vector_count,
    uint64_t memory_bytes);

tpsql_spfresh_status tpsql_spfresh_build_mutable_from_files(
    tpsql_spfresh_index* index,
    const char* vector_paths,
    uint32_t vector_count,
    uint64_t memory_bytes);

tpsql_spfresh_status tpsql_spfresh_load_existing(tpsql_spfresh_index* index);

tpsql_spfresh_status tpsql_spfresh_ensure_posting_mask_sidecar(tpsql_spfresh_index* index);

tpsql_spfresh_status tpsql_spfresh_search(
    tpsql_spfresh_index* index,
    const void* query,
    const void* reference_query,
    uint32_t top_k,
    const uint64_t* filter_bits,
    size_t filter_word_count,
    tpsql_spfresh_hit* hits,
    uint32_t* in_out_hit_count);

tpsql_spfresh_status tpsql_spfresh_enable_mutable(tpsql_spfresh_index* index, const char* directory, uint32_t vector_count, uint64_t memory_bytes);
tpsql_spfresh_status tpsql_spfresh_append_mutable(tpsql_spfresh_index* index, const void* vector, uint32_t vector_id);
tpsql_spfresh_status tpsql_spfresh_reserve_mutable_batch(tpsql_spfresh_index* index, uint32_t first_vector_id, uint32_t count);
tpsql_spfresh_status tpsql_spfresh_prepare_mutable_batch(tpsql_spfresh_index* index, const void* vectors, uint32_t first_vector_id, uint32_t count, uint32_t replicas);
tpsql_spfresh_status tpsql_spfresh_commit_mutable_batch(tpsql_spfresh_index* index);
tpsql_spfresh_status tpsql_spfresh_mutable_head_count(tpsql_spfresh_index* index, uint32_t* heads);
tpsql_spfresh_status tpsql_spfresh_maintain_mutable(tpsql_spfresh_index* index, int* did_work);
tpsql_spfresh_status tpsql_spfresh_checkpoint_mutable_config(tpsql_spfresh_index* index, const char* directory);
tpsql_spfresh_status tpsql_spfresh_checkpoint_mutable(tpsql_spfresh_index* index, const char* directory);
tpsql_spfresh_status tpsql_spfresh_delete_mutable(tpsql_spfresh_index* index, uint32_t vector_id);

const char* tpsql_spfresh_last_error(const tpsql_spfresh_index* index);

#ifdef __cplusplus
}
#endif
