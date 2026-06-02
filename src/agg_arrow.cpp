/**
 * @file agg_arrow.cpp
 * @brief Row-store to Arrow conversion and columnar reference aggregation.
 */
#include <arrow/api.h>
#include <arrow/builder.h>

#include <cstring>
#include <memory>

#include "agg_arrow.h"
#include "agg_generator.h"
#include "agg_hash.h"

struct agg_arrow_table_t {
    std::shared_ptr<arrow::RecordBatch> batch;
    uint64_t num_groups;
};

static int
status_to_errno(const arrow::Status &st)
{
    if (st.ok())
        return 0;
    return -1;
}

int
agg_arrow_from_relation(const agg_relation_t *rel, agg_arrow_table_t **out)
{
    arrow::Int32Builder key_builder;
    arrow::Int64Builder amount_builder;
    arrow::Int64Builder quantity_builder;
    arrow::DoubleBuilder score_builder;
    arrow::Status st;
    std::shared_ptr<arrow::Array> key_array;
    std::shared_ptr<arrow::Array> amount_array;
    std::shared_ptr<arrow::Array> quantity_array;
    std::shared_ptr<arrow::Array> score_array;
    std::shared_ptr<arrow::Schema> schema;
    agg_arrow_table_t *table;
    int64_t n;
    uint64_t i;

    if (!rel || !rel->rows || !out || rel->num_tuples == 0)
        return -1;

    if (rel->num_tuples > (uint64_t)INT64_MAX)
        return -1;

    n = (int64_t)rel->num_tuples;

    st = key_builder.Reserve(n);
    if (status_to_errno(st) != 0)
        return -1;
    st = amount_builder.Reserve(n);
    if (status_to_errno(st) != 0)
        return -1;
    st = quantity_builder.Reserve(n);
    if (status_to_errno(st) != 0)
        return -1;
    st = score_builder.Reserve(n);
    if (status_to_errno(st) != 0)
        return -1;

    for (i = 0; i < rel->num_tuples; i++) {
        const agg_row_t *row = &rel->rows[i];
        st = key_builder.Append(row->group_key);
        if (status_to_errno(st) != 0)
            return -1;
        st = amount_builder.Append(row->amount);
        if (status_to_errno(st) != 0)
            return -1;
        st = quantity_builder.Append(row->quantity);
        if (status_to_errno(st) != 0)
            return -1;
        st = score_builder.Append(row->score);
        if (status_to_errno(st) != 0)
            return -1;
    }

    st = key_builder.Finish(&key_array);
    if (status_to_errno(st) != 0)
        return -1;
    st = amount_builder.Finish(&amount_array);
    if (status_to_errno(st) != 0)
        return -1;
    st = quantity_builder.Finish(&quantity_array);
    if (status_to_errno(st) != 0)
        return -1;
    st = score_builder.Finish(&score_array);
    if (status_to_errno(st) != 0)
        return -1;

    schema = arrow::schema({
        arrow::field("group_key", arrow::int32()),
        arrow::field("amount", arrow::int64()),
        arrow::field("quantity", arrow::int64()),
        arrow::field("score", arrow::float64()),
    });

    table = new agg_arrow_table_t();
    table->num_groups = rel->num_groups;
    table->batch = arrow::RecordBatch::Make(
        schema, n,
        {key_array, amount_array, quantity_array, score_array});

    if (!table->batch) {
        delete table;
        return -1;
    }

    *out = table;
    return 0;
}

void
agg_arrow_free(agg_arrow_table_t *table)
{
    delete table;
}

uint64_t
agg_arrow_num_rows(const agg_arrow_table_t *table)
{
    if (!table || !table->batch)
        return 0;
    return (uint64_t)table->batch->num_rows();
}

uint64_t
agg_arrow_num_groups(const agg_arrow_table_t *table)
{
    if (!table)
        return 0;
    return table->num_groups;
}

int
agg_arrow_reference_aggregate(const agg_arrow_table_t *table,
                              agg_group_result_t *results)
{
    std::shared_ptr<arrow::Int32Array> keys;
    std::shared_ptr<arrow::Int64Array> amounts;
    std::shared_ptr<arrow::Int64Array> quantities;
    std::shared_ptr<arrow::DoubleArray> scores;
    const int32_t *key_data;
    const int64_t *amount_data;
    const int64_t *quantity_data;
    const double *score_data;
    int64_t n;
    int64_t i;

    if (!table || !table->batch || !results)
        return -1;

    n = table->batch->num_rows();
    if (n < 0)
        return -1;

    keys = std::static_pointer_cast<arrow::Int32Array>(table->batch->column(0));
    amounts =
        std::static_pointer_cast<arrow::Int64Array>(table->batch->column(1));
    quantities =
        std::static_pointer_cast<arrow::Int64Array>(table->batch->column(2));
    scores =
        std::static_pointer_cast<arrow::DoubleArray>(table->batch->column(3));

    if (!keys || !amounts || !quantities || !scores)
        return -1;

    key_data = keys->raw_values();
    amount_data = amounts->raw_values();
    quantity_data = quantities->raw_values();
    score_data = scores->raw_values();

    if (!key_data || !amount_data || !quantity_data || !score_data)
        return -1;

    std::memset(results, 0,
                (size_t)table->num_groups * sizeof(agg_group_result_t));

    for (i = 0; i < n; i++) {
        int32_t key = key_data[i];
        uint64_t g;

        if (key < 1 || (uint64_t)key > table->num_groups)
            return -1;

        g = (uint64_t)key - 1;
        results[g].sum_amount += amount_data[i];
        results[g].sum_quantity += quantity_data[i];
        results[g].sum_score += score_data[i];
        results[g].count++;
    }

    for (uint64_t g = 0; g < table->num_groups; g++) {
        if (results[g].count > 0)
            results[g].avg_score =
                results[g].sum_score / (double)results[g].count;
        else
            results[g].avg_score = 0.0;
    }

    return 0;
}

int
agg_arrow_hash_aggregate(const agg_arrow_table_t *table,
                         agg_group_result_t *results)
{
    std::shared_ptr<arrow::Int32Array> keys;
    std::shared_ptr<arrow::Int64Array> amounts;
    std::shared_ptr<arrow::Int64Array> quantities;
    std::shared_ptr<arrow::DoubleArray> scores;
    const int32_t *key_data;
    const int64_t *amount_data;
    const int64_t *quantity_data;
    const double *score_data;
    int64_t n;

    if (!table || !table->batch || !results)
        return -1;

    n = table->batch->num_rows();
    if (n < 0)
        return -1;

    keys = std::static_pointer_cast<arrow::Int32Array>(table->batch->column(0));
    amounts =
        std::static_pointer_cast<arrow::Int64Array>(table->batch->column(1));
    quantities =
        std::static_pointer_cast<arrow::Int64Array>(table->batch->column(2));
    scores =
        std::static_pointer_cast<arrow::DoubleArray>(table->batch->column(3));

    if (!keys || !amounts || !quantities || !scores)
        return -1;

    key_data = keys->raw_values();
    amount_data = amounts->raw_values();
    quantity_data = quantities->raw_values();
    score_data = scores->raw_values();

    if (!key_data || !amount_data || !quantity_data || !score_data)
        return -1;

    return agg_hash_groupby_columns(key_data, amount_data, quantity_data,
                                    score_data, (uint64_t)n, table->num_groups,
                                    results);
}

int
agg_arrow_compute_checksum(const agg_arrow_table_t *table, uint64_t *out)
{
    agg_group_result_t *results;

    if (!table || !out)
        return -1;

    results = (agg_group_result_t *)std::calloc(
        (size_t)table->num_groups, sizeof(agg_group_result_t));
    if (!results)
        return -1;

    if (agg_arrow_reference_aggregate(table, results) != 0) {
        std::free(results);
        return -1;
    }

    if (agg_checksum_from_results(results, table->num_groups, out) != 0) {
        std::free(results);
        return -1;
    }

    std::free(results);
    return 0;
}
