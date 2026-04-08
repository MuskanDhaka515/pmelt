use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use arrow::array::{ArrayRef, Float64Array, Int32Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use pmelt::config::Config;
use pmelt::transform::Melter;
use std::sync::Arc;

fn make_wide_batch(num_rows: usize, num_features: usize) -> RecordBatch {
    let mut fields = vec![
        Field::new("id", DataType::Utf8, false),
    ];
    for i in 0..num_features {
        fields.push(Field::new(format!("feature_{}", i), DataType::Float64, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let ids: ArrayRef = Arc::new(StringArray::from(
        (0..num_rows).map(|i| format!("D{:04}", i)).collect::<Vec<_>>(),
    ));

    let mut columns: Vec<ArrayRef> = vec![ids];
    for _ in 0..num_features {
        let vals: Vec<f64> = (0..num_rows).map(|i| i as f64 * 0.5).collect();
        columns.push(Arc::new(Float64Array::from(vals)));
    }

    RecordBatch::try_new(schema, columns).unwrap()
}

fn make_config(num_features: usize) -> Config {
    Config {
        input: "/tmp/bench.parquet".into(),
        output: "/tmp/bench_out.csv".into(),
        id_columns: vec!["id".to_string()],
        feature_columns: vec![],
        var_name: "feature_name".to_string(),
        value_name: "value".to_string(),
        threads: 1,
        skip_nulls: false,
        output_format: "csv".to_string(),
    }
}

fn bench_melt_batch(c: &mut Criterion) {
    let mut group = c.benchmark_group("melt_batch");

    for num_rows in [100, 1_000, 10_000] {
        for num_features in [10, 50, 100] {
            let batch = make_wide_batch(num_rows, num_features);
            let config = make_config(num_features);
            let melter = Melter::new(config);
            let schema = batch.schema();
            let (id_idx, feat_idx) = melter.resolve_columns(&schema).unwrap();
            let out_schema = melter.build_output_schema(&schema, &id_idx);

            group.throughput(Throughput::Elements(num_rows as u64));
            group.bench_with_input(
                BenchmarkId::new(
                    format!("{}_features", num_features),
                    format!("{}_rows", num_rows),
                ),
                &(&batch, &id_idx, &feat_idx, &out_schema),
                |b, (batch, id_idx, feat_idx, out_schema)| {
                    b.iter(|| {
                        melter
                            .melt_batch(
                                black_box(batch),
                                black_box(id_idx),
                                black_box(feat_idx),
                                black_box(out_schema),
                            )
                            .unwrap()
                    })
                },
            );
        }
    }

    group.finish();
}

criterion_group!(benches, bench_melt_batch);
criterion_main!(benches);
