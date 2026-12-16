use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_dir = PathBuf::from("proto");
    let proto_files = &[
        "opentelemetry/proto/collector/metrics/v1/metrics_service.proto",
        "opentelemetry/proto/metrics/v1/metrics.proto",
        "opentelemetry/proto/common/v1/common.proto",
        "opentelemetry/proto/resource/v1/resource.proto",
    ];

    tonic_build::configure()
        .build_server(true)
        .build_client(false)
        .compile_protos(proto_files, &[&proto_dir])?;

    Ok(())
}
