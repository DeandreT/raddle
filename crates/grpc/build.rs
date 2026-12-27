//! Generates standard Tonic services using a build-local, pinned protoc binary.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut prost = prost_build::Config::new();
    prost.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?);
    prost.file_descriptor_set_path(out.join("raddle_grpc_descriptor.bin"));
    tonic_prost_build::configure().compile_with_config(
        prost,
        &[
            "proto/raddle/v1/dispatch.proto",
            "proto/raddle/v1/peer.proto",
            "proto/examples/v1/telemetry.proto",
        ],
        &["proto"],
    )?;
    println!("cargo:rerun-if-changed=proto/raddle/v1/dispatch.proto");
    println!("cargo:rerun-if-changed=proto/raddle/v1/peer.proto");
    println!("cargo:rerun-if-changed=proto/examples/v1/telemetry.proto");

    #[cfg(feature = "wolverine-interop")]
    {
        let mut wolverine_prost = prost_build::Config::new();
        wolverine_prost.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
        wolverine_prost.file_descriptor_set_path(out.join("wolverine_grpc_descriptor.bin"));
        tonic_prost_build::configure().compile_with_config(
            wolverine_prost,
            &["proto/wolverine/wolverine.proto"],
            &["proto/wolverine"],
        )?;
        println!("cargo:rerun-if-changed=proto/wolverine/wolverine.proto");
    }
    Ok(())
}
