//! Generate the subset of the Google Pub/Sub API used by Raddle.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    const PROTO: &str = "proto/subscriber.proto";
    let mut prost = prost_build::Config::new();
    prost.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    prost.btree_map([".google.pubsub.v1.PubsubMessage.attributes"]);
    tonic_prost_build::configure()
        .generate_default_stubs(true)
        .compile_with_config(prost, &[PROTO], &["proto"])?;
    println!("cargo:rerun-if-changed={PROTO}");
    Ok(())
}
