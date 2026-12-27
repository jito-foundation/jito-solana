use tonic_prost_build::configure;

fn main() -> Result<(), std::io::Error> {
    const PROTOC_ENVAR: &str = "PROTOC";
    if std::env::var(PROTOC_ENVAR).is_err() {
        #[cfg(not(windows))]
        // SAFETY: single-threaded build script; no other thread reads the environment here.
        unsafe {
            std::env::set_var(PROTOC_ENVAR, protobuf_src::protoc());
        }
    }

    let protos = [
        "protos/auth.proto",
        "protos/block_engine.proto",
        "protos/bundle.proto",
        "protos/packet.proto",
        "protos/relayer.proto",
        "protos/shared.proto",
        "bam-protos/bam_api.proto",
        "bam-protos/bam_types.proto",
    ];
    for proto in protos {
        println!("cargo:rerun-if-changed={proto}");
    }

    configure()
        .bytes(".packet.Packet.data")
        .bytes(".bam_types.Packet.data")
        .bytes(".bam_types.MultipleAtomicTxnBatch.mss_padding")
        .server_mod_attribute(".", "#[allow(clippy::default_trait_access)]")
        .server_mod_attribute(".", "#[allow(clippy::mixed_attributes_style)]")
        .include_file("mod.rs")
        .compile_protos(&protos, &["protos", "bam-protos"])
}
