use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let crate_proto = Path::new("proto/ember/v1/ember.proto");
    let workspace_proto = Path::new("../../proto/ember/v1/ember.proto");

    println!("cargo:rerun-if-changed={}", crate_proto.display());

    // When building inside the git workspace, guard against drift between the
    // canonical proto at the repo root and the vendored copy packaged in this
    // crate. Standalone builds unpacked from crates.io do not have the
    // workspace proto and skip this check.
    if workspace_proto.exists() {
        println!("cargo:rerun-if-changed={}", workspace_proto.display());
        let vendored = std::fs::read(crate_proto)?;
        let canonical = std::fs::read(workspace_proto)?;
        if vendored != canonical {
            return Err(
                "crates/ember-server/proto/ember/v1/ember.proto does not match \
                 proto/ember/v1/ember.proto; run `make proto-gen` or copy the canonical \
                 proto into crates/ember-server/proto/ember/v1/ember.proto"
                    .into(),
            );
        }
    }

    #[cfg(feature = "grpc")]
    {
        tonic_build::configure()
            .build_server(true)
            .build_client(false)
            .compile_protos(&["proto/ember/v1/ember.proto"], &["proto"])?;
    }
    Ok(())
}
