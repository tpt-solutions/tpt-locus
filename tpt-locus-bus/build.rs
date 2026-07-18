fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::compile_protos("proto/locus.proto")?;
    println!("cargo:rerun-if-changed=proto/locus.proto");
    Ok(())
}
