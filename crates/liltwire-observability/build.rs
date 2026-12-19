fn main() -> Result<(), Box<dyn std::error::Error>> {
    let schema = "proto/runtime.proto";
    println!("cargo:rerun-if-changed={schema}");
    // Pass descriptors directly to prost so builds never shell out to protoc.
    let descriptors = protox::compile([schema], ["proto"])?;
    prost_build::compile_fds(descriptors)?;
    Ok(())
}
