fn main() {
    let source = "native/bm25";
    println!("cargo:rerun-if-changed={source}");
    cc::Build::new()
        .cpp(true)
        .std("c++20")
        .include(source)
        .include(format!("{source}/include"))
        .define("UNI_ALGO_STATIC_DATA", None)
        .file(format!("{source}/analyzer.cpp"))
        .file(format!("{source}/luxir/analysis/KStemmer.cpp"))
        .compile("layer_archive_bm25");
}
