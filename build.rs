fn main() {
    cc::Build::new()
        .file("src/incrbyfloat.c")
        .compile("rhcs_incrbyfloat");
    println!("cargo:rerun-if-changed=src/incrbyfloat.c");
    println!("cargo:rustc-link-lib=m");
}
