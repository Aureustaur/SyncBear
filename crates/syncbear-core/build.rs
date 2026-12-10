//! Tell Cargo to rebuild this crate when the release workflow bakes in a
//! version. Without this, a cached build could keep an old version string.
fn main() {
    println!("cargo:rerun-if-env-changed=SYNCBEAR_VERSION");
}
